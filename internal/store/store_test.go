package store

import (
	"context"
	"encoding/json"
	"os"
	"testing"
)

// Runs only with TEST_DATABASE_URL set (make test-db starts a throwaway Postgres).
func TestStore(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	s, err := Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// The schema is safe to apply again.
	if _, err := s.pool.Exec(ctx, schema); err != nil {
		t.Fatal(err)
	}

	in := Session{Source: "slack", ExternalKey: "T1:C1:1700000000.000100", TeamID: "T1", ChannelID: "C1",
		ThreadTS: "1700000000.000100", CreatedBy: "U1", Model: "claude-haiku-5-5"}
	a, err := s.UpsertSession(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.UpsertSession(ctx, in)
	if err != nil || a.ID != b.ID {
		t.Fatalf("upsert not idempotent: %v %s %s", err, a.ID, b.ID)
	}
	if got, err := s.FindSession(ctx, "slack", in.ExternalKey); err != nil || got == nil || got.ID != a.ID {
		t.Fatalf("find: %v %+v", err, got)
	}
	if got, err := s.FindSession(ctx, "slack", "nope"); err != nil || got != nil {
		t.Fatalf("find missing: %v %+v", err, got)
	}

	if ok, _ := s.MarkInbound(ctx, "slack", "C1:1"); !ok {
		t.Error("first inbound should be new")
	}
	if ok, _ := s.MarkInbound(ctx, "slack", "C1:1"); ok {
		t.Error("duplicate inbound should not be new")
	}

	turn, err := s.CreateTurn(ctx, a.ID, "user")
	if err != nil || turn == "" {
		t.Fatalf("create turn: %v %q", err, turn)
	}
	content := `{"role":"user","content":[{"type":"text","text":"hi"}]}`
	if err := s.AppendMessage(ctx, Message{SessionID: a.ID, Seq: 0, TurnID: turn, Role: "user", Content: json.RawMessage(content)}); err != nil {
		t.Fatal(err)
	}
	u := Usage{Input: 10, Output: 5, CacheRead: 3}
	if err := s.AppendMessage(ctx, Message{SessionID: a.ID, Seq: 1, TurnID: turn, Role: "assistant",
		Content:   json.RawMessage(`{"role":"assistant","content":[{"type":"text","text":"hello"}]}`),
		RequestID: "req_1", Model: "claude-haiku-5-5", StopReason: "end_turn", Usage: &u, LatencyMS: 120}); err != nil {
		t.Fatal(err)
	}
	msgs, err := s.LoadMessages(ctx, a.ID)
	if err != nil || len(msgs) != 2 || string(msgs[0].Content) != content {
		t.Fatalf("load: %v %d %s", err, len(msgs), msgs[0].Content)
	}
	if err := s.FinishTurn(ctx, turn, "done", "end_turn", "", 1, u); err != nil {
		t.Fatal(err)
	}

	sb, err := s.InsertSandbox(ctx, a.ID, "sbx-1", "uid", "10.42.0.9")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.InsertSandbox(ctx, a.ID, "sbx-2", "uid2", "10.42.0.10"); err == nil {
		t.Error("two live sandboxes for one session should be refused")
	}
	if err := s.EndSandbox(ctx, sb, "released"); err != nil {
		t.Fatal(err)
	}

	t2, _ := s.CreateTurn(ctx, a.ID, "user")
	if n, err := s.FailRunningTurns(ctx); err != nil || n != 1 {
		t.Fatalf("fail running: %v %d (turn %s)", err, n, t2)
	}
}
