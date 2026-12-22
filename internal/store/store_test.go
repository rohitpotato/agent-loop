package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"
)

// Runs only with TEST_DATABASE_URL set (make test-db starts a throwaway Postgres).
func openTest(t *testing.T) *Store {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	s, err := Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	// The schema is safe to apply again.
	if _, err := s.pool.Exec(ctx, schema); err != nil {
		t.Fatal(err)
	}
	return s
}

func newSession(t *testing.T, s *Store, key string) Session {
	t.Helper()
	in := Session{Source: "slack", ExternalKey: key, TeamID: "T1", ChannelID: "C1",
		ThreadTS: key, CreatedBy: "U1", Model: "claude-haiku-5-5"}
	a, err := s.UpsertSession(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// uniq makes a session key unique across runs on a reused database.
func uniq(t *testing.T) string { return fmt.Sprintf("%s:%d", t.Name(), time.Now().UnixNano()) }

func userMsg(text string) json.RawMessage {
	return json.RawMessage(`{"role":"user","content":[{"type":"text","text":"` + text + `"}]}`)
}

func TestSessions(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	key := uniq(t)
	a := newSession(t, s, key)
	b := newSession(t, s, key)
	if a.ID != b.ID {
		t.Fatalf("upsert not idempotent: %s %s", a.ID, b.ID)
	}
	if got, err := s.FindSession(ctx, "slack", a.ExternalKey); err != nil || got == nil || got.ID != a.ID {
		t.Fatalf("find: %v %+v", err, got)
	}
	if got, err := s.FindSession(ctx, "slack", "nope"); err != nil || got != nil {
		t.Fatalf("find missing: %v %+v", err, got)
	}
}

func TestInbox(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	sess := newSession(t, s, uniq(t))

	// First input: stored, nothing ahead of it.
	created, queued, err := s.AddTurn(ctx, sess.ID, "100.1", "user", userMsg("one"))
	if err != nil || !created || queued {
		t.Fatalf("add first: created=%v queued=%v err=%v", created, queued, err)
	}
	// The same message again (Slack retry): not stored twice.
	if created, _, err := s.AddTurn(ctx, sess.ID, "100.1", "user", userMsg("one")); err != nil || created {
		t.Fatalf("duplicate: created=%v err=%v", created, err)
	}
	// Second input while the first is open: queued behind it.
	if created, queued, err := s.AddTurn(ctx, sess.ID, "100.2", "user", userMsg("two")); err != nil || !created || !queued {
		t.Fatalf("add second: created=%v queued=%v err=%v", created, queued, err)
	}

	open, err := s.OpenSessions(ctx)
	if err != nil || !containsSession(open, sess.ID) {
		t.Fatalf("open sessions: %v %v", err, open)
	}

	// Claim takes the oldest turn first.
	t1, err := s.ClaimNext(ctx, sess.ID)
	if err != nil || t1 == nil || t1.Seq != 1 || t1.Fence != 1 || t1.ExternalID != "100.1" {
		t.Fatalf("claim first: %v %+v", err, t1)
	}
	// The transcript for turn 1 holds its input only, not turn 2's.
	msgs, err := s.Transcript(ctx, sess.ID, t1.Seq)
	if err != nil || len(msgs) != 1 || msgs[0].Step != 0 || msgs[0].TurnID != t1.ID {
		t.Fatalf("transcript before reply: %v %+v", err, msgs)
	}

	u := Usage{Input: 10, Output: 5, CacheRead: 3}
	reply := Message{TurnID: t1.ID, Step: 1, Role: "assistant",
		Content:   json.RawMessage(`{"role":"assistant","content":[{"type":"text","text":"hello"}]}`),
		RequestID: "req_1", Model: "claude-haiku-5-5", StopReason: "end_turn", Usage: &u, LatencyMS: 120}
	if err := s.AppendMessage(ctx, t1.Fence, reply); err != nil {
		t.Fatal(err)
	}
	if err := s.SetReplyRef(ctx, t1.ID, t1.Fence, "200.1"); err != nil {
		t.Fatal(err)
	}

	// A crash: the turn is still running, so the next claim takes it over
	// with a higher fence, and the old holder's writes are refused.
	again, err := s.ClaimNext(ctx, sess.ID)
	if err != nil || again == nil || again.ID != t1.ID || again.Fence != 2 || again.ReplyRef != "200.1" {
		t.Fatalf("reclaim: %v %+v", err, again)
	}
	stale := Message{TurnID: t1.ID, Step: 2, Role: "user", Content: userMsg("late")}
	if err := s.AppendMessage(ctx, t1.Fence, stale); !errors.Is(err, ErrFenced) {
		t.Fatalf("stale append: want ErrFenced, got %v", err)
	}
	if err := s.FinishTurn(ctx, t1.ID, t1.Fence, "done", "end_turn", ""); !errors.Is(err, ErrFenced) {
		t.Fatalf("stale finish: want ErrFenced, got %v", err)
	}
	// The same step twice is refused by the primary key.
	if err := s.AppendMessage(ctx, again.Fence, reply); err == nil {
		t.Fatal("duplicate step should be refused")
	}

	if err := s.FinishTurn(ctx, again.ID, again.Fence, "done", "end_turn", ""); err != nil {
		t.Fatal(err)
	}
	var steps int
	var input int64
	if err := s.pool.QueryRow(ctx, `SELECT steps, input_tokens FROM turns WHERE id = $1`, again.ID).Scan(&steps, &input); err != nil || steps != 1 || input != 10 {
		t.Fatalf("totals: %v steps=%d input=%d", err, steps, input)
	}

	// Next claim is turn 2, and its transcript comes after all of turn 1.
	t2, err := s.ClaimNext(ctx, sess.ID)
	if err != nil || t2 == nil || t2.Seq != 2 {
		t.Fatalf("claim second: %v %+v", err, t2)
	}
	msgs, err = s.Transcript(ctx, sess.ID, t2.Seq)
	if err != nil || len(msgs) != 3 || msgs[2].TurnID != t2.ID || msgs[1].StopReason != "end_turn" {
		t.Fatalf("transcript for turn 2: %v %+v", err, msgs)
	}
	if err := s.FinishTurn(ctx, t2.ID, t2.Fence, "failed", "", "boom"); err != nil {
		t.Fatal(err)
	}
	if t3, err := s.ClaimNext(ctx, sess.ID); err != nil || t3 != nil {
		t.Fatalf("nothing should be open: %v %+v", err, t3)
	}
}

func TestSandboxes(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	sess := newSession(t, s, uniq(t))
	sb, err := s.InsertSandbox(ctx, sess.ID, "sbx-1", "uid", "10.42.0.9")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.InsertSandbox(ctx, sess.ID, "sbx-2", "uid2", "10.42.0.10"); err == nil {
		t.Error("two live sandboxes for one session should be refused")
	}
	if err := s.EndSandbox(ctx, sb, "released"); err != nil {
		t.Fatal(err)
	}
}

func containsSession(list []Session, id string) bool {
	for _, x := range list {
		if x.ID == id {
			return true
		}
	}
	return false
}

// Inputs that arrive together for one session get distinct, gapless seqs.
func TestAddTurnConcurrent(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	sess := newSession(t, s, uniq(t))
	const n = 20
	errs := make(chan error, n)
	for i := range n {
		go func() {
			_, _, err := s.AddTurn(ctx, sess.ID, fmt.Sprintf("300.%d", i), "user", userMsg("x"))
			errs <- err
		}()
	}
	for range n {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	var count, maxSeq int
	if err := s.pool.QueryRow(ctx, `SELECT count(DISTINCT seq), max(seq) FROM turns WHERE session_id = $1`, sess.ID).Scan(&count, &maxSeq); err != nil {
		t.Fatal(err)
	}
	if count != n || maxSeq != n {
		t.Fatalf("seqs: %d distinct, max %d; want %d and %d", count, maxSeq, n, n)
	}
}
