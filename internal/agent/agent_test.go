package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"
)

// The transcript is stored as MessageParam JSON and reloaded after a
// restart. A response with thinking and tool_use must survive the trip with
// its signature and tool input intact.
func TestMessageRoundTrip(t *testing.T) {
	raw := `{"id":"msg_1","type":"message","role":"assistant","model":"claude-haiku-5-5",
		"content":[
		  {"type":"thinking","thinking":"","signature":"sig-abc"},
		  {"type":"text","text":"Checking pods."},
		  {"type":"tool_use","id":"toolu_1","name":"shell","input":{"command":"kubectl get pods -A","timeout_seconds":30}}
		],
		"stop_reason":"tool_use","usage":{"input_tokens":10,"output_tokens":5}}`
	var msg anthropic.Message
	if err := json.Unmarshal([]byte(raw), &msg); err != nil {
		t.Fatal(err)
	}
	stored, err := json.Marshal(msg.ToParam())
	if err != nil {
		t.Fatal(err)
	}
	var back anthropic.MessageParam
	if err := json.Unmarshal(stored, &back); err != nil {
		t.Fatal(err)
	}
	again, err := json.Marshal(back)
	if err != nil {
		t.Fatal(err)
	}
	if back.OfAssistant == nil || len(back.OfAssistant.Content) != 3 {
		t.Fatalf("lost content: %s", again)
	}
	for _, want := range []string{`"signature":"sig-abc"`, `"id":"toolu_1"`, `kubectl get pods -A`, `"role":"assistant"`} {
		if !strings.Contains(string(again), want) {
			t.Errorf("round trip lost %s: %s", want, again)
		}
	}
	if tu := back.OfAssistant.Content[2].OfToolUse; tu == nil || tu.ID != "toolu_1" {
		t.Errorf("tool_use not restored: %+v", back.OfAssistant.Content[2])
	}
}

func TestUserMessageWithToolResultsRoundTrip(t *testing.T) {
	p := anthropic.NewUserMessage(
		anthropic.NewToolResultBlock("toolu_1", "exit_code: 0", false),
		anthropic.NewTextBlock("also check ingress"),
	)
	stored, _ := json.Marshal(p)
	var back anthropic.MessageParam
	if err := json.Unmarshal(stored, &back); err != nil {
		t.Fatal(err)
	}
	if back.OfUser == nil || len(back.OfUser.Content) != 2 || back.OfUser.Content[0].OfToolResult == nil {
		t.Fatalf("bad round trip: %s", stored)
	}
}

func TestToolDefsSerialize(t *testing.T) {
	b, err := json.Marshal(toolDefs)
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	for _, want := range []string{`"name":"shell"`, `"additionalProperties":false`, `"strict":true`, `"required":["command"]`} {
		if !strings.Contains(s, want) {
			t.Errorf("tool definition missing %s: %s", want, s)
		}
	}
}

func TestSplitMessage(t *testing.T) {
	text := strings.Repeat("line of text\n", 1000)
	chunks := splitMessage(text, 3500)
	if len(chunks) < 4 {
		t.Fatalf("expected several chunks, got %d", len(chunks))
	}
	total := 0
	for _, c := range chunks {
		if len(c) > 3500 {
			t.Errorf("chunk too long: %d", len(c))
		}
		total += len(c)
	}
	if got := splitMessage("short", 3500); len(got) != 1 || got[0] != "short" {
		t.Errorf("short text split: %q", got)
	}
	// No line breaks and multi-byte runes: never cut inside a rune.
	for _, c := range splitMessage(strings.Repeat("é", 3000), 3500) {
		if !strings.HasPrefix(c, "é") || strings.ContainsRune(c, '�') {
			t.Errorf("split inside a rune")
		}
	}
}

func TestRetryable(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{&anthropic.Error{StatusCode: 529}, true},
		{&anthropic.Error{StatusCode: 429}, true},
		{&anthropic.Error{StatusCode: 500}, true},
		{&anthropic.Error{StatusCode: 400}, false},
		{fmt.Errorf("wrapped: %w", &anthropic.Error{StatusCode: 503}), true},
		{io.ErrUnexpectedEOF, true},
		{&net.OpError{Op: "dial", Err: errors.New("connection refused")}, true},
		{errors.New("decode message"), false},
		{errMaxSteps, false},
	}
	for _, c := range cases {
		if got := retryable(c.err); got != c.want {
			t.Errorf("retryable(%v) = %v, want %v", c.err, got, c.want)
		}
	}
}

func TestBackoff(t *testing.T) {
	for attempt, want := range map[int][2]time.Duration{
		1: {2 * time.Second, 4 * time.Second},
		2: {4 * time.Second, 8 * time.Second},
		9: {15 * time.Second, 30 * time.Second},
	} {
		for range 50 {
			if d := backoff(attempt); d < want[0] || d > want[1] {
				t.Fatalf("backoff(%d) = %v, want within %v", attempt, d, want)
			}
		}
	}
}

// A resumed turn reads its tool calls and answer back from stored JSON.
func TestToolUsesAndTextFromStored(t *testing.T) {
	raw := `{"role":"assistant","content":[{"type":"text","text":"Checking. "},` +
		`{"type":"tool_use","id":"toolu_1","name":"shell","input":{"command":"kubectl get pods"}},` +
		`{"type":"text","text":"Done."}]}`
	var p anthropic.MessageParam
	if err := json.Unmarshal([]byte(raw), &p); err != nil {
		t.Fatal(err)
	}
	calls := toolUses(p)
	if len(calls) != 1 || calls[0].ID != "toolu_1" || calls[0].Name != "shell" {
		t.Fatalf("tool uses: %+v", calls)
	}
	var in struct{ Command string }
	if err := json.Unmarshal(calls[0].Input, &in); err != nil || in.Command != "kubectl get pods" {
		t.Fatalf("input: %v %s", err, calls[0].Input)
	}
	if got := textOf(p); got != "Checking. Done." {
		t.Fatalf("text: %q", got)
	}
	if toolUses(anthropic.NewUserMessage(anthropic.NewTextBlock("hi"))) != nil {
		t.Fatal("a user message has no tool uses")
	}
}
