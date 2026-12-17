package agent

import (
	"encoding/json"
	"strings"
	"testing"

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
