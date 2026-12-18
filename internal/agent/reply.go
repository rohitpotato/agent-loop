package agent

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// showProgress replaces the placeholder with the commands about to run.
func (t *turn) showProgress(calls []toolCall) {
	if t.rec.ReplyRef == "" {
		return
	}
	lines := []string{"_Working… step " + strconv.Itoa(t.steps) + "_"}
	for _, c := range calls {
		var in struct {
			Command string `json:"command"`
		}
		json.Unmarshal(c.Input, &in)
		cmd := strings.ReplaceAll(strings.TrimSpace(in.Command), "\n", " ")
		if len(cmd) > 120 {
			cmd = cmd[:117] + "..."
		}
		lines = append(lines, "• `"+strings.ReplaceAll(cmd, "`", "'")+"`")
	}
	t.a.m.out.Update(t.ctx, t.a.sess, t.rec.ReplyRef, strings.Join(lines, "\n"))
}

// reply replaces the placeholder with the answer, splitting long answers
// across several messages (Slack truncates very long ones).
func (t *turn) reply(text string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if strings.TrimSpace(text) == "" {
		text = "_(no answer)_"
	}
	for i, chunk := range splitMessage(text, 3500) {
		if i == 0 && t.rec.ReplyRef != "" && t.a.m.out.Update(ctx, t.a.sess, t.rec.ReplyRef, chunk) == nil {
			continue
		}
		t.a.m.out.Post(ctx, t.a.sess, chunk)
	}
}

// splitMessage breaks text into chunks of at most n bytes, at line breaks
// where possible and never inside a UTF-8 character.
func splitMessage(text string, n int) []string {
	var out []string
	for len(text) > n {
		cut := strings.LastIndex(text[:n], "\n")
		if cut < n/2 {
			cut = n
			for cut > 0 && !utf8.RuneStart(text[cut]) {
				cut--
			}
		}
		out = append(out, text[:cut])
		text = strings.TrimLeft(text[cut:], "\n")
	}
	return append(out, text)
}
