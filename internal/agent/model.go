package agent

import (
	"fmt"
	"net/http"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/anthropics/anthropic-sdk-go/v2/option"

	"github.com/rohitpotato/agent-loop/internal/store"
)

// callModel makes one streamed model call with the whole transcript and
// returns the complete message plus the row to store for it.
func (t *turn) callModel() (anthropic.Message, store.Message, error) {
	a := t.a
	params := anthropic.MessageNewParams{
		Model:     a.m.cfg.Model,
		MaxTokens: a.m.cfg.MaxTokens,
		System:    []anthropic.TextBlockParam{{Text: systemPrompt}},
		Tools:     toolDefs,
		Messages:  t.history,
		// Caches the prompt up to the last block, so each step reuses the
		// previous step's prefix.
		CacheControl: anthropic.NewCacheControlEphemeralParam(),
	}

	var resp *http.Response
	start := time.Now()
	stream := a.m.client.Messages.NewStreaming(t.ctx, params, option.WithResponseInto(&resp))
	defer stream.Close()
	msg := anthropic.Message{}
	for stream.Next() {
		if err := msg.Accumulate(stream.Current()); err != nil {
			return msg, store.Message{}, fmt.Errorf("read stream: %w", err)
		}
	}
	if err := stream.Err(); err != nil {
		return msg, store.Message{}, err
	}

	u := store.Usage{
		Input:      msg.Usage.InputTokens,
		Output:     msg.Usage.OutputTokens,
		CacheRead:  msg.Usage.CacheReadInputTokens,
		CacheWrite: msg.Usage.CacheCreationInputTokens,
	}
	t.usage.Add(u)
	row := store.Message{
		Role:       "assistant",
		Model:      string(msg.Model),
		StopReason: string(msg.StopReason),
		Usage:      &u,
		LatencyMS:  time.Since(start).Milliseconds(),
	}
	if resp != nil {
		row.RequestID = resp.Header.Get("request-id")
	}
	a.log.Info("model call", "turn", t.rec.ID, "step", t.steps, "stop_reason", msg.StopReason,
		"request_id", row.RequestID, "input", u.Input, "output", u.Output, "cache_read", u.CacheRead,
		"ms", row.LatencyMS)
	return msg, row, nil
}
