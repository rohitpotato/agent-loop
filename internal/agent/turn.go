package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"

	"github.com/rohitpotato/agent-loop/internal/store"
)

var errMaxSteps = errors.New("hit the step limit")

// A turn is one inbound message through to the final answer: model call,
// tools, model call, ... until the model stops asking for tools. Every
// message is saved as it is produced, so a turn can resume from its last
// saved step after a crash or a retry.
type turn struct {
	a        *actor
	ctx      context.Context
	rec      *store.Turn
	history  []anthropic.MessageParam // the session's transcript up to this turn
	nextStep int                      // step number of this turn's next message
	steps    int                      // model calls in this turn so far, across attempts
	lastStop string                   // stop_reason of the last assistant message
	usage    store.Usage              // this attempt only, for the log
}

// runTurn runs or resumes a claimed turn. It returns true when the turn hit a
// transient error and should be claimed again after a backoff.
func (a *actor) runTurn(parent context.Context, rec *store.Turn) (retry bool) {
	ctx, cancel := context.WithTimeout(parent, a.m.cfg.TurnTimeout)
	defer cancel()
	start := time.Now()
	t := &turn{a: a, ctx: ctx, rec: rec}
	log := a.log.With("turn", rec.ID, "seq", rec.Seq, "attempt", rec.Fence)

	if rec.Cause == "user" {
		a.m.out.Unreact(ctx, a.sess, rec.ExternalID, queuedReaction)
	}
	err := t.load()
	if err == nil && rec.Fence > maxAttempts {
		err = fmt.Errorf("gave up after %d attempts", maxAttempts)
		t.fail(err)
		log.Error("turn failed", "err", err)
		return false
	}
	if err == nil {
		err = t.placeholder()
	}
	var answer string
	if err == nil {
		answer, err = t.loop()
	}

	switch {
	case parent.Err() != nil:
		// Shutting down: the turn stays 'running' and resumes on the next start.
		log.Info("turn interrupted by shutdown; it will resume")
		return false
	case errors.Is(err, store.ErrFenced):
		log.Warn("turn was reclaimed by a newer claim; stopping")
		return false
	case err != nil && ctx.Err() == nil && retryable(err) && rec.Fence < maxAttempts:
		log.Warn("turn hit a transient error; will retry", "err", err)
		return true
	case err != nil:
		log.Error("turn failed", "err", err)
		t.fail(err)
		return false
	}

	// Reply before marking done: if the process dies in between, the resumed
	// turn finds the final answer saved and edits the same Slack message again.
	t.reply(answer)
	if err := a.m.store.FinishTurn(context.Background(), rec.ID, rec.Fence, "done", t.lastStop, ""); err != nil {
		log.Error("finish turn", "err", err)
	}
	log.Info("turn done", "stop_reason", t.lastStop, "steps", t.steps,
		"input_tokens", t.usage.Input, "output_tokens", t.usage.Output, "cache_read", t.usage.CacheRead,
		"elapsed_ms", time.Since(start).Milliseconds())
	return false
}

// load reads the transcript up to and including this turn, and works out
// where this turn stands: how many steps it has and how the last one ended.
func (t *turn) load() error {
	rows, err := t.a.m.store.Transcript(t.ctx, t.a.sess.ID, t.rec.Seq)
	if err != nil {
		return fmt.Errorf("load transcript: %w", err)
	}
	for _, r := range rows {
		var p anthropic.MessageParam
		if err := json.Unmarshal(r.Content, &p); err != nil {
			return fmt.Errorf("decode message %s/%d: %w", r.TurnID, r.Step, err)
		}
		t.history = append(t.history, p)
		if r.TurnID == t.rec.ID {
			t.nextStep = r.Step + 1
			if r.Role == "assistant" {
				t.steps++
				t.lastStop = r.StopReason
			}
		}
	}
	if t.nextStep == 0 {
		return fmt.Errorf("turn %s has no input message", t.rec.ID)
	}
	return nil
}

// placeholder posts the "working on it" reply once per turn and remembers it;
// a resumed turn edits the one it already has.
func (t *turn) placeholder() error {
	if t.rec.ReplyRef != "" {
		t.a.m.out.Update(t.ctx, t.a.sess, t.rec.ReplyRef, "_Looking into it…_")
		return nil
	}
	ref, err := t.a.m.out.Post(t.ctx, t.a.sess, "_Looking into it…_")
	if err != nil || ref == "" {
		return nil // no placeholder; the answer is posted as a new message
	}
	t.rec.ReplyRef = ref
	return t.a.m.store.SetReplyRef(context.Background(), t.rec.ID, t.rec.Fence, ref)
}

// loop moves the turn forward from its last saved message until it ends:
// after a user message (the input or tool results) call the model; after an
// assistant message that asked for tools, run them; any other assistant
// message is the answer.
func (t *turn) loop() (answer string, err error) {
	for {
		last := t.history[len(t.history)-1]
		if last.OfAssistant == nil {
			if t.steps >= t.a.m.cfg.MaxSteps {
				return "", errMaxSteps
			}
			t.steps++
			msg, row, err := t.callModel()
			if err != nil {
				return "", err
			}
			if err := t.append(msg.ToParam(), row); err != nil {
				return "", err
			}
			t.lastStop = string(msg.StopReason)
			continue
		}

		calls := toolUses(last)
		if t.lastStop != string(anthropic.StopReasonToolUse) {
			// end_turn, max_tokens or refusal: the turn is over. A cut-off
			// tool call still needs a result to keep the transcript valid.
			if len(calls) > 0 {
				if err := t.answerAll(calls, "not run: the response was cut off"); err != nil {
					return "", err
				}
			}
			return textOf(last), nil
		}

		t.showProgress(calls)
		results := t.a.runTools(t.ctx, calls)
		blocks := make([]anthropic.ContentBlockParamUnion, 0, len(results))
		for _, r := range results {
			blocks = append(blocks, anthropic.NewToolResultBlock(r.ID, r.Content, r.IsError))
		}
		if err := t.append(anthropic.NewUserMessage(blocks...), store.Message{Role: "user"}); err != nil {
			return "", err
		}
		if err := t.ctx.Err(); err != nil {
			return "", err
		}
	}
}

// append saves a message for this turn, then adds it to the history. Saves use
// their own context so tool results are kept even when the turn has timed out.
func (t *turn) append(p anthropic.MessageParam, row store.Message) error {
	raw, err := json.Marshal(p)
	if err != nil {
		return err
	}
	row.TurnID, row.Step, row.Content = t.rec.ID, t.nextStep, raw
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := t.a.m.store.AppendMessage(ctx, t.rec.Fence, row); err != nil {
		return fmt.Errorf("save message: %w", err)
	}
	t.history = append(t.history, p)
	t.nextStep++
	return nil
}

// answerAll gives every call the same error result.
func (t *turn) answerAll(calls []toolCall, why string) error {
	blocks := make([]anthropic.ContentBlockParamUnion, 0, len(calls))
	for _, c := range calls {
		blocks = append(blocks, anthropic.NewToolResultBlock(c.ID, why, true))
	}
	return t.append(anthropic.NewUserMessage(blocks...), store.Message{Role: "user"})
}

// fail ends the turn as failed and tells the thread. Tool calls left without
// results are answered first, so the session's next turn has a valid transcript.
func (t *turn) fail(err error) {
	log := t.a.log.With("turn", t.rec.ID)
	if n := len(t.history); n > 0 && t.history[n-1].OfAssistant != nil {
		if calls := toolUses(t.history[n-1]); len(calls) > 0 {
			if e := t.answerAll(calls, "not run: the turn failed"); e != nil {
				log.Error("answer tool calls", "err", e)
			}
		}
	}
	t.reply(failMessage(err, t.a.m.cfg.MaxSteps))
	if e := t.a.m.store.FinishTurn(context.Background(), t.rec.ID, t.rec.Fence, "failed", t.lastStop, err.Error()); e != nil {
		log.Error("finish turn", "err", e)
	}
}

func failMessage(err error, maxSteps int) string {
	switch {
	case errors.Is(err, errMaxSteps):
		return fmt.Sprintf("I stopped after %d steps without an answer. Ask me to continue, or narrow the question.", maxSteps)
	case errors.Is(err, context.DeadlineExceeded):
		return "Sorry, I ran out of time on this one."
	default:
		return "Sorry, this one failed: " + err.Error()
	}
}

// retryable reports whether an error is worth another attempt: API overload,
// rate limits, server errors and dropped connections. The SDK has already
// retried these a couple of times by the time they reach here.
func retryable(err error) bool {
	var apiErr *anthropic.Error
	if errors.As(err, &apiErr) {
		return apiErr.StatusCode == 408 || apiErr.StatusCode == 429 || apiErr.StatusCode >= 500
	}
	var netErr net.Error
	return errors.As(err, &netErr) || errors.Is(err, io.ErrUnexpectedEOF)
}

// toolUses lists the tool calls in an assistant message.
func toolUses(p anthropic.MessageParam) []toolCall {
	if p.OfAssistant == nil {
		return nil
	}
	var calls []toolCall
	for _, b := range p.OfAssistant.Content {
		if u := b.OfToolUse; u != nil {
			input, _ := json.Marshal(u.Input)
			calls = append(calls, toolCall{ID: u.ID, Name: u.Name, Input: input})
		}
	}
	return calls
}

// textOf joins the text blocks of an assistant message.
func textOf(p anthropic.MessageParam) string {
	if p.OfAssistant == nil {
		return ""
	}
	var b strings.Builder
	for _, c := range p.OfAssistant.Content {
		if c.OfText != nil {
			b.WriteString(c.OfText.Text)
		}
	}
	return b.String()
}
