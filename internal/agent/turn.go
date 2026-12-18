package agent

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"

	"github.com/rohitpotato/agent-loop/internal/store"
)

// A turn is one inbound message through to the final answer: model call,
// tools, model call, ... until the model stops asking for tools.
type turn struct {
	a     *actor
	ctx   context.Context
	id    string
	ref   string // the Slack placeholder message we keep updating
	steps int
	usage store.Usage
}

func (a *actor) runTurn(parent context.Context, in Input) {
	ctx, cancel := context.WithTimeout(parent, a.m.cfg.TurnTimeout)
	defer cancel()
	start := time.Now()

	if err := a.load(ctx); err != nil {
		a.log.Error("load transcript", "err", err)
		a.m.out.Post(ctx, a.sess, "Sorry, I couldn't load this thread's history.")
		return
	}
	id, err := a.m.store.CreateTurn(ctx, a.sess.ID, in.Cause)
	if err != nil {
		a.log.Error("create turn", "err", err)
		return
	}
	t := &turn{a: a, ctx: ctx, id: id}
	t.ref, _ = a.m.out.Post(ctx, a.sess, "_Looking into it…_")

	status, stopReason, answer, runErr := t.loop(in)

	errMsg := ""
	if runErr != nil {
		errMsg = runErr.Error()
		a.log.Error("turn failed", "turn", id, "err", runErr)
	}
	if err := a.m.store.FinishTurn(context.Background(), id, status, stopReason, errMsg, t.steps, t.usage); err != nil {
		a.log.Error("finish turn", "turn", id, "err", err)
	}
	a.log.Info("turn done", "turn", id, "status", status, "stop_reason", stopReason, "steps", t.steps,
		"input_tokens", t.usage.Input, "output_tokens", t.usage.Output, "cache_read", t.usage.CacheRead,
		"elapsed_ms", time.Since(start).Milliseconds())
	t.reply(answer)
}

// loop returns the turn's status, the last stop_reason, the text to post,
// and the error that failed the turn, if any.
func (t *turn) loop(in Input) (status, stopReason, answer string, err error) {
	a := t.a

	// Answer any tool calls a crash left hanging, then the new message.
	var blocks []anthropic.ContentBlockParamUnion
	for _, id := range a.unansweredToolUses() {
		blocks = append(blocks, anthropic.NewToolResultBlock(id, "interrupted: the agent restarted before this ran", true))
	}
	blocks = append(blocks, anthropic.NewTextBlock(userText(in)))
	if err := a.appendMsg(t.ctx, t.id, anthropic.NewUserMessage(blocks...), store.Message{Role: "user"}); err != nil {
		return "failed", "", "Sorry, I couldn't save your message.", err
	}

	for t.steps < a.m.cfg.MaxSteps {
		t.steps++
		msg, row, err := t.callModel()
		if err != nil {
			return "failed", "", "Sorry, the model call failed.", err
		}
		if err := a.appendMsg(t.ctx, t.id, msg.ToParam(), row); err != nil {
			return "failed", "", "Sorry, I couldn't save the response.", err
		}

		text, calls := splitContent(msg)
		if msg.StopReason != anthropic.StopReasonToolUse {
			// end_turn, max_tokens or refusal: the turn is over. A cut-off
			// tool call still needs a result to keep the transcript valid.
			if len(calls) > 0 {
				t.answerAll(calls, "not run: the response was cut off")
			}
			return "done", string(msg.StopReason), text, nil
		}

		t.showProgress(calls)
		results := a.runTools(t.ctx, calls)
		blocks := make([]anthropic.ContentBlockParamUnion, 0, len(results))
		for _, r := range results {
			blocks = append(blocks, anthropic.NewToolResultBlock(r.ID, r.Content, r.IsError))
		}
		if err := a.appendMsg(context.Background(), t.id, anthropic.NewUserMessage(blocks...), store.Message{Role: "user"}); err != nil {
			return "failed", "", "Sorry, I couldn't save the tool results.", err
		}
		if t.ctx.Err() != nil {
			return "failed", "", "Sorry, I ran out of time on this one.", t.ctx.Err()
		}
	}
	return "failed", "max_steps",
		fmt.Sprintf("I stopped after %d steps without an answer. Ask me to continue, or narrow the question.", a.m.cfg.MaxSteps),
		fmt.Errorf("hit %d steps", a.m.cfg.MaxSteps)
}

// splitContent pulls the text and the tool calls out of a response.
func splitContent(msg anthropic.Message) (string, []toolCall) {
	var text strings.Builder
	var calls []toolCall
	for _, b := range msg.Content {
		switch v := b.AsAny().(type) {
		case anthropic.TextBlock:
			text.WriteString(v.Text)
		case anthropic.ToolUseBlock:
			calls = append(calls, toolCall{ID: v.ID, Name: v.Name, Input: v.Input})
		}
	}
	return text.String(), calls
}

// answerAll gives every call the same error result.
func (t *turn) answerAll(calls []toolCall, why string) {
	blocks := make([]anthropic.ContentBlockParamUnion, 0, len(calls))
	for _, c := range calls {
		blocks = append(blocks, anthropic.NewToolResultBlock(c.ID, why, true))
	}
	if err := t.a.appendMsg(context.Background(), t.id, anthropic.NewUserMessage(blocks...), store.Message{Role: "user"}); err != nil {
		t.a.log.Error("answer tool calls", "err", err)
	}
}

func userText(in Input) string {
	if in.UserID == "" {
		return in.Text
	}
	return fmt.Sprintf("<@%s>: %s", in.UserID, in.Text)
}
