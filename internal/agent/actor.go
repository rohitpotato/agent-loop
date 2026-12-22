package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"

	"github.com/rohitpotato/agent-loop/internal/sandbox"
	"github.com/rohitpotato/agent-loop/internal/store"
)

// actor owns one session: its transcript, its sandbox, and its inbox.
// Inputs are handled one at a time; a message that arrives during a turn
// waits in the inbox and becomes the next turn.
type actor struct {
	m     *Manager
	sess  store.Session
	inbox chan Input
	log   *slog.Logger

	history []anthropic.MessageParam
	nextSeq int
	loaded  bool

	boxMu sync.Mutex // guards box; also makes sandbox creation single-flight
	box   *sandbox.Box
}

func newActor(m *Manager, sess store.Session) *actor {
	return &actor{m: m, sess: sess, inbox: make(chan Input, 32), log: m.log.With("session", sess.ID)}
}

func (a *actor) run(ctx context.Context) {
	defer a.releaseBox()
	idle := time.NewTimer(a.m.cfg.SessionIdle)
	defer idle.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case in := <-a.inbox:
			a.runTurn(ctx, in)
			idle.Reset(a.m.cfg.SessionIdle)
		case <-idle.C:
			if a.m.retire(a) {
				a.log.Info("session idle, releasing sandbox")
				return
			}
			idle.Reset(a.m.cfg.SessionIdle)
		}
	}
}

// load reads the transcript from Postgres the first time the actor runs.
func (a *actor) load(ctx context.Context) error {
	if a.loaded {
		return nil
	}
	rows, err := a.m.store.LoadMessages(ctx, a.sess.ID)
	if err != nil {
		return err
	}
	for _, r := range rows {
		var p anthropic.MessageParam
		if err := json.Unmarshal(r.Content, &p); err != nil {
			return fmt.Errorf("message %d: %w", r.Seq, err)
		}
		a.history = append(a.history, p)
		a.nextSeq = r.Seq + 1
	}
	a.loaded = true
	return nil
}

// unansweredToolUses returns tool_use ids in the last message if it is an
// assistant message: a crash between a tool call and its result leaves
// these, and the next user message must answer them.
func (a *actor) unansweredToolUses() []string {
	if len(a.history) == 0 || a.history[len(a.history)-1].OfAssistant == nil {
		return nil
	}
	var ids []string
	for _, b := range a.history[len(a.history)-1].OfAssistant.Content {
		if b.OfToolUse != nil {
			ids = append(ids, b.OfToolUse.ID)
		}
	}
	return ids
}

// appendMsg persists a message, then adds it to the in-memory history.
func (a *actor) appendMsg(ctx context.Context, turnID string, p anthropic.MessageParam, row store.Message) error {
	raw, err := json.Marshal(p)
	if err != nil {
		return err
	}
	row.SessionID, row.Seq, row.TurnID, row.Content = a.sess.ID, a.nextSeq, turnID, raw
	if err := a.m.store.AppendMessage(ctx, row); err != nil {
		return fmt.Errorf("persist message: %w", err)
	}
	a.history = append(a.history, p)
	a.nextSeq++
	return nil
}

// sandbox returns the session's sandbox, creating it on first use. Parallel
// first calls wait on the mutex and share one pod.
func (a *actor) sandbox(ctx context.Context) (*sandbox.Box, error) {
	a.boxMu.Lock()
	defer a.boxMu.Unlock()
	if a.box != nil {
		return a.box, nil
	}
	box, err := a.m.sandboxes.Acquire(ctx, a.sess.ID)
	if err != nil {
		return nil, err
	}
	if box.DBID, err = a.m.store.InsertSandbox(ctx, a.sess.ID, box.Name, box.UID, box.IP); err != nil {
		a.m.sandboxes.Release(context.Background(), box)
		return nil, fmt.Errorf("record sandbox: %w", err)
	}
	a.box = box
	return box, nil
}

// releaseBox deletes the current sandbox, if any.
func (a *actor) releaseBox() {
	a.boxMu.Lock()
	box := a.box
	a.box = nil
	a.boxMu.Unlock()
	if box == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := a.m.sandboxes.Release(ctx, box); err != nil {
		a.log.Warn("sandbox release failed", "pod", box.Name, "err", err)
	}
	a.m.store.EndSandbox(ctx, box.DBID, "released")
}
