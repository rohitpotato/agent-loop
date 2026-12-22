// Package agent runs sessions. Inputs are stored as pending turns in
// Postgres (the inbox); one actor goroutine per active session claims and
// runs them one after another. Different sessions run concurrently.
package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"

	"github.com/rohitpotato/agent-loop/internal/config"
	"github.com/rohitpotato/agent-loop/internal/sandbox"
	"github.com/rohitpotato/agent-loop/internal/store"
)

const (
	// sweepEvery is how often sessions with open turns are woken, in case a
	// wake-up was missed. The first sweep runs at startup and resumes turns a
	// crashed process left running.
	sweepEvery = 30 * time.Second
	// queuedReaction marks a message that waits behind a running turn.
	queuedReaction = "hourglass_flowing_sand"
)

// Input is one inbound message for a session.
type Input struct {
	Cause      string // "user"
	ExternalID string // slack: the message ts; the dedupe key
	UserID     string
	Text       string
}

// Output is how a turn talks back to the thread (Slack today).
type Output interface {
	// Post adds a message to the session's thread and returns a reference to it.
	Post(ctx context.Context, s store.Session, text string) (string, error)
	// Update replaces a message posted earlier.
	Update(ctx context.Context, s store.Session, ref, text string) error
	// React and Unreact add or remove an emoji reaction on a message.
	React(ctx context.Context, s store.Session, ref, name string) error
	Unreact(ctx context.Context, s store.Session, ref, name string) error
}

type Manager struct {
	cfg       config.Config
	client    anthropic.Client
	store     *store.Store
	sandboxes sandbox.Provider
	out       Output
	log       *slog.Logger

	mu     sync.Mutex
	actors map[string]*actor
	wg     sync.WaitGroup
	ctx    context.Context
}

// NewManager also starts the sweep, whose first run resumes leftover turns.
func NewManager(ctx context.Context, cfg config.Config, client anthropic.Client, st *store.Store,
	sb sandbox.Provider, out Output, log *slog.Logger) *Manager {
	m := &Manager{
		cfg: cfg, client: client, store: st, sandboxes: sb, out: out, log: log,
		actors: map[string]*actor{}, ctx: ctx,
	}
	m.wg.Add(1)
	go m.sweep()
	return m
}

// Submit stores an input as a pending turn, then wakes the session's actor.
// It returns once the turn is in Postgres, so the caller can ack the source;
// an error means nothing was stored and the source should redeliver.
func (m *Manager) Submit(ctx context.Context, sess store.Session, in Input) error {
	content, err := json.Marshal(anthropic.NewUserMessage(anthropic.NewTextBlock(userText(in))))
	if err != nil {
		return err
	}
	created, queued, err := m.store.AddTurn(ctx, sess.ID, in.ExternalID, in.Cause, content)
	if err != nil {
		return fmt.Errorf("store turn: %w", err)
	}
	if !created {
		return nil // already stored: a redelivery
	}
	if queued && in.Cause == "user" {
		m.out.React(ctx, sess, in.ExternalID, queuedReaction)
	}
	m.wake(sess)
	return nil
}

// wake nudges the session's actor, starting one if needed. The nudge never
// blocks: one waiting nudge already means "check the inbox".
func (m *Manager) wake(sess store.Session) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ctx.Err() != nil {
		return
	}
	a, ok := m.actors[sess.ID]
	if !ok {
		a = newActor(m, sess)
		m.actors[sess.ID] = a
		m.wg.Add(1)
		go func() {
			defer m.wg.Done()
			a.run(m.ctx)
		}()
	}
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

// retire removes an idle actor, unless a nudge arrived meanwhile. Holding
// m.mu here and in wake means no nudge is sent to a retired actor.
func (m *Manager) retire(a *actor) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(a.wake) > 0 {
		return false
	}
	delete(m.actors, a.sess.ID)
	return true
}

// sweep wakes every session with open turns, now and then every sweepEvery.
func (m *Manager) sweep() {
	defer m.wg.Done()
	t := time.NewTicker(sweepEvery)
	defer t.Stop()
	for {
		sessions, err := m.store.OpenSessions(m.ctx)
		if err != nil && m.ctx.Err() == nil {
			m.log.Error("sweep", "err", err)
		}
		for _, s := range sessions {
			m.wake(s)
		}
		select {
		case <-m.ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Wait blocks until every actor and the sweep have exited (after ctx is
// cancelled). Turns cut short stay 'running' and resume on the next start.
func (m *Manager) Wait(timeout time.Duration) {
	done := make(chan struct{})
	go func() { m.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(timeout):
		m.log.Warn("actors did not stop in time")
	}
}

func userText(in Input) string {
	if in.UserID == "" {
		return in.Text
	}
	return fmt.Sprintf("<@%s>: %s", in.UserID, in.Text)
}
