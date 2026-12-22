// Package agent runs sessions: one actor goroutine per active session owns
// its transcript and runs its turns one after another. Different sessions
// run concurrently.
package agent

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"

	"github.com/rohitpotato/agent-loop/internal/config"
	"github.com/rohitpotato/agent-loop/internal/sandbox"
	"github.com/rohitpotato/agent-loop/internal/store"
)

// Input is one inbound message for a session.
type Input struct {
	Cause  string // "user"
	UserID string
	Text   string
}

// Output is how a turn talks back to the thread (Slack today).
type Output interface {
	// Post adds a message to the session's thread and returns a reference to it.
	Post(ctx context.Context, s store.Session, text string) (string, error)
	// Update replaces a message posted earlier.
	Update(ctx context.Context, s store.Session, ref, text string) error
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

func NewManager(ctx context.Context, cfg config.Config, client anthropic.Client, st *store.Store,
	sb sandbox.Provider, out Output, log *slog.Logger) *Manager {
	return &Manager{
		cfg: cfg, client: client, store: st, sandboxes: sb, out: out, log: log,
		actors: map[string]*actor{}, ctx: ctx,
	}
}

// Enqueue hands an input to the session's actor, starting one if needed.
// It never blocks: a full inbox drops the message and says so.
func (m *Manager) Enqueue(sess store.Session, in Input) {
	m.mu.Lock()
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
	case a.inbox <- in:
		m.mu.Unlock()
	default:
		m.mu.Unlock()
		m.log.Warn("inbox full, dropping message", "session", sess.ID)
		m.out.Post(m.ctx, sess, "I'm still catching up on this thread; please resend that in a moment.")
	}
}

// retire removes an idle actor, unless an input arrived meanwhile. Holding
// m.mu here and in Enqueue means no input can be sent to a retired actor.
func (m *Manager) retire(a *actor) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(a.inbox) > 0 {
		return false
	}
	delete(m.actors, a.sess.ID)
	return true
}

// Wait blocks until every actor has exited (after ctx is cancelled).
func (m *Manager) Wait(timeout time.Duration) {
	done := make(chan struct{})
	go func() { m.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(timeout):
		m.log.Warn("actors did not stop in time")
	}
}
