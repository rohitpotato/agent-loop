package agent

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/rohitpotato/agent-loop/internal/sandbox"
	"github.com/rohitpotato/agent-loop/internal/store"
)

// maxAttempts is how many times a turn may be claimed. Every claim (a retry,
// or a resume after a crash or restart) bumps the turn's fence; past this,
// the turn fails, so one bad input can't crash-loop the loop.
const maxAttempts = 3

// actor owns one active session: it claims the session's turns from the
// inbox in order, runs them one at a time, and keeps the session's sandbox
// between turns. It holds no queue of its own: wake is only a nudge to check
// Postgres, which is where waiting inputs live.
type actor struct {
	m    *Manager
	sess store.Session
	wake chan struct{}
	log  *slog.Logger

	boxMu sync.Mutex // guards box; also makes sandbox creation single-flight
	box   *sandbox.Box
}

func newActor(m *Manager, sess store.Session) *actor {
	return &actor{m: m, sess: sess, wake: make(chan struct{}, 1), log: m.log.With("session", sess.ID)}
}

func (a *actor) run(ctx context.Context) {
	defer a.releaseBox()
	idle := time.NewTimer(a.m.cfg.SessionIdle)
	defer idle.Stop()
	for {
		a.drain(ctx)
		idle.Reset(a.m.cfg.SessionIdle)
		select {
		case <-ctx.Done():
			return
		case <-a.wake:
		case <-idle.C:
			if a.m.retire(a) {
				a.log.Info("session idle, releasing sandbox")
				return
			}
		}
	}
}

// drain runs open turns, oldest first, until none is left. A turn that asks
// to be retried stays 'running' and is claimed again after a backoff.
func (a *actor) drain(ctx context.Context) {
	for ctx.Err() == nil {
		t, err := a.m.store.ClaimNext(ctx, a.sess.ID)
		if err != nil {
			if ctx.Err() == nil {
				a.log.Error("claim turn", "err", err) // the next wake or sweep tries again
			}
			return
		}
		if t == nil {
			return
		}
		if a.runTurn(ctx, t) {
			if !sleep(ctx, backoff(t.Fence)) {
				return
			}
		}
	}
}

// backoff grows with the attempt number: 2-4 s, then 4-8 s, ... at most 30 s.
func backoff(attempt int) time.Duration {
	base := min(4*time.Second<<max(attempt-1, 0), 30*time.Second)
	return base/2 + rand.N(base/2+1)
}

// sleep waits d, or returns false if ctx ends first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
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
