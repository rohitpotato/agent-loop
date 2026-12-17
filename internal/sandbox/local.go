package sandbox

import "context"

// Local points every session at one sandboxd you run yourself, started with
// SANDBOXD_DEV_TOKEN (no bootstrap, no pod UID). For development only: there
// is no isolation between sessions.
type Local struct {
	URL   string
	Token string
}

func (l *Local) Acquire(ctx context.Context, sessionID string) (*Box, error) {
	b := newBox("local", "local", "127.0.0.1", l.URL, l.Token)
	if err := b.waitHealthy(ctx); err != nil {
		return nil, err
	}
	return b, nil
}

func (l *Local) Release(ctx context.Context, b *Box) error { return nil }
