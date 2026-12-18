// Package store is the Postgres layer: sessions, the turns inbox, the
// transcript and sandboxes. IDs are uuids in the database and strings in Go.
package store

import (
	"context"
	_ "embed"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schema string

type Store struct{ pool *pgxpool.Pool }

// Open connects and applies schema.sql (idempotent).
func Open(ctx context.Context, url string) (*Store, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	if _, err := pool.Exec(ctx, schema); err != nil {
		pool.Close()
		return nil, fmt.Errorf("apply schema: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close() { s.pool.Close() }

type Session struct {
	ID          string
	Source      string
	ExternalKey string
	TeamID      string
	ChannelID   string
	ThreadTS    string
	CreatedBy   string
	Model       string
}

const sessionCols = `id::text, source, external_key, coalesce(team_id,''), coalesce(channel_id,''),
	coalesce(thread_ts,''), coalesce(created_by,''), model`

func scanSession(row pgx.Row) (Session, error) {
	var x Session
	err := row.Scan(&x.ID, &x.Source, &x.ExternalKey, &x.TeamID, &x.ChannelID, &x.ThreadTS, &x.CreatedBy, &x.Model)
	return x, err
}

// UpsertSession returns the session for (source, external_key), creating it
// from s if it doesn't exist yet.
func (s *Store) UpsertSession(ctx context.Context, in Session) (Session, error) {
	return scanSession(s.pool.QueryRow(ctx, `
		INSERT INTO sessions (source, external_key, team_id, channel_id, thread_ts, created_by, model)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (source, external_key) DO UPDATE SET last_active_at = now()
		RETURNING `+sessionCols,
		in.Source, in.ExternalKey, in.TeamID, in.ChannelID, in.ThreadTS, in.CreatedBy, in.Model))
}

// FindSession returns nil when there is no such session.
func (s *Store) FindSession(ctx context.Context, source, key string) (*Session, error) {
	x, err := scanSession(s.pool.QueryRow(ctx,
		`SELECT `+sessionCols+` FROM sessions WHERE source = $1 AND external_key = $2`, source, key))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &x, nil
}

func (s *Store) InsertSandbox(ctx context.Context, sessionID, podName, podUID, podIP string) (string, error) {
	var id string
	err := s.pool.QueryRow(ctx, `
		INSERT INTO sandboxes (session_id, pod_name, pod_uid, pod_ip, state)
		VALUES ($1, $2, $3, $4, 'ready') RETURNING id::text`,
		sessionID, podName, podUID, podIP).Scan(&id)
	return id, err
}

func (s *Store) EndSandbox(ctx context.Context, id, state string) error {
	_, err := s.pool.Exec(ctx,
		`UPDATE sandboxes SET state = $2, released_at = now() WHERE id = $1 AND state = 'ready'`, id, state)
	return err
}

// EndAllSandboxes marks every live sandbox released (used at startup, after
// the reaper has deleted the pods).
func (s *Store) EndAllSandboxes(ctx context.Context) error {
	_, err := s.pool.Exec(ctx,
		`UPDATE sandboxes SET state = 'released', released_at = now() WHERE state = 'ready'`)
	return err
}
