// Package store is the Postgres layer: sessions, turns, messages, sandboxes
// and inbound-event dedupe. IDs are uuids in the database and strings in Go.
package store

import (
	"context"
	_ "embed"
	"encoding/json"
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

// MarkInbound records an inbound event and reports whether it is new.
func (s *Store) MarkInbound(ctx context.Context, source, eventID string) (bool, error) {
	tag, err := s.pool.Exec(ctx,
		`INSERT INTO inbound_events (source, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
		source, eventID)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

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

func (s *Store) CreateTurn(ctx context.Context, sessionID, cause string) (string, error) {
	var id string
	err := s.pool.QueryRow(ctx,
		`INSERT INTO turns (session_id, cause, status) VALUES ($1, $2, 'running') RETURNING id::text`,
		sessionID, cause).Scan(&id)
	return id, err
}

type Usage struct {
	Input, Output, CacheRead, CacheWrite int64
}

func (u *Usage) Add(o Usage) {
	u.Input += o.Input
	u.Output += o.Output
	u.CacheRead += o.CacheRead
	u.CacheWrite += o.CacheWrite
}

func (s *Store) FinishTurn(ctx context.Context, turnID, status, stopReason, errMsg string, steps int, u Usage) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE turns SET status = $2, stop_reason = nullif($3, ''), error = nullif($4, ''), steps = $5,
		       input_tokens = $6, output_tokens = $7, cache_read_tokens = $8, cache_write_tokens = $9,
		       ended_at = now()
		WHERE id = $1`, turnID, status, stopReason, errMsg, steps, u.Input, u.Output, u.CacheRead, u.CacheWrite)
	return err
}

// FailRunningTurns marks turns left running by a crashed process. With one
// replica, anything still running at startup is orphaned.
func (s *Store) FailRunningTurns(ctx context.Context) (int64, error) {
	tag, err := s.pool.Exec(ctx,
		`UPDATE turns SET status = 'failed', error = 'orchestrator restarted', ended_at = now() WHERE status = 'running'`)
	return tag.RowsAffected(), err
}

type Message struct {
	SessionID  string
	Seq        int
	TurnID     string
	Role       string
	Content    json.RawMessage
	RequestID  string
	Model      string
	StopReason string
	Usage      *Usage // assistant rows only
	LatencyMS  int64
}

func (s *Store) AppendMessage(ctx context.Context, m Message) error {
	var in, out, cr, cw *int64
	if m.Usage != nil {
		in, out, cr, cw = &m.Usage.Input, &m.Usage.Output, &m.Usage.CacheRead, &m.Usage.CacheWrite
	}
	var latency *int64
	if m.LatencyMS > 0 {
		latency = &m.LatencyMS
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO messages (session_id, seq, turn_id, role, content, request_id, model, stop_reason,
		                      input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, latency_ms)
		VALUES ($1, $2, $3, $4, $5::json, nullif($6, ''), nullif($7, ''), nullif($8, ''), $9, $10, $11, $12, $13)`,
		m.SessionID, m.Seq, m.TurnID, m.Role, string(m.Content), m.RequestID, m.Model, m.StopReason,
		in, out, cr, cw, latency)
	return err
}

// LoadMessages returns the session's transcript in order.
func (s *Store) LoadMessages(ctx context.Context, sessionID string) ([]Message, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT seq, role, content::text FROM messages WHERE session_id = $1 ORDER BY seq`, sessionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Message
	for rows.Next() {
		var m Message
		var content string
		if err := rows.Scan(&m.Seq, &m.Role, &content); err != nil {
			return nil, err
		}
		m.SessionID = sessionID
		m.Content = json.RawMessage(content)
		out = append(out, m)
	}
	return out, rows.Err()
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
