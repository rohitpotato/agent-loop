package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
)

// ErrFenced means the turn was claimed again after the caller claimed it (a
// newer process took it over). The caller has lost the turn and must stop.
var ErrFenced = errors.New("turn was reclaimed")

// Turn is a claimed turn. Fence is the caller's claim: pass it to every write.
type Turn struct {
	ID         string
	SessionID  string
	Seq        int
	ExternalID string
	Cause      string
	Fence      int
	ReplyRef   string
}

// AddTurn stores an inbound input as a pending turn with its step-0 message,
// in one transaction. created is false when the input was already stored
// (a retried or duplicate delivery). queued is true when an earlier turn of
// the session is still open, so this one waits.
func (s *Store) AddTurn(ctx context.Context, sessionID, externalID, cause string, content json.RawMessage) (created, queued bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, false, err
	}
	defer tx.Rollback(ctx)

	// Lock the session row so two inputs can't take the same seq.
	if _, err := tx.Exec(ctx, `SELECT 1 FROM sessions WHERE id = $1 FOR UPDATE`, sessionID); err != nil {
		return false, false, err
	}
	var turnID string
	var seq int
	err = tx.QueryRow(ctx, `
		INSERT INTO turns (session_id, seq, external_id, cause)
		SELECT $1, coalesce(max(seq), 0) + 1, $2, $3 FROM turns WHERE session_id = $1
		ON CONFLICT (session_id, external_id) DO NOTHING
		RETURNING id::text, seq`, sessionID, externalID, cause).Scan(&turnID, &seq)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO messages (turn_id, step, role, content) VALUES ($1, 0, 'user', $2::json)`,
		turnID, string(content)); err != nil {
		return false, false, err
	}
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM turns WHERE session_id = $1 AND seq < $2 AND status IN ('pending', 'running'))`,
		sessionID, seq).Scan(&queued); err != nil {
		return false, false, err
	}
	if _, err := tx.Exec(ctx, `UPDATE sessions SET last_active_at = now() WHERE id = $1`, sessionID); err != nil {
		return false, false, err
	}
	return true, queued, tx.Commit(ctx)
}

// ClaimNext claims the session's oldest open turn and bumps its fence. It
// returns nil when nothing is open. A turn still 'running' here was left by a
// process that is gone (only the session's actor claims, and it claims only
// between turns), so taking it over is how a crashed turn resumes.
func (s *Store) ClaimNext(ctx context.Context, sessionID string) (*Turn, error) {
	var t Turn
	err := s.pool.QueryRow(ctx, `
		UPDATE turns SET status = 'running', fence = fence + 1, started_at = coalesce(started_at, now())
		WHERE id = (SELECT id FROM turns WHERE session_id = $1 AND status IN ('pending', 'running')
		            ORDER BY seq LIMIT 1 FOR UPDATE)
		RETURNING id::text, session_id::text, seq, external_id, cause, fence, coalesce(reply_ref, '')`,
		sessionID).Scan(&t.ID, &t.SessionID, &t.Seq, &t.ExternalID, &t.Cause, &t.Fence, &t.ReplyRef)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &t, nil
}

// SetReplyRef records the Slack placeholder reply, so a resumed turn edits it
// instead of posting a new one.
func (s *Store) SetReplyRef(ctx context.Context, turnID string, fence int, ref string) error {
	tag, err := s.pool.Exec(ctx,
		`UPDATE turns SET reply_ref = $3 WHERE id = $1 AND fence = $2 AND status = 'running'`, turnID, fence, ref)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrFenced
	}
	return nil
}

// FinishTurn sets a terminal status and totals the turn's steps and tokens
// from its messages, so the totals are right across resumed attempts.
func (s *Store) FinishTurn(ctx context.Context, turnID string, fence int, status, stopReason, errMsg string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE turns t SET status = $3, stop_reason = nullif($4, ''), error = nullif($5, ''), ended_at = now(),
		       steps = m.steps, input_tokens = m.input, output_tokens = m.output,
		       cache_read_tokens = m.cache_read, cache_write_tokens = m.cache_write
		FROM (SELECT count(*) FILTER (WHERE role = 'assistant') AS steps,
		             coalesce(sum(input_tokens), 0) AS input, coalesce(sum(output_tokens), 0) AS output,
		             coalesce(sum(cache_read_tokens), 0) AS cache_read, coalesce(sum(cache_write_tokens), 0) AS cache_write
		      FROM messages WHERE turn_id = $1) m
		WHERE t.id = $1 AND t.fence = $2 AND t.status = 'running'`,
		turnID, fence, status, stopReason, errMsg)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrFenced
	}
	return nil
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

// Message is one transcript row.
type Message struct {
	TurnID     string
	Step       int
	Role       string
	Content    json.RawMessage
	RequestID  string
	Model      string
	StopReason string
	Usage      *Usage // assistant rows only
	LatencyMS  int64
}

// AppendMessage adds a transcript row to a turn the caller holds. The fence
// check and the insert are one statement; FOR SHARE makes a concurrent claim
// wait, or makes this see it. ErrFenced if the turn was reclaimed.
func (s *Store) AppendMessage(ctx context.Context, fence int, m Message) error {
	var in, out, cr, cw *int64
	if m.Usage != nil {
		in, out, cr, cw = &m.Usage.Input, &m.Usage.Output, &m.Usage.CacheRead, &m.Usage.CacheWrite
	}
	var latency *int64
	if m.LatencyMS > 0 {
		latency = &m.LatencyMS
	}
	tag, err := s.pool.Exec(ctx, `
		WITH t AS (SELECT id FROM turns WHERE id = $1 AND fence = $2 AND status = 'running' FOR SHARE)
		INSERT INTO messages (turn_id, step, role, content, request_id, model, stop_reason,
		                      input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, latency_ms)
		SELECT t.id, $3, $4, $5::json, nullif($6, ''), nullif($7, ''), nullif($8, ''), $9, $10, $11, $12, $13 FROM t`,
		m.TurnID, fence, m.Step, m.Role, string(m.Content), m.RequestID, m.Model, m.StopReason,
		in, out, cr, cw, latency)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrFenced
	}
	return nil
}

// Transcript returns the session's messages for turns up to and including
// seq, in replay order. Later turns' stored inputs are left out.
func (s *Store) Transcript(ctx context.Context, sessionID string, seq int) ([]Message, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT m.turn_id::text, m.step, m.role, m.content::text, coalesce(m.stop_reason, '')
		FROM messages m JOIN turns t ON t.id = m.turn_id
		WHERE t.session_id = $1 AND t.seq <= $2
		ORDER BY t.seq, m.step`, sessionID, seq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Message
	for rows.Next() {
		var m Message
		var content string
		if err := rows.Scan(&m.TurnID, &m.Step, &m.Role, &content, &m.StopReason); err != nil {
			return nil, err
		}
		m.Content = json.RawMessage(content)
		out = append(out, m)
	}
	return out, rows.Err()
}

// OpenSessions lists sessions that have pending or running turns. At startup
// that finds turns a crashed process left behind; afterwards it catches any
// session whose wake-up was missed.
func (s *Store) OpenSessions(ctx context.Context) ([]Session, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+sessionCols+` FROM sessions
		WHERE id IN (SELECT session_id FROM turns WHERE status IN ('pending', 'running'))`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Session
	for rows.Next() {
		x, err := scanSession(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, x)
	}
	return out, rows.Err()
}
