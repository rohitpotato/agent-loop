// Package sandbox gives a session somewhere to run commands: a pod running
// sandboxd (cmd/sandboxd), reached over HTTP at its pod IP. Every call
// carries the session token and the pod UID the loop expects, so a pod IP
// that was reused by another pod can never receive this session's commands.
package sandbox

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// ErrLost means the sandbox is gone or no longer accepts this session's
// token (pod deleted, deadline hit, IP reused). Its state is lost.
var ErrLost = errors.New("sandbox lost")

type Provider interface {
	// Acquire returns a ready, bootstrapped sandbox for the session.
	Acquire(ctx context.Context, sessionID string) (*Box, error)
	// Release tears the sandbox down. Safe to call on a lost box.
	Release(ctx context.Context, b *Box) error
}

type Box struct {
	Name    string // pod name
	UID     string // pod UID
	IP      string
	baseURL string
	token   string
	http    *http.Client
	DBID    string // sandboxes row, set by the caller
}

type ExecResult struct {
	ExitCode   int    `json:"exit_code"`
	Output     string `json:"output"`
	Truncated  bool   `json:"truncated"`
	TimedOut   bool   `json:"timed_out"`
	DurationMS int64  `json:"duration_ms"`
}

func newBox(name, uid, ip, baseURL, token string) *Box {
	return &Box{
		Name: name, UID: uid, IP: ip, baseURL: baseURL, token: token,
		// No client timeout: each call is bounded by its context.
		http: &http.Client{},
	}
}

func newToken() string {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// Exec runs one command. The daemon enforces timeout; ctx bounds the HTTP
// call and cancels the command if the turn is cancelled.
func (b *Box) Exec(ctx context.Context, command string, timeout time.Duration) (ExecResult, error) {
	body, _ := json.Marshal(map[string]any{
		"command":         command,
		"timeout_seconds": int(timeout.Seconds()),
	})
	ctx, cancel := context.WithTimeout(ctx, timeout+15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.baseURL+"/exec", bytes.NewReader(body))
	if err != nil {
		return ExecResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+b.token)
	req.Header.Set("X-Expected-Pod-UID", b.UID)

	resp, err := b.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ExecResult{}, ctx.Err()
		}
		// Connection refused / no route: the pod is gone.
		return ExecResult{}, fmt.Errorf("%w: %v", ErrLost, err)
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusConflict:
		return ExecResult{}, fmt.Errorf("%w: daemon refused the session (HTTP %d)", ErrLost, resp.StatusCode)
	default:
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return ExecResult{}, fmt.Errorf("sandbox exec: HTTP %d: %s", resp.StatusCode, msg)
	}
	var r ExecResult
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return ExecResult{}, fmt.Errorf("sandbox exec: decode: %w", err)
	}
	return r, nil
}

func (b *Box) healthy(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, b.baseURL+"/healthz", nil)
	resp, err := b.http.Do(req)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// bootstrap hands the daemon its one session token. The daemon accepts this
// once, and only if expected_uid matches its own pod UID.
func (b *Box) bootstrap(ctx context.Context, sessionID string) error {
	body, _ := json.Marshal(map[string]string{
		"session_id":   sessionID,
		"token":        b.token,
		"expected_uid": b.UID,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.baseURL+"/bootstrap", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := b.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("bootstrap: HTTP %d: %s", resp.StatusCode, msg)
	}
	return nil
}

// waitHealthy polls /healthz until it answers or ctx ends.
func (b *Box) waitHealthy(ctx context.Context) error {
	t := time.NewTicker(300 * time.Millisecond)
	defer t.Stop()
	for {
		if b.healthy(ctx) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("sandbox never became healthy: %w", ctx.Err())
		case <-t.C:
		}
	}
}
