// sandboxd is the exec daemon inside a sandbox pod. It holds no credentials
// of its own beyond the pod's read-only ServiceAccount token, which kubectl
// picks up.
//
//	GET  /healthz    liveness
//	POST /bootstrap  {session_id, token, expected_uid}; accepted once
//	POST /exec       {command, timeout_seconds}; needs the token and pod UID
//
// Each command runs as its own `bash -c` process group in /workspace, so
// files persist across calls but cwd and env don't.
package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

type daemon struct {
	podUID     string
	workdir    string
	maxOutput  int
	maxTimeout time.Duration
	sem        chan struct{}
	log        *slog.Logger

	mu        sync.Mutex
	tokenHash []byte // nil until bootstrapped
	sessionID string
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	d := &daemon{
		podUID:     os.Getenv("POD_UID"),
		workdir:    envOr("WORKDIR", "/workspace"),
		maxOutput:  envInt("MAX_OUTPUT_BYTES", 32*1024),
		maxTimeout: time.Duration(envInt("MAX_TIMEOUT_SECONDS", 300)) * time.Second,
		sem:        make(chan struct{}, envInt("MAX_CONCURRENCY", 4)),
		log:        log,
	}
	// Development: a fixed token, no bootstrap, no pod UID check.
	if tok := os.Getenv("SANDBOXD_DEV_TOKEN"); tok != "" {
		d.setToken("dev", tok)
		d.podUID = "local"
		log.Warn("dev mode: fixed token, no bootstrap")
	} else if d.podUID == "" {
		log.Error("POD_UID is required (downward API metadata.uid)")
		os.Exit(1)
	}

	srv := &http.Server{
		Addr:              envOr("LISTEN_ADDR", ":8080"),
		Handler:           d.routes(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(shutdown)
	}()
	log.Info("sandboxd listening", "addr", srv.Addr, "pod_uid", d.podUID)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("serve", "err", err)
		os.Exit(1)
	}
}

func (d *daemon) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.HandleFunc("POST /bootstrap", d.bootstrap)
	mux.HandleFunc("POST /exec", d.exec)
	return mux
}

func (d *daemon) setToken(sessionID, token string) {
	h := sha256.Sum256([]byte(token))
	d.tokenHash = h[:]
	d.sessionID = sessionID
}

func (d *daemon) bootstrap(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SessionID   string `json:"session_id"`
		Token       string `json:"token"`
		ExpectedUID string `json:"expected_uid"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil || req.Token == "" || req.SessionID == "" {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if subtle.ConstantTimeCompare([]byte(req.ExpectedUID), []byte(d.podUID)) != 1 {
		http.Error(w, "pod uid mismatch", http.StatusForbidden)
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.tokenHash != nil {
		http.Error(w, "already bootstrapped", http.StatusConflict)
		return
	}
	d.setToken(req.SessionID, req.Token)
	d.log.Info("bootstrapped", "session", req.SessionID)
	w.Write([]byte("ok"))
}

func (d *daemon) authorized(r *http.Request) (int, bool) {
	d.mu.Lock()
	hash := d.tokenHash
	d.mu.Unlock()
	if hash == nil {
		return http.StatusConflict, false // not bootstrapped
	}
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	got := sha256.Sum256([]byte(tok))
	if !ok || subtle.ConstantTimeCompare(got[:], hash) != 1 {
		return http.StatusUnauthorized, false
	}
	if subtle.ConstantTimeCompare([]byte(r.Header.Get("X-Expected-Pod-UID")), []byte(d.podUID)) != 1 {
		return http.StatusForbidden, false
	}
	return 0, true
}

type execResult struct {
	ExitCode   int    `json:"exit_code"`
	Output     string `json:"output"`
	Truncated  bool   `json:"truncated"`
	TimedOut   bool   `json:"timed_out"`
	DurationMS int64  `json:"duration_ms"`
}

func (d *daemon) exec(w http.ResponseWriter, r *http.Request) {
	if code, ok := d.authorized(r); !ok {
		http.Error(w, http.StatusText(code), code)
		return
	}
	var req struct {
		Command        string `json:"command"`
		TimeoutSeconds int    `json:"timeout_seconds"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256*1024)).Decode(&req); err != nil || strings.TrimSpace(req.Command) == "" {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	timeout := time.Duration(req.TimeoutSeconds) * time.Second
	if timeout <= 0 || timeout > d.maxTimeout {
		timeout = d.maxTimeout
	}

	// Cap concurrent commands; wait while the caller is still there.
	select {
	case d.sem <- struct{}{}:
		defer func() { <-d.sem }()
	case <-r.Context().Done():
		return
	}

	res := d.run(r.Context(), req.Command, timeout)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(res)
}

// run executes one command. The context is the HTTP request's, so a caller
// that disconnects (turn interrupted) kills the command too.
func (d *daemon) run(ctx context.Context, command string, timeout time.Duration) execResult {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	start := time.Now()
	out := newCapWriter(d.maxOutput)
	cmd := exec.CommandContext(ctx, "bash", "-c", command)
	cmd.Dir = d.workdir
	cmd.Stdout = out
	cmd.Stderr = out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// Kill the whole process group, not just bash.
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 2 * time.Second

	err := cmd.Run()
	res := execResult{
		Output:     out.String(),
		Truncated:  out.truncated(),
		DurationMS: time.Since(start).Milliseconds(),
	}
	var exitErr *exec.ExitError
	switch {
	case ctx.Err() == context.DeadlineExceeded:
		res.TimedOut, res.ExitCode = true, -1
	case errors.As(err, &exitErr):
		res.ExitCode = exitErr.ExitCode()
	case err != nil:
		res.ExitCode = -1
		res.Output += "\n[sandboxd: " + err.Error() + "]"
	}
	return res
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil && v > 0 {
		return v
	}
	return def
}
