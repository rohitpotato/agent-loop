package main

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func newTestDaemon(t *testing.T) (*daemon, *httptest.Server) {
	d := &daemon{
		podUID: "uid-1", workdir: t.TempDir(), maxOutput: 1024,
		maxTimeout: 5 * time.Second, sem: make(chan struct{}, 2),
		log: slog.New(slog.NewTextHandler(os.Stderr, nil)),
	}
	srv := httptest.NewServer(d.routes())
	t.Cleanup(srv.Close)
	return d, srv
}

func post(t *testing.T, url, body string, headers map[string]string) *http.Response {
	req, _ := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func TestBootstrapOnceAndUIDCheck(t *testing.T) {
	_, srv := newTestDaemon(t)

	if r := post(t, srv.URL+"/exec", `{"command":"true"}`, nil); r.StatusCode != http.StatusConflict {
		t.Errorf("exec before bootstrap: got %d, want 409", r.StatusCode)
	}
	if r := post(t, srv.URL+"/bootstrap", `{"session_id":"s","token":"t","expected_uid":"other"}`, nil); r.StatusCode != http.StatusForbidden {
		t.Errorf("wrong uid: got %d, want 403", r.StatusCode)
	}
	if r := post(t, srv.URL+"/bootstrap", `{"session_id":"s","token":"t","expected_uid":"uid-1"}`, nil); r.StatusCode != http.StatusOK {
		t.Fatalf("bootstrap: got %d", r.StatusCode)
	}
	if r := post(t, srv.URL+"/bootstrap", `{"session_id":"s2","token":"t2","expected_uid":"uid-1"}`, nil); r.StatusCode != http.StatusConflict {
		t.Errorf("second bootstrap: got %d, want 409", r.StatusCode)
	}

	cases := []struct {
		name    string
		headers map[string]string
		want    int
	}{
		{"no token", map[string]string{"X-Expected-Pod-UID": "uid-1"}, http.StatusUnauthorized},
		{"wrong token", map[string]string{"Authorization": "Bearer nope", "X-Expected-Pod-UID": "uid-1"}, http.StatusUnauthorized},
		{"wrong uid", map[string]string{"Authorization": "Bearer t", "X-Expected-Pod-UID": "uid-2"}, http.StatusForbidden},
		{"ok", map[string]string{"Authorization": "Bearer t", "X-Expected-Pod-UID": "uid-1"}, http.StatusOK},
	}
	for _, c := range cases {
		if r := post(t, srv.URL+"/exec", `{"command":"echo hi"}`, c.headers); r.StatusCode != c.want {
			t.Errorf("%s: got %d, want %d", c.name, r.StatusCode, c.want)
		}
	}
}

func TestExecResults(t *testing.T) {
	d, srv := newTestDaemon(t)
	d.setToken("s", "t")
	auth := map[string]string{"Authorization": "Bearer t", "X-Expected-Pod-UID": "uid-1"}
	exec := func(body string) execResult {
		r := post(t, srv.URL+"/exec", body, auth)
		var res execResult
		if err := json.NewDecoder(r.Body).Decode(&res); err != nil {
			t.Fatalf("decode: %v (HTTP %d)", err, r.StatusCode)
		}
		return res
	}

	if r := exec(`{"command":"echo out; echo err >&2; exit 3"}`); r.ExitCode != 3 || !strings.Contains(r.Output, "out") || !strings.Contains(r.Output, "err") {
		t.Errorf("exit/output: %+v", r)
	}
	// Files persist in the workdir across calls; cwd does not.
	exec(`{"command":"echo kept > f.txt; mkdir sub; cd sub"}`)
	if r := exec(`{"command":"cat f.txt; pwd"}`); !strings.Contains(r.Output, "kept") || strings.Contains(r.Output, "/sub") {
		t.Errorf("workspace semantics: %+v", r)
	}
	if r := exec(`{"command":"sleep 10 & sleep 10","timeout_seconds":1}`); !r.TimedOut || r.DurationMS > 4000 {
		t.Errorf("timeout should kill the process group quickly: %+v", r)
	}
	if r := exec(`{"command":"head -c 5000 /dev/zero | tr '\\0' a"}`); !r.Truncated || len(r.Output) != 1024 {
		t.Errorf("output should be capped at 1024 bytes: truncated=%v len=%d", r.Truncated, len(r.Output))
	}
}

func TestCapWriter(t *testing.T) {
	c := newCapWriter(5)
	c.Write([]byte("abc"))
	c.Write([]byte("defgh"))
	if !c.truncated() || c.String() != "abcde" {
		t.Errorf("got %q truncated=%v", c.String(), c.truncated())
	}
}
