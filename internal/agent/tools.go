package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"

	"github.com/rohitpotato/agent-loop/internal/sandbox"
)

// The tool set is constant on every request: changing it between requests
// would invalidate the prompt cache. Permissions are enforced by RBAC and
// NetworkPolicy, not by hiding tools.
var toolDefs = []anthropic.ToolUnionParam{{OfTool: &anthropic.ToolParam{
	Name: "shell",
	Description: anthropic.String("Run a bash command in this session's sandbox and return its combined stdout/stderr, exit code and duration. " +
		"Each call is a new process in /workspace: files persist across calls, cwd and env vars do not. " +
		"kubectl is configured read-only for the cluster. Output over ~32KB is cut off; filter it (grep, --tail, jq) to keep it small."),
	InputSchema: anthropic.ToolInputSchemaParam{
		Properties: map[string]any{
			"command": map[string]any{
				"type":        "string",
				"description": "The bash command to run.",
			},
			"timeout_seconds": map[string]any{
				"type":        "integer",
				"description": "Optional timeout in seconds (default 60, max 300).",
			},
		},
		Required:    []string{"command"},
		ExtraFields: map[string]any{"additionalProperties": false},
	},
	Strict: anthropic.Bool(true),
}}}

type toolCall struct {
	ID    string
	Name  string
	Input json.RawMessage
}

type toolResult struct {
	ID      string
	Content string
	IsError bool
}

// runTools executes every tool call of one step concurrently and returns the
// results in the same order. One failure never cancels its siblings, so this
// is a WaitGroup, not errgroup.WithContext.
func (a *actor) runTools(ctx context.Context, calls []toolCall) []toolResult {
	results := make([]toolResult, len(calls))
	var wg sync.WaitGroup
	for i, c := range calls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = a.runTool(ctx, c)
		}()
	}
	wg.Wait()
	return results
}

func (a *actor) runTool(ctx context.Context, c toolCall) toolResult {
	fail := func(format string, args ...any) toolResult {
		return toolResult{ID: c.ID, Content: fmt.Sprintf(format, args...), IsError: true}
	}
	if c.Name != "shell" {
		return fail("unknown tool %q", c.Name)
	}
	var in struct {
		Command        string `json:"command"`
		TimeoutSeconds int    `json:"timeout_seconds"`
	}
	if err := json.Unmarshal(c.Input, &in); err != nil || strings.TrimSpace(in.Command) == "" {
		return fail("invalid input: expected {\"command\": \"...\"}")
	}
	timeout := a.m.cfg.ToolTimeout
	if in.TimeoutSeconds > 0 {
		timeout = min(time.Duration(in.TimeoutSeconds)*time.Second, a.m.cfg.MaxToolTimeout)
	}

	box, err := a.sandbox(ctx)
	if err != nil {
		a.log.Error("sandbox acquire failed", "err", err)
		return fail("could not start a sandbox: %v", err)
	}
	ranAt := time.Now().UTC().Format(time.RFC3339)
	res, err := box.Exec(ctx, in.Command, timeout)
	if errors.Is(err, sandbox.ErrLost) {
		a.releaseBox()
		return fail("The sandbox was lost (%v). Its /workspace is gone. The next command will run in a fresh sandbox.", err)
	}
	if err != nil {
		return fail("exec failed: %v", err)
	}
	a.log.Info("tool ran", "tool_use_id", c.ID, "exit", res.ExitCode, "ms", res.DurationMS, "truncated", res.Truncated)

	var b strings.Builder
	fmt.Fprintf(&b, "exit_code: %d\nduration: %dms\nran_at: %s\n", res.ExitCode, res.DurationMS, ranAt)
	if res.TimedOut {
		fmt.Fprintf(&b, "timed_out: true (limit %s)\n", timeout)
	}
	if res.Truncated {
		b.WriteString("truncated: true (output cut off at the size limit)\n")
	}
	b.WriteString("---\n")
	if res.Output == "" {
		b.WriteString("(no output)")
	} else {
		b.WriteString(res.Output)
	}
	// A non-zero exit is information for the model, not a tool failure.
	return toolResult{ID: c.ID, Content: b.String(), IsError: res.TimedOut}
}
