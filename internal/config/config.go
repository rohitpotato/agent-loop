// Package config reads the loop's settings from the environment.
// Locally a .env file is loaded first (see cmd/loop); in the cluster the
// values come from the pod spec and an ExternalSecret.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	Model     string
	MaxTokens int64
	MaxSteps  int

	// How long a session's actor (and its sandbox) stays alive with no input.
	SessionIdle time.Duration
	// Wall-clock limit for one turn.
	TurnTimeout time.Duration

	DatabaseURL string

	SlackAppToken string // xapp-..., Socket Mode
	SlackBotToken string // xoxb-...

	// "kube" creates one pod per session; "local" uses a sandboxd you run yourself.
	SandboxMode           string
	LocalSandboxURL       string
	LocalSandboxToken     string
	SandboxNamespace      string
	SandboxImage          string
	SandboxServiceAccount string
	SandboxDeadline       time.Duration

	ToolTimeout    time.Duration
	MaxToolTimeout time.Duration
}

func Load() (Config, error) {
	c := Config{
		Model:                 env("MODEL", "claude-haiku-5-5"),
		MaxTokens:             int64(envInt("MAX_TOKENS", 16000)),
		MaxSteps:              envInt("MAX_STEPS", 25),
		SessionIdle:           envDur("SESSION_IDLE", 15*time.Minute),
		TurnTimeout:           envDur("TURN_TIMEOUT", 20*time.Minute),
		DatabaseURL:           os.Getenv("DATABASE_URL"),
		SlackAppToken:         os.Getenv("SLACK_APP_TOKEN"),
		SlackBotToken:         os.Getenv("SLACK_BOT_TOKEN"),
		SandboxMode:           env("SANDBOX_MODE", "kube"),
		LocalSandboxURL:       env("LOCAL_SANDBOX_URL", "http://127.0.0.1:8080"),
		LocalSandboxToken:     os.Getenv("LOCAL_SANDBOX_TOKEN"),
		SandboxNamespace:      env("SANDBOX_NAMESPACE", "agent-sandbox"),
		SandboxImage:          os.Getenv("SANDBOX_IMAGE"),
		SandboxServiceAccount: env("SANDBOX_SERVICE_ACCOUNT", "agent-sandbox"),
		SandboxDeadline:       envDur("SANDBOX_DEADLINE", time.Hour),
		ToolTimeout:           envDur("TOOL_TIMEOUT", 60*time.Second),
		MaxToolTimeout:        envDur("MAX_TOOL_TIMEOUT", 5*time.Minute),
	}

	missing := []string{}
	for name, v := range map[string]string{
		"ANTHROPIC_API_KEY": os.Getenv("ANTHROPIC_API_KEY"),
		"DATABASE_URL":      c.DatabaseURL,
		"SLACK_APP_TOKEN":   c.SlackAppToken,
		"SLACK_BOT_TOKEN":   c.SlackBotToken,
	} {
		if v == "" {
			missing = append(missing, name)
		}
	}
	switch c.SandboxMode {
	case "kube":
		if c.SandboxImage == "" {
			missing = append(missing, "SANDBOX_IMAGE")
		}
	case "local":
		if c.LocalSandboxToken == "" {
			missing = append(missing, "LOCAL_SANDBOX_TOKEN")
		}
	default:
		return c, fmt.Errorf("SANDBOX_MODE must be kube or local, got %q", c.SandboxMode)
	}
	if len(missing) > 0 {
		return c, fmt.Errorf("missing required settings: %v", missing)
	}
	return c, nil
}

func env(k, def string) string {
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

func envDur(k string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(os.Getenv(k)); err == nil && v > 0 {
		return v
	}
	return def
}
