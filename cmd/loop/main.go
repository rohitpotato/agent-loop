// loop is the trusted half of the agent: Slack in, Claude, tools in the
// sandbox, Postgres for every message. It is the only component that holds
// the API key.
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/joho/godotenv"

	"github.com/rohitpotato/agent-loop/internal/agent"
	"github.com/rohitpotato/agent-loop/internal/config"
	"github.com/rohitpotato/agent-loop/internal/sandbox"
	"github.com/rohitpotato/agent-loop/internal/slackbot"
	"github.com/rohitpotato/agent-loop/internal/store"
)

func main() {
	_ = godotenv.Load() // local development; in the cluster env comes from the pod spec
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("exiting", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	st, err := store.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer st.Close()

	var sb sandbox.Provider
	switch cfg.SandboxMode {
	case "local":
		sb = &sandbox.Local{URL: cfg.LocalSandboxURL, Token: cfg.LocalSandboxToken}
	case "kube":
		kc, err := sandbox.NewKubeClient()
		if err != nil {
			return err
		}
		k := &sandbox.Kube{
			Client: kc, Namespace: cfg.SandboxNamespace, Image: cfg.SandboxImage,
			ServiceAccount: cfg.SandboxServiceAccount, Deadline: cfg.SandboxDeadline,
			Log: log.With("component", "sandbox"),
		}
		// One replica owns every sandbox, so anything left over is orphaned.
		n, err := k.ReapAll(ctx)
		if err != nil {
			return err
		}
		log.Info("reaped leftover sandboxes", "count", n)
		sb = k
	}
	// Sandbox rows a previous process left live are stale in every mode;
	// resumed turns need a fresh one.
	if err := st.EndAllSandboxes(ctx); err != nil {
		return err
	}

	client := anthropic.NewClient() // reads ANTHROPIC_API_KEY
	bot := slackbot.New(cfg.SlackAppToken, cfg.SlackBotToken, st, cfg.Model, log.With("component", "slack"))
	// The manager's first sweep resumes turns a previous process left open.
	mgr := agent.NewManager(ctx, cfg, client, st, sb, bot, log.With("component", "agent"))
	bot.SetSink(mgr)

	log.Info("starting", "model", cfg.Model, "sandbox_mode", cfg.SandboxMode)
	err = bot.Run(ctx)
	stop()
	mgr.Wait(30 * time.Second) // actors release their sandboxes on the way out
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
