// Package slackbot is the Slack ingress, over Socket Mode: the bot opens an
// outbound websocket to Slack, so there is no public endpoint to protect.
package slackbot

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"strings"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"github.com/slack-go/slack/socketmode"

	"github.com/rohitpotato/agent-loop/internal/agent"
	"github.com/rohitpotato/agent-loop/internal/store"
)

// Submitter stores an input durably; an error means it was not stored.
type Submitter interface {
	Submit(ctx context.Context, sess store.Session, in agent.Input) error
}

type Bot struct {
	api   *slack.Client
	sm    *socketmode.Client
	store *store.Store
	model string
	log   *slog.Logger
	sink  Submitter

	botUserID string
	mention   *regexp.Regexp
}

func New(appToken, botToken string, st *store.Store, model string, log *slog.Logger) *Bot {
	api := slack.New(botToken, slack.OptionAppLevelToken(appToken))
	return &Bot{api: api, sm: socketmode.New(api), store: st, model: model, log: log}
}

// SetSink wires the agent manager in (the manager also needs the bot as its Output).
func (b *Bot) SetSink(s Submitter) { b.sink = s }

func (b *Bot) Run(ctx context.Context) error {
	auth, err := b.api.AuthTestContext(ctx)
	if err != nil {
		return fmt.Errorf("slack auth.test: %w", err)
	}
	b.botUserID = auth.UserID
	b.mention = regexp.MustCompile(`<@` + regexp.QuoteMeta(auth.UserID) + `(\|[^>]*)?>`)
	b.log.Info("slack connected", "bot_user", auth.UserID, "team", auth.TeamID)

	go b.events(ctx)
	return b.sm.RunContext(ctx)
}

func (b *Bot) events(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case evt, ok := <-b.sm.Events:
			if !ok {
				return
			}
			switch evt.Type {
			case socketmode.EventTypeEventsAPI:
				// Store, then ack. If storing fails, don't ack: Slack
				// redelivers, and the turn's unique external_id dedupes it.
				// Storing takes milliseconds, well inside Slack's 3 s.
				if e, ok := evt.Data.(slackevents.EventsAPIEvent); ok {
					if err := b.onEvent(ctx, e); err != nil {
						b.log.Error("inbound message not stored; leaving it for Slack to redeliver", "err", err)
						continue
					}
				}
				if evt.Request != nil {
					b.sm.Ack(*evt.Request)
				}
			case socketmode.EventTypeConnecting:
				b.log.Info("slack connecting")
			case socketmode.EventTypeConnected:
				b.log.Info("slack socket connected")
			case socketmode.EventTypeConnectionError:
				b.log.Warn("slack connection error", "data", evt.Data)
			case socketmode.EventTypeInvalidAuth:
				b.log.Error("slack invalid auth: check SLACK_APP_TOKEN / SLACK_BOT_TOKEN")
			}
		}
	}
}

type inbound struct {
	team, channel, channelType, user, botID, text, ts, threadTS string
}

func (b *Bot) onEvent(ctx context.Context, e slackevents.EventsAPIEvent) error {
	switch ev := e.InnerEvent.Data.(type) {
	case *slackevents.AppMentionEvent:
		return b.onMessage(ctx, inbound{team: e.TeamID, channel: ev.Channel, user: ev.User, botID: ev.BotID,
			text: ev.Text, ts: ev.TimeStamp, threadTS: ev.ThreadTimeStamp})
	case *slackevents.MessageEvent:
		// Plain new messages only: no edits, deletes, joins, bot posts.
		if ev.SubType != "" {
			return nil
		}
		return b.onMessage(ctx, inbound{team: e.TeamID, channel: ev.Channel, channelType: ev.ChannelType,
			user: ev.User, botID: ev.BotID, text: ev.Text, ts: ev.TimeStamp, threadTS: ev.ThreadTimeStamp})
	}
	return nil
}

// onMessage maps a Slack message to a session and stores it as a turn. A
// mention or a DM starts or continues a session; a plain reply continues a
// thread the bot is already in. One post can arrive as both app_mention and
// message, and Slack retries, so the turn is keyed on the message's ts, not
// the event id. A nil error means stored or deliberately ignored.
func (b *Bot) onMessage(ctx context.Context, m inbound) error {
	if m.user == "" || m.botID != "" || m.user == b.botUserID {
		return nil
	}
	root := m.threadTS
	if root == "" {
		root = m.ts
	}
	key := m.team + ":" + m.channel + ":" + root
	mentioned := b.mention.MatchString(m.text)
	isDM := m.channelType == "im"

	var sess store.Session
	switch {
	case mentioned || isDM:
		var err error
		sess, err = b.store.UpsertSession(ctx, store.Session{
			Source: "slack", ExternalKey: key, TeamID: m.team, ChannelID: m.channel,
			ThreadTS: root, CreatedBy: m.user, Model: b.model,
		})
		if err != nil {
			return fmt.Errorf("upsert session: %w", err)
		}
	case m.threadTS != "":
		s, err := b.store.FindSession(ctx, "slack", key)
		if err != nil {
			return fmt.Errorf("find session: %w", err)
		}
		if s == nil {
			return nil // a thread the bot isn't part of
		}
		sess = *s
	default:
		return nil
	}

	text := strings.TrimSpace(b.mention.ReplaceAllString(m.text, ""))
	if text == "" {
		text = "(empty message)"
	}
	b.log.Info("inbound message", "session", sess.ID, "user", m.user, "ts", m.ts)
	return b.sink.Submit(ctx, sess, agent.Input{Cause: "user", ExternalID: m.ts, UserID: m.user, Text: text})
}

// Post, Update, React and Unreact implement agent.Output.
func (b *Bot) Post(ctx context.Context, s store.Session, text string) (string, error) {
	_, ts, err := b.api.PostMessageContext(ctx, s.ChannelID,
		slack.MsgOptionText(text, false), slack.MsgOptionTS(s.ThreadTS))
	if err != nil {
		b.log.Warn("slack post failed", "err", err)
	}
	return ts, err
}

func (b *Bot) Update(ctx context.Context, s store.Session, ref, text string) error {
	_, _, _, err := b.api.UpdateMessageContext(ctx, s.ChannelID, ref, slack.MsgOptionText(text, false))
	if err != nil {
		b.log.Warn("slack update failed", "err", err)
	}
	return err
}

func (b *Bot) React(ctx context.Context, s store.Session, ref, name string) error {
	err := b.api.AddReactionContext(ctx, name, slack.NewRefToMessage(s.ChannelID, ref))
	if err != nil {
		b.log.Warn("slack reaction failed", "err", err)
	}
	return err
}

func (b *Bot) Unreact(ctx context.Context, s store.Session, ref, name string) error {
	err := b.api.RemoveReactionContext(ctx, name, slack.NewRefToMessage(s.ChannelID, ref))
	if err != nil && err.Error() != "no_reaction" {
		b.log.Warn("slack reaction removal failed", "err", err)
	}
	return err
}
