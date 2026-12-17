-- Applied on every start; every statement is idempotent. Real migrations
-- (a versioned tool) come when the schema first needs to change.

-- One Slack thread (or API conversation) = one session.
CREATE TABLE IF NOT EXISTS sessions (
    id             uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    source         text NOT NULL,            -- 'slack'
    external_key   text NOT NULL,            -- slack: team_id:channel_id:thread_ts
    team_id        text,
    channel_id     text,
    thread_ts      text,
    created_by     text,
    model          text NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    last_active_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (source, external_key)
);

-- One inbound input -> final answer. Header row: status, cause, totals.
CREATE TABLE IF NOT EXISTS turns (
    id                 uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    session_id         uuid NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    cause              text NOT NULL,        -- user | schedule | trigger
    status             text NOT NULL,        -- running | done | failed
    stop_reason        text,
    error              text,
    steps              int    NOT NULL DEFAULT 0,
    input_tokens       bigint NOT NULL DEFAULT 0,
    output_tokens      bigint NOT NULL DEFAULT 0,
    cache_read_tokens  bigint NOT NULL DEFAULT 0,
    cache_write_tokens bigint NOT NULL DEFAULT 0,
    started_at         timestamptz NOT NULL DEFAULT now(),
    ended_at           timestamptz
);
CREATE INDEX IF NOT EXISTS turns_session ON turns (session_id, started_at);
CREATE INDEX IF NOT EXISTS turns_running ON turns (status) WHERE status = 'running';

-- The transcript, append-only. content is the API message exactly as sent
-- (json, not jsonb, so the bytes are kept as written). Assistant rows are
-- also the step log: one row = one model call.
CREATE TABLE IF NOT EXISTS messages (
    session_id         uuid NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    seq                int  NOT NULL,
    turn_id            uuid NOT NULL REFERENCES turns(id),
    role               text NOT NULL CHECK (role IN ('user', 'assistant', 'system')),
    content            json NOT NULL,
    request_id         text,
    model              text,
    stop_reason        text,
    input_tokens       int,
    output_tokens      int,
    cache_read_tokens  int,
    cache_write_tokens int,
    latency_ms         int,
    created_at         timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id, seq)
);
CREATE INDEX IF NOT EXISTS messages_turn ON messages (turn_id);

-- Sandbox pods. Many per session over its life, at most one live.
CREATE TABLE IF NOT EXISTS sandboxes (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    session_id  uuid NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    pod_name    text NOT NULL,
    pod_uid     text NOT NULL,
    pod_ip      text NOT NULL,
    state       text NOT NULL,               -- ready | released | lost
    created_at  timestamptz NOT NULL DEFAULT now(),
    released_at timestamptz
);
CREATE UNIQUE INDEX IF NOT EXISTS sandboxes_one_live ON sandboxes (session_id) WHERE state = 'ready';

-- Dedupe of inbound events (Slack retries, app_mention + message for one post).
CREATE TABLE IF NOT EXISTS inbound_events (
    source      text NOT NULL,
    event_id    text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source, event_id)
);
