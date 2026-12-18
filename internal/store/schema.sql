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

-- The inbox. One inbound input (a Slack message, later an alert or a
-- schedule) = one turn. Postgres is the queue: a turn waits here as
-- 'pending' until its session's actor claims it. Turns of one session run
-- strictly in seq order.
--
-- fence is bumped on every claim. Every write for a turn checks it, so a
-- process that lost the turn (crashed, partitioned, replaced) can't write.
-- It doubles as the attempt counter.
CREATE TABLE IF NOT EXISTS turns (
    id                 uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    session_id         uuid NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    seq                int  NOT NULL,        -- 1, 2, 3... per session
    external_id        text NOT NULL,        -- slack: the message ts; dedupes retries
    cause              text NOT NULL,        -- user | schedule | trigger
    status             text NOT NULL DEFAULT 'pending'
                       CHECK (status IN ('pending', 'running', 'done', 'failed')),
    fence              int  NOT NULL DEFAULT 0,
    reply_ref          text,                 -- slack ts of the placeholder reply
    stop_reason        text,
    error              text,
    steps              int    NOT NULL DEFAULT 0,
    input_tokens       bigint NOT NULL DEFAULT 0,
    output_tokens      bigint NOT NULL DEFAULT 0,
    cache_read_tokens  bigint NOT NULL DEFAULT 0,
    cache_write_tokens bigint NOT NULL DEFAULT 0,
    created_at         timestamptz NOT NULL DEFAULT now(),
    started_at         timestamptz,
    ended_at           timestamptz,
    UNIQUE (session_id, seq),
    UNIQUE (session_id, external_id)
);
CREATE INDEX IF NOT EXISTS turns_open ON turns (session_id, seq) WHERE status IN ('pending', 'running');

-- The transcript, append-only. content is the API message exactly as sent
-- (json, not jsonb, so the bytes are kept as written). Step 0 is the
-- inbound message, stored on receipt; later steps are the model's replies
-- and tool results. Assistant rows are also the step log: one row = one
-- model call. Replay order is (turns.seq, step).
CREATE TABLE IF NOT EXISTS messages (
    turn_id            uuid NOT NULL REFERENCES turns(id) ON DELETE CASCADE,
    step               int  NOT NULL,
    role               text NOT NULL CHECK (role IN ('user', 'assistant')),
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
    PRIMARY KEY (turn_id, step)
);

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
