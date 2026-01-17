-- Applied by the consumer at startup. Every statement is idempotent.

CREATE TABLE IF NOT EXISTS events (
    event_id    uuid        PRIMARY KEY,
    user_id     text        NOT NULL,
    content_id  text        NOT NULL,
    type        text        NOT NULL CHECK (type IN ('play', 'pause', 'heartbeat', 'stop')),
    position_ms bigint      NOT NULL CHECK (position_ms >= 0),
    ts          timestamptz NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

-- Per-user, per-minute aggregates. The primary key is minute-first, which
-- serves the upsert and time-based retention; the per-user read path
-- (GET /stats/users/{id}) relies on the separate (user_id, minute) index.
CREATE TABLE IF NOT EXISTS user_minute_rollups (
    minute        timestamptz NOT NULL,
    user_id       text        NOT NULL,
    events        integer     NOT NULL DEFAULT 0,
    plays         integer     NOT NULL DEFAULT 0,
    pauses        integer     NOT NULL DEFAULT 0,
    heartbeats    integer     NOT NULL DEFAULT 0,
    stops         integer     NOT NULL DEFAULT 0,
    watch_time_ms bigint      NOT NULL DEFAULT 0,
    PRIMARY KEY (minute, user_id)
);

CREATE INDEX IF NOT EXISTS user_minute_rollups_user_minute_idx
    ON user_minute_rollups (user_id, minute);

-- Last known playback position per user, so watch time can be credited
-- across batches. Updated in the same transaction as the rollups.
CREATE TABLE IF NOT EXISTS user_state (
    user_id     text        PRIMARY KEY,
    content_id  text        NOT NULL,
    position_ms bigint      NOT NULL,
    ts          timestamptz NOT NULL
);
