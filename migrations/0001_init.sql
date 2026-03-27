BEGIN;

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS events (
    event_id      uuid PRIMARY KEY,
    user_id       bigint NOT NULL,
    event_type    text   NOT NULL,
    event_ts      timestamptz NOT NULL,
    payload       jsonb  NOT NULL,
    status        text NOT NULL DEFAULT 'processing'
        CHECK (status IN ('processing', 'done', 'failed_permanent')),
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_events_user_id_created_at
    ON events (user_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_events_status_updated_at
    ON events (status, updated_at DESC);

CREATE TABLE IF NOT EXISTS notifications (
    id            bigserial PRIMARY KEY,
    event_id      uuid   NOT NULL REFERENCES events(event_id) ON DELETE CASCADE,
    user_id       bigint NOT NULL,
    channel       text   NOT NULL CHECK (channel IN ('email', 'push', 'sms')),
    status        text   NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'sent', 'failed_temp', 'failed_perm')),
    attempts      int    NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error    text   NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT uq_notifications_event_channel UNIQUE (event_id, channel)
);

CREATE INDEX IF NOT EXISTS idx_notifications_event_id
    ON notifications (event_id);

CREATE INDEX IF NOT EXISTS idx_notifications_status_updated_at
    ON notifications (status, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_notifications_user_id_created_at
    ON notifications (user_id, created_at DESC);

CREATE TABLE IF NOT EXISTS poison_messages (
    id            bigserial PRIMARY KEY,
    topic         text    NOT NULL,
    partition     int     NOT NULL,
    message_offset        bigint  NOT NULL,
    raw_value     bytea   NULL,
    error         text    NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_poison_messages_created_at
    ON poison_messages (created_at DESC);

COMMIT;