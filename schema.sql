CREATE TABLE streams (
    stream_id text PRIMARY KEY,
    latest bigint NOT NULL DEFAULT 0
);
CREATE TABLE outbox (
    event_id text PRIMARY KEY,
    stream_id text NOT NULL REFERENCES streams,
    version bigint NOT NULL CHECK (version > 0),
    message text NOT NULL CHECK (octet_length(message) BETWEEN 1 AND 4096),
    state text NOT NULL CHECK (state IN ('queued','sent','superseded','dead')),
    attempts integer NOT NULL DEFAULT 0,
    due_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (stream_id, version)
);
CREATE INDEX ready ON outbox (due_at, event_id) WHERE state = 'queued';
CREATE INDEX pending ON outbox (stream_id) WHERE state = 'queued';

-- The fake provider commits independently. No FK to the worker transaction.
CREATE TABLE receipts (
    event_id text PRIMARY KEY,
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
