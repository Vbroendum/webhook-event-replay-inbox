-- All timestamps are Unix milliseconds (UTC).

CREATE TABLE IF NOT EXISTS sources (
    id          TEXT PRIMARY KEY,          -- slug used in /in/{source_id}
    target_url  TEXT NOT NULL,
    created_at  INTEGER NOT NULL
) STRICT;

-- Immutable: exactly what was received. Never updated after insert.
CREATE TABLE IF NOT EXISTS events (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id    TEXT NOT NULL REFERENCES sources(id),
    host         TEXT NOT NULL,            -- original Host header
    raw_query    TEXT NOT NULL,            -- without the leading '?'
    headers      TEXT NOT NULL,            -- JSON: {"Name": ["value", ...]}
    raw_body     BLOB NOT NULL,            -- untouched bytes; signatures depend on it
    remote_addr  TEXT NOT NULL,
    received_at  INTEGER NOT NULL
) STRICT;

CREATE INDEX IF NOT EXISTS events_by_source ON events(source_id, id DESC);

-- Both the work queue (state = 'pending') and the delivery history.
-- An event's status is the state of its newest attempt.
CREATE TABLE IF NOT EXISTS delivery_attempts (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id         INTEGER NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    trigger          TEXT NOT NULL CHECK (trigger IN ('ingest', 'retry', 'replay')),
    state            TEXT NOT NULL DEFAULT 'pending'
                     CHECK (state IN ('pending', 'in_progress', 'succeeded', 'failed')),
    created_at       INTEGER NOT NULL,
    available_at     INTEGER NOT NULL,     -- not sent before this time
    started_at       INTEGER,
    finished_at      INTEGER,
    target_url       TEXT,                 -- the URL actually called
    response_status  INTEGER,              -- NULL if no response was received
    response_body    BLOB,                 -- truncated
    error            TEXT
) STRICT;

CREATE INDEX IF NOT EXISTS attempts_by_event ON delivery_attempts(event_id, id DESC);
CREATE INDEX IF NOT EXISTS attempts_pending ON delivery_attempts(available_at, id) WHERE state = 'pending';
