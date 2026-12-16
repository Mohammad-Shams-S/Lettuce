-- targets: one row per monitored URL.
-- Populated/updated by the writer from the target snapshot carried in each event.
CREATE TABLE targets (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name             TEXT NOT NULL UNIQUE,
    url              TEXT NOT NULL UNIQUE,
    interval_seconds INTEGER NOT NULL CHECK (interval_seconds BETWEEN 5 AND 300),
    regex            TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- checks: one row per check result. event_id is the idempotency key.
CREATE TABLE checks (
    event_id         UUID PRIMARY KEY,
    target_id        BIGINT NOT NULL REFERENCES targets (id) ON DELETE CASCADE,
    checked_at       TIMESTAMPTZ NOT NULL,
    received_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    response_time_ms INTEGER   CHECK (response_time_ms >= 0),
    status_code      SMALLINT  CHECK (status_code BETWEEN 100 AND 599),
    regex_matched    BOOLEAN,
    failure_reason   TEXT      CHECK (
        failure_reason IN (
            'dns', 'timeout', 'connection_refused',
            'tls', 'too_many_redirects', 'other'
        )
    ),

    -- A check is either a completed HTTP exchange (status_code set)
    -- or a transport failure (failure_reason set). Never both, never neither.
    CONSTRAINT checks_outcome_consistent CHECK (
        (status_code IS NOT NULL AND failure_reason IS NULL)
        OR (status_code IS NULL AND failure_reason IS NOT NULL)
    )
);

-- The one index every API query rides on.
-- DESC so ORDER BY checked_at DESC is a forward scan.
-- INCLUDE makes aggregates and "latest" index-only scans.
CREATE INDEX checks_target_checked_at_desc_idx
    ON checks (target_id, checked_at DESC)
    INCLUDE (status_code, response_time_ms, regex_matched, failure_reason);