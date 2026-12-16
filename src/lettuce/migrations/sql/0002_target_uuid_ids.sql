-- Destructive schema change: assumes checks/targets hold no data worth keeping.
-- Replaces BIGINT surrogate target ids with UUIDs (supplied by the checker;
-- deterministic uuid5 from the URL unless pinned in targets.yaml).
--
-- A data-preserving version would instead add a target_uuid column, backfill
-- it with uuid5(NAMESPACE_URL, url), then swap keys — deliberately not done
-- here because the tables are treated as empty.

DROP TABLE IF EXISTS checks;
DROP TABLE IF EXISTS targets;

CREATE TABLE targets (
    id               UUID PRIMARY KEY,
    name             TEXT NOT NULL UNIQUE,
    url              TEXT NOT NULL UNIQUE,
    interval_seconds INTEGER NOT NULL CHECK (interval_seconds BETWEEN 5 AND 300),
    regex            TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE checks (
    event_id         UUID PRIMARY KEY,
    target_id        UUID NOT NULL REFERENCES targets (id) ON DELETE CASCADE,
    checked_at       TIMESTAMPTZ NOT NULL,
    received_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    response_time_ms INTEGER  CHECK (response_time_ms >= 0),
    status_code      SMALLINT CHECK (status_code BETWEEN 100 AND 599),
    regex_matched    BOOLEAN,
    failure_reason   TEXT     CHECK (
        failure_reason IN (
            'dns', 'timeout', 'connection_refused',
            'tls', 'too_many_redirects', 'other'
        )
    ),

    CONSTRAINT checks_outcome_consistent CHECK (
        (status_code IS NOT NULL AND failure_reason IS NULL)
        OR (status_code IS NULL AND failure_reason IS NOT NULL)
    )
);

CREATE INDEX checks_target_checked_at_desc_idx
    ON checks (target_id, checked_at DESC)
    INCLUDE (status_code, response_time_ms, regex_matched, failure_reason);