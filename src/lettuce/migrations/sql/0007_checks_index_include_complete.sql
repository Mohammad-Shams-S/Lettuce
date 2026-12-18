-- The 0006 added checks.expected_status, and the history query also reads
-- event_id (for cursor/ORDER BY). Neither was in the 0001 index's INCLUDE
-- list, so the API's stats and history queries were falling back to heap
-- fetches. Rebuild the index with the columns the queries actually need so
-- they can be satisfied by an index-only scan.

DROP INDEX checks_target_checked_at_desc_idx;

CREATE INDEX checks_target_checked_at_desc_idx
    ON checks (target_id, checked_at DESC)
    INCLUDE (
        status_code,
        response_time_ms,
        regex_matched,
        failure_reason,
        expected_status,
        event_id
    );