ALTER TABLE targets
    ADD COLUMN expected_status SMALLINT
        CHECK (expected_status BETWEEN 100 AND 599);

-- Snapshot at check time: lets is_ok() be evaluated against the expectation
-- that actually applied when the check ran.
ALTER TABLE checks
    ADD COLUMN expected_status SMALLINT
        CHECK (expected_status BETWEEN 100 AND 599);