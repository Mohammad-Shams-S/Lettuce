from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from lettuce.api.schemas import ChecksQuery, StatsQuery


def test_alias_from_to_accepted():
    q = ChecksQuery.model_validate(
        {"from": "2026-12-15T00:00:00Z", "to": "2026-12-16T00:00:00Z"}
    )
    assert q.from_time == datetime(2026, 12, 15, tzinfo=timezone.utc)
    assert q.to_time == datetime(2026, 12, 16, tzinfo=timezone.utc)


def test_naive_datetimes_become_utc():
    q = StatsQuery.model_validate({"from": "2026-12-15T00:00:00"})
    assert q.from_time.tzinfo is timezone.utc


def test_reversed_range_is_rejected():
    with pytest.raises(ValidationError):
        ChecksQuery.model_validate(
            {"from": "2026-12-16T00:00:00Z", "to": "2026-12-15T00:00:00Z"}
        )


def test_limit_bounds():
    with pytest.raises(ValidationError):
        ChecksQuery.model_validate({"limit": 0})
    with pytest.raises(ValidationError):
        ChecksQuery.model_validate({"limit": 501})