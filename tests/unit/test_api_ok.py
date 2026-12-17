from datetime import UTC, datetime
from uuid import UUID

import pytest
from pydantic import ValidationError

from lettuce.api.schemas import CheckItem, LatestCheck
from lettuce.common.events import FailureReason

CHECKED_AT = datetime(2026, 12, 15, tzinfo=UTC)
EVENT_ID = UUID("0193f0a0-0000-7000-8000-000000000001")


def make_item(**overrides) -> CheckItem:
    defaults = dict(
        event_id=EVENT_ID,
        checked_at=CHECKED_AT,
        response_time_ms=10,
        status_code=200,
        regex_matched=None,
        failure_reason=None,
    )
    # pyrefly: ignore[bad-argument-type]
    return CheckItem(**{**defaults, **overrides})


def test_check_item_ok_true():
    assert make_item().model_dump()["ok"] is True


def test_check_item_ok_false_5xx():
    assert make_item(status_code=500).model_dump()["ok"] is False


def test_check_item_ok_false_transport():
    item = make_item(status_code=None, failure_reason=FailureReason.DNS)
    assert item.model_dump()["ok"] is False


def test_check_item_outcome_invariant():
    with pytest.raises(ValidationError):
        make_item(status_code=None, failure_reason=None)
    with pytest.raises(ValidationError):
        make_item(status_code=200, failure_reason=FailureReason.TIMEOUT)


def test_latest_check_ok_serialized():
    ok_latest = LatestCheck(checked_at=CHECKED_AT, status_code=404, response_time_ms=5)
    assert ok_latest.model_dump()["ok"] is True

    fail_latest = LatestCheck(checked_at=CHECKED_AT, failure_reason=FailureReason.DNS)
    assert fail_latest.model_dump()["ok"] is False


def test_json_includes_ok():
    assert '"ok":false' in make_item(status_code=503).model_dump_json()


def test_ok_with_expected_status_match():
    assert make_item(status_code=503, expected_status=503).model_dump()["ok"] is True


def test_ok_with_expected_status_mismatch():
    assert make_item(status_code=200, expected_status=201).model_dump()["ok"] is False
