import json
from datetime import datetime, timedelta, timezone
from uuid import UUID

import pytest
from pydantic import ValidationError

from lettuce.common.events import CheckEvent, FailureReason


def test_event_id_defaults_to_uuid7(make_event):
    event = make_event()
    assert isinstance(event.event_id, UUID)
    assert event.event_id.version == 7


def test_event_ids_are_unique(make_event):
    assert make_event().event_id != make_event().event_id


def test_naive_checked_at_is_treated_as_utc(make_event):
    event = make_event(checked_at=datetime(2026, 12, 15, 12, 0))
    assert event.checked_at.tzinfo is timezone.utc


def test_aware_checked_at_is_normalized_to_utc(make_event):
    tz = timezone(timedelta(hours=2))
    event = make_event(checked_at=datetime(2026, 12, 15, 14, 0, tzinfo=tz))
    assert event.checked_at == datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc)


def test_json_round_trip(make_event):
    event = make_event(
        response_time_ms=123, status_code=200, regex="foo.*", regex_matched=True,
    )
    assert CheckEvent.from_bytes(event.to_bytes()) == event


def test_failure_reason_round_trip(make_event):
    event = make_event(failure_reason=FailureReason.DNS)
    raw = event.to_bytes()
    assert b'"failure_reason":"dns"' in raw
    assert CheckEvent.from_bytes(raw).failure_reason is FailureReason.DNS


def test_unknown_fields_are_rejected(make_event):
    payload = json.loads(make_event().model_dump_json())
    payload["unexpected"] = "boom"
    with pytest.raises(ValidationError):
        CheckEvent.from_bytes(json.dumps(payload).encode())


def test_missing_required_field_is_rejected(make_event):
    payload = json.loads(make_event().model_dump_json())
    del payload["target_name"]
    with pytest.raises(ValidationError):
        CheckEvent.from_bytes(json.dumps(payload).encode())


def test_invalid_failure_reason_is_rejected(make_event):
    payload = json.loads(make_event().model_dump_json())
    payload["failure_reason"] = "bogus"
    with pytest.raises(ValidationError):
        CheckEvent.from_bytes(json.dumps(payload).encode())


def test_invalid_json_is_rejected():
    with pytest.raises(ValidationError):
        CheckEvent.from_bytes(b"not json")