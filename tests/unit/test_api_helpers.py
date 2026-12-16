from datetime import datetime, timedelta, timezone
from uuid import UUID

import pytest

from lettuce.api.app import _to_utc, decode_cursor, encode_cursor


def test_cursor_round_trip():
    checked_at = datetime(2026, 12, 15, 12, 0, 0, 123456, tzinfo=timezone.utc)
    event_id = UUID("01a27a6d-7cdc-7a0c-b10c-7357f1a0c7a5")
    cursor = encode_cursor(checked_at, event_id)
    assert "=" not in cursor
    got_time, got_id = decode_cursor(cursor)
    assert got_time == checked_at
    assert got_id == event_id


def test_decode_cursor_rejects_garbage():
    with pytest.raises(ValueError):
        decode_cursor("not-a-cursor")


def test_to_utc_naive_becomes_utc():
    got = _to_utc(datetime(2026, 12, 15, 12, 0))
    assert got.tzinfo is timezone.utc
    assert got.hour == 12


def test_to_utc_converts_offset():
    tz = timezone(timedelta(hours=2))
    got = _to_utc(datetime(2026, 12, 15, 14, 0, tzinfo=tz))
    assert got == datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc)


def test_to_utc_passes_none():
    assert _to_utc(None) is None