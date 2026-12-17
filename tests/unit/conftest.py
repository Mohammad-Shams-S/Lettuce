from datetime import UTC, datetime
from uuid import UUID

import pytest

from lettuce.common.events import CheckEvent
from lettuce.common.targets import TargetConfig


@pytest.fixture
def make_event():
    def _make(**overrides) -> CheckEvent:
        defaults = dict(
            target_id=UUID("11111111-1111-7111-8111-111111111111"),  # your existing value
            target_url="https://example.com",
            target_name="example",
            checked_at=datetime(2026, 12, 15, 12, 0, tzinfo=UTC),
            interval_seconds=30,
            status_code=200,  # ← add
        )
        # pyrefly: ignore[bad-argument-type]
        return CheckEvent(**{**defaults, **overrides})

    return _make


@pytest.fixture
def make_target():
    def _make(**overrides) -> TargetConfig:
        defaults = dict(url="https://example.com", interval_seconds=30)
        # pyrefly: ignore[bad-argument-type]
        return TargetConfig(**{**defaults, **overrides})

    return _make
