from datetime import datetime, timezone
from uuid import UUID

import pytest

from lettuce.common.events import CheckEvent
from lettuce.common.targets import TargetConfig


@pytest.fixture
def make_event():
    def _make(**overrides) -> CheckEvent:
        defaults = dict(
            target_url="https://example.com",
            target_id=UUID("4f8e6b1e-2c1a-4b8f-9a3d-7e6f5c4b3a21"),
            target_name="example",
            checked_at=datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc),
            interval_seconds=30,
        )
        return CheckEvent(**{**defaults, **overrides})
    return _make


@pytest.fixture
def make_target():
    def _make(**overrides) -> TargetConfig:
        defaults = dict(url="https://example.com", interval_seconds=30)
        return TargetConfig(**{**defaults, **overrides})
    return _make