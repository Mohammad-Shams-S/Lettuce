from datetime import UTC, datetime
from enum import StrEnum
from typing import Self
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)
from uuid6 import uuid7


class FailureReason(StrEnum):
    """Transport-level failure classifications.

    Not used for HTTP error statuses: a 500 is a completed check with
    ``status_code=500`` and ``failure_reason=None``.
    """

    DNS = "dns"
    TIMEOUT = "timeout"
    CONNECTION_REFUSED = "connection_refused"
    TLS = "tls"
    TOO_MANY_REDIRECTS = "too_many_redirects"
    OTHER = "other"


class CheckResult(BaseModel):
    """Outcome of a single check — shared by wire, history and latest shapes.

    Exactly one of ``status_code`` (HTTP response received) or
    ``failure_reason`` (transport failure) is set.
    """

    checked_at: datetime
    response_time_ms: int | None = None
    status_code: int | None = None
    regex_matched: bool | None = None
    failure_reason: FailureReason | None = None
    expected_status: int | None = Field(None, ge=100, le=599)

    @field_validator("checked_at")
    @classmethod
    def _normalize_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=UTC)
        return v.astimezone(UTC)

    @model_validator(mode="after")
    def _outcome_consistent(self) -> Self:
        has_status = self.status_code is not None
        has_failure = self.failure_reason is not None
        if has_status == has_failure:
            raise ValueError("exactly one of status_code or failure_reason must be set")
        return self

    def is_ok(self) -> bool:
        if self.failure_reason is not None or self.status_code is None:
            return False
        if self.expected_status is not None:
            return self.status_code == self.expected_status
        return 200 <= self.status_code < 500


class CheckEvent(CheckResult):
    """One check result — the unit written to Kafka and stored in Postgres."""

    model_config = ConfigDict(extra="forbid")

    event_id: UUID = Field(default_factory=uuid7)
    target_id: UUID
    target_url: str
    target_name: str

    # Target config snapshot, so the writer can maintain the targets table.
    interval_seconds: int
    regex: str | None = None

    def to_bytes(self) -> bytes:
        return self.model_dump_json().encode("utf-8")

    @classmethod
    def from_bytes(cls, data: bytes) -> Self:
        return cls.model_validate_json(data)


class CheckNotification(CheckResult):
    """Compact payload sent via pg_notify when a check is stored."""

    target_id: UUID
