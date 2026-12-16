from datetime import datetime, timezone
from enum import Enum
from typing import Self
from uuid import UUID

from pydantic import BaseModel, Field, field_validator, ConfigDict
from uuid6 import uuid7


class FailureReason(str, Enum):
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


class CheckEvent(BaseModel):
    """One check result — the unit written to Kafka and stored in Postgres."""

    model_config = ConfigDict(extra="forbid")

    event_id: UUID = Field(default_factory=uuid7)
    target_id: UUID
    target_url: str
    target_name: str
    checked_at: datetime

    # Target config snapshot, so the writer can maintain the targets table.
    interval_seconds: int
    regex: str | None = None

    # Set when an HTTP response was received.
    response_time_ms: int | None = None
    status_code: int | None = None

    # Set only when the target has a regex configured.
    regex_matched: bool | None = None

    # Set only when the check could not complete.
    failure_reason: FailureReason | None = None

    @field_validator("checked_at")
    @classmethod
    def _normalize_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)

    def to_bytes(self) -> bytes:
        return self.model_dump_json().encode("utf-8")

    @classmethod
    def from_bytes(cls, data: bytes) -> Self:
        return cls.model_validate_json(data)