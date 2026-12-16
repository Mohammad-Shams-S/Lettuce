from datetime import datetime, timezone
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from lettuce.common.events import FailureReason


def _ensure_utc(v: datetime | None) -> datetime | None:
    if v is None:
        return None
    if v.tzinfo is None:
        return v.replace(tzinfo=timezone.utc)
    return v.astimezone(timezone.utc)


# ---------- request/query models ----------

class TimeRangeQuery(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    from_time: datetime | None = Field(None, alias="from")
    to_time: datetime | None = Field(None, alias="to")

    @field_validator("from_time", "to_time", mode="after")
    @classmethod
    def _to_utc(cls, v: datetime | None) -> datetime | None:
        return _ensure_utc(v)

    @model_validator(mode="after")
    def _range_order(self) -> "TimeRangeQuery":
        if self.from_time and self.to_time and self.from_time >= self.to_time:
            raise ValueError("'from' must be before 'to'")
        return self


class ChecksQuery(TimeRangeQuery):
    limit: int = Field(100, ge=1, le=500)
    cursor: str | None = None


class StatsQuery(TimeRangeQuery):
    pass


# ---------- response models ----------

class LatestCheck(BaseModel):
    checked_at: datetime
    response_time_ms: int | None
    status_code: int | None
    regex_matched: bool | None
    failure_reason: FailureReason | None


class TargetSummary(BaseModel):
    id: UUID
    name: str
    url: str
    interval_seconds: int
    regex: str | None
    latest: LatestCheck | None


class TargetListResponse(BaseModel):
    items: list[TargetSummary]


class CheckItem(BaseModel):
    event_id: UUID
    checked_at: datetime
    response_time_ms: int | None
    status_code: int | None
    regex_matched: bool | None
    failure_reason: FailureReason | None


class CheckListResponse(BaseModel):
    items: list[CheckItem]
    next_cursor: str | None


class ResponseTimeStats(BaseModel):
    avg_ms: float | None
    min_ms: int | None
    max_ms: int | None
    p50_ms: float | None
    p95_ms: float | None


class TargetStats(BaseModel):
    target_id: UUID
    from_time: datetime | None
    to_time: datetime | None
    total_checks: int
    available_checks: int
    availability_percent: float | None
    response_time_ms: ResponseTimeStats

class TokenResponse(BaseModel):
    token: str
    token_type: str = "bearer"
    expires_at: datetime
    username: str


class MeResponse(BaseModel):
    username: str
    expires_at: datetime