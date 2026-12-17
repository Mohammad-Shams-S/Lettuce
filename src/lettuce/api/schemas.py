from datetime import UTC, datetime
from typing import Generic, Literal, TypeVar
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    computed_field,
    field_validator,
    model_validator,
)

from lettuce.api.tokens import TokenInfo
from lettuce.common.events import CheckResult
from lettuce.common.targets import TargetBase

T = TypeVar("T")


def _ensure_utc(v: datetime | None) -> datetime | None:
    if v is None:
        return None
    if v.tzinfo is None:
        return v.replace(tzinfo=UTC)
    return v.astimezone(UTC)


# ---------- query models ----------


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


class FeedQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")
    heartbeat_seconds: int | None = Field(None, ge=5, le=60)
    mode: Literal["changes", "all"] = "changes"


# ---------- check representations (inherit CheckResult) ----------


class LatestCheck(CheckResult):
    @computed_field
    @property
    def ok(self) -> bool:
        return self.is_ok()


class CheckItem(CheckResult):
    event_id: UUID

    @computed_field
    @property
    def ok(self) -> bool:
        return self.is_ok()


# ---------- targets / list envelopes ----------


class TargetSummary(TargetBase):
    latest: LatestCheck | None = None


class ListResponse(BaseModel, Generic[T]):
    items: list[T]


class TargetListResponse(ListResponse[TargetSummary]):
    pass


class CheckListResponse(ListResponse[CheckItem]):
    next_cursor: str | None = None


# ---------- stats ----------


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


# ---------- auth ----------


class TokenResponse(TokenInfo):
    token: str
    token_type: str = "bearer"


class MeResponse(TokenInfo):
    pass


class AccountResponse(BaseModel):
    id: UUID
    username: str
    ephemeral: bool
    disabled: bool
    created_at: datetime


class TargetFeedEvent(LatestCheck):
    target_id: UUID
