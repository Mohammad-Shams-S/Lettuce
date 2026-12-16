from datetime import datetime
from uuid import UUID

from pydantic import BaseModel

from lettuce.common.events import FailureReason


class LatestCheck(BaseModel):
    checked_at: datetime
    response_time_ms: int | None
    status_code: int | None
    regex_matched: bool | None
    failure_reason: FailureReason | None


class TargetSummary(BaseModel):
    id: int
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
    target_id: int
    from_time: datetime | None
    to_time: datetime | None
    total_checks: int
    available_checks: int
    availability_percent: float | None
    response_time_ms: ResponseTimeStats