import base64
import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Annotated, Any
from uuid import UUID

import asyncpg
from fastapi import Depends, FastAPI, HTTPException, Query, Request

from lettuce.api.schemas import (
    CheckItem,
    CheckListResponse,
    LatestCheck,
    ResponseTimeStats,
    TargetListResponse,
    TargetStats,
    TargetSummary,
)
from lettuce.common.config import get_settings


def _to_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def encode_cursor(checked_at: datetime, event_id: UUID) -> str:
    payload = json.dumps(
        {"checked_at": checked_at.isoformat(), "event_id": str(event_id)},
        separators=(",", ":"),
    ).encode("utf-8")
    return base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")


def decode_cursor(cursor: str) -> tuple[datetime, UUID]:
    padding = "=" * (-len(cursor) % 4)
    try:
        raw = base64.urlsafe_b64decode(cursor + padding)
        data = json.loads(raw)
        checked_at = datetime.fromisoformat(data["checked_at"])
        if checked_at.tzinfo is None:
            checked_at = checked_at.replace(tzinfo=timezone.utc)
        event_id = UUID(data["event_id"])
        return checked_at, event_id
    except Exception as exc:
        raise ValueError("invalid cursor") from exc


async def get_pool(request: Request) -> asyncpg.Pool:
    return request.app.state.pool


PoolDep = Annotated[asyncpg.Pool, Depends(get_pool)]


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    pool = await asyncpg.create_pool(
        settings.require_database_url(), min_size=1, max_size=5
    )
    app.state.pool = pool
    try:
        yield
    finally:
        await pool.close()


app = FastAPI(title="Lettuce", version="0.1.0", lifespan=lifespan)


@app.get("/healthz")
async def healthz(pool: PoolDep) -> dict[str, str]:
    try:
        await pool.fetchval("SELECT 1")
    except Exception:
        raise HTTPException(status_code=503, detail="database unavailable") from None
    return {"status": "ok"}


@app.get("/targets", response_model=TargetListResponse)
async def list_targets(pool: PoolDep) -> TargetListResponse:
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT t.id, t.name, t.url, t.interval_seconds, t.regex,
                   c.checked_at, c.response_time_ms, c.status_code,
                   c.regex_matched, c.failure_reason
            FROM targets t
            LEFT JOIN LATERAL (
                SELECT checked_at, response_time_ms, status_code,
                       regex_matched, failure_reason
                FROM checks
                WHERE target_id = t.id
                ORDER BY checked_at DESC
                LIMIT 1
            ) c ON true
            ORDER BY t.id
            """
        )

    items: list[TargetSummary] = []
    for r in rows:
        latest = None
        if r["checked_at"] is not None:
            latest = LatestCheck(
                checked_at=r["checked_at"],
                response_time_ms=r["response_time_ms"],
                status_code=r["status_code"],
                regex_matched=r["regex_matched"],
                failure_reason=r["failure_reason"],
            )
        items.append(
            TargetSummary(
                id=r["id"],
                name=r["name"],
                url=r["url"],
                interval_seconds=r["interval_seconds"],
                regex=r["regex"],
                latest=latest,
            )
        )
    return TargetListResponse(items=items)


@app.get("/targets/{target_id}/checks", response_model=CheckListResponse)
async def list_checks(
    target_id: int,
    pool: PoolDep,
    from_time: datetime | None = Query(None, alias="from"),
    to_time: datetime | None = Query(None, alias="to"),
    limit: int = Query(100, ge=1, le=500),
    cursor: str | None = Query(None),
) -> CheckListResponse:
    from_time = _to_utc(from_time)
    to_time = _to_utc(to_time)
    if from_time and to_time and from_time >= to_time:
        raise HTTPException(status_code=422, detail="'from' must be before 'to'")

    conditions = ["target_id = $1"]
    params: list[Any] = [target_id]

    if from_time is not None:
        params.append(from_time)
        conditions.append(f"checked_at >= ${len(params)}")
    if to_time is not None:
        params.append(to_time)
        conditions.append(f"checked_at < ${len(params)}")
    if cursor is not None:
        try:
            c_time, c_event = decode_cursor(cursor)
        except ValueError:
            raise HTTPException(status_code=400, detail="invalid cursor") from None
        params.append(c_time)
        params.append(c_event)
        conditions.append(
            f"(checked_at, event_id) < (${len(params) - 1}, ${len(params)})"
        )

    params.append(limit + 1)
    limit_param = len(params)
    sql = f"""
        SELECT event_id, checked_at, response_time_ms, status_code,
               regex_matched, failure_reason
        FROM checks
        WHERE {' AND '.join(conditions)}
        ORDER BY checked_at DESC, event_id DESC
        LIMIT ${limit_param}
    """

    async with pool.acquire() as conn:
        exists = await conn.fetchval("SELECT 1 FROM targets WHERE id = $1", target_id)
        if not exists:
            raise HTTPException(status_code=404, detail="target not found")
        rows = await conn.fetch(sql, *params)

    has_more = len(rows) > limit
    rows = rows[:limit]
    items = [
        CheckItem(
            event_id=r["event_id"],
            checked_at=r["checked_at"],
            response_time_ms=r["response_time_ms"],
            status_code=r["status_code"],
            regex_matched=r["regex_matched"],
            failure_reason=r["failure_reason"],
        )
        for r in rows
    ]
    next_cursor = None
    if has_more and rows:
        last = rows[-1]
        next_cursor = encode_cursor(last["checked_at"], last["event_id"])
    return CheckListResponse(items=items, next_cursor=next_cursor)


@app.get("/targets/{target_id}/stats", response_model=TargetStats)
async def get_stats(
    target_id: int,
    pool: PoolDep,
    from_time: datetime | None = Query(None, alias="from"),
    to_time: datetime | None = Query(None, alias="to"),
) -> TargetStats:
    from_time = _to_utc(from_time)
    to_time = _to_utc(to_time)
    if from_time and to_time and from_time >= to_time:
        raise HTTPException(status_code=422, detail="'from' must be before 'to'")

    conditions = ["target_id = $1"]
    params: list[Any] = [target_id]
    if from_time is not None:
        params.append(from_time)
        conditions.append(f"checked_at >= ${len(params)}")
    if to_time is not None:
        params.append(to_time)
        conditions.append(f"checked_at < ${len(params)}")

    sql = f"""
        SELECT
            count(*) AS total_checks,
            count(*) FILTER (
                WHERE failure_reason IS NULL
                  AND status_code IS NOT NULL
                  AND status_code < 500
            ) AS available_checks,
            avg(response_time_ms)::float8 AS avg_ms,
            min(response_time_ms) AS min_ms,
            max(response_time_ms) AS max_ms,
            percentile_cont(0.5) WITHIN GROUP (ORDER BY response_time_ms) AS p50_ms,
            percentile_cont(0.95) WITHIN GROUP (ORDER BY response_time_ms) AS p95_ms
        FROM checks
        WHERE {' AND '.join(conditions)}
    """

    async with pool.acquire() as conn:
        exists = await conn.fetchval("SELECT 1 FROM targets WHERE id = $1", target_id)
        if not exists:
            raise HTTPException(status_code=404, detail="target not found")
        row = await conn.fetchrow(sql, *params)

    total = int(row["total_checks"])
    available = int(row["available_checks"])
    availability_percent = None if total == 0 else round(available * 100.0 / total, 2)

    def _round(v: float | None) -> float | None:
        return None if v is None else round(float(v), 2)

    return TargetStats(
        target_id=target_id,
        from_time=from_time,
        to_time=to_time,
        total_checks=total,
        available_checks=available,
        availability_percent=availability_percent,
        response_time_ms=ResponseTimeStats(
            avg_ms=_round(row["avg_ms"]),
            min_ms=row["min_ms"],
            max_ms=row["max_ms"],
            p50_ms=_round(row["p50_ms"]),
            p95_ms=_round(row["p95_ms"]),
        ),
    )