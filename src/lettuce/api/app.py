import base64
import json
import logging
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Annotated, Any
from uuid import UUID

import asyncpg
from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi.security import HTTPAuthorizationCredentials
from starlette.requests import Request
from starlette.responses import StreamingResponse

from lettuce.api.auth import authenticate, purge_ephemeral_users, seed_users
from lettuce.api.deps import PoolDep, TokenDep, bearer_scheme
from lettuce.api.feed import FeedBroker, PgListener, stream_feed
from lettuce.api.schemas import (
    AccountResponse,
    CheckItem,
    CheckListResponse,
    ChecksQuery,
    FeedQuery,
    LatestCheck,
    MeResponse,
    ResponseTimeStats,
    StatsQuery,
    TargetListResponse,
    TargetStats,
    TargetSummary,
    TokenResponse,
)
from lettuce.api.tokens import (
    TokenCache,
    hash_token,
    purge_expired_tokens,
    revoke_token,
)
from lettuce.common.config import get_settings

logger = logging.getLogger(__name__)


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
            checked_at = checked_at.replace(tzinfo=UTC)
        event_id = UUID(data["event_id"])
        return checked_at, event_id
    except Exception as exc:
        raise ValueError("invalid cursor") from exc


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    app.state.token_cache = TokenCache(settings.api_token_cache_max)
    app.state.feed_broker = FeedBroker()
    pool = asyncpg.create_pool(settings.require_database_url(), min_size=1, max_size=5)
    app.state.pool = pool
    async with pool:
        async with pool.acquire() as conn:
            await purge_ephemeral_users(conn)
            await seed_users(conn, settings)
            await purge_expired_tokens(conn, datetime.now(UTC))
        listener = PgListener(settings.require_database_url(), app.state.feed_broker)
        async with listener:
            app.state.listener = listener
            try:
                yield
            finally:
                try:
                    async with pool.acquire() as conn:
                        await purge_ephemeral_users(conn)
                except Exception:
                    logger.exception("failed to purge ephemeral users on shutdown")


app = FastAPI(title="Lettuce", version="0.1.0", lifespan=lifespan)


@app.get("/healthz")
async def healthz(pool: PoolDep) -> dict[str, str]:
    try:
        await pool.fetchval("SELECT 1")
    except Exception:
        raise HTTPException(status_code=503, detail="database unavailable") from None
    return {"status": "ok"}


@app.post(
    "/auth/login",
    response_model=TokenResponse,
    tags=["auth"],
)
async def login(payload: Annotated[dict, Depends(authenticate)]) -> TokenResponse:
    return TokenResponse(**payload)


@app.post("/auth/logout", status_code=204, tags=["auth"], dependencies=[TokenDep])
async def logout(
    request: Request,
    pool: PoolDep,
    credentials: Annotated[
        HTTPAuthorizationCredentials | None,
        Depends(bearer_scheme),
    ],
) -> None:
    """Revoke the current bearer token (DB row + this process's cache)."""
    if credentials is not None:
        token_hash = hash_token(credentials.credentials)
        async with pool.acquire() as conn:
            await revoke_token(conn, token_hash)
        request.app.state.token_cache.remove(token_hash)


@app.get(
    "/auth/account",
    response_model=AccountResponse,
    tags=["auth"],
)
async def get_account(pool: PoolDep, token: TokenDep) -> AccountResponse:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id, username, ephemeral, disabled, created_at "
            "FROM api_users WHERE username = $1",
            token.username,
        )
    if row is None:
        raise HTTPException(status_code=404, detail="account not found")
    return AccountResponse(**dict(row))


@app.get("/auth/me", response_model=MeResponse, tags=["auth"])
async def me(token: TokenDep) -> MeResponse:
    return MeResponse(username=token.username, expires_at=token.expires_at)


@app.get(
    "/targets",
    tags=["targets"],
    response_model=TargetListResponse,
    dependencies=[TokenDep],
)
async def list_targets(pool: PoolDep) -> TargetListResponse:
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT t.id,
                   t.name,
                   t.url,
                   t.interval_seconds,
                   t.regex,
                   t.expected_status,
                   c.checked_at,
                   c.response_time_ms,
                   c.status_code,
                   c.regex_matched,
                   c.failure_reason,
                   c.expected_status AS check_expected_status
            FROM targets t
                     LEFT JOIN LATERAL (
                SELECT checked_at,
                       response_time_ms,
                       status_code,
                       regex_matched,
                       failure_reason,
                       expected_status
                FROM checks
                WHERE target_id = t.id
                ORDER BY checked_at DESC
                LIMIT 1
                ) c ON true
            ORDER BY t.name
            """,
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
                expected_status=r["check_expected_status"],
            )
        items.append(
            TargetSummary(
                id=r["id"],
                name=r["name"],
                url=r["url"],
                interval_seconds=r["interval_seconds"],
                regex=r["regex"],
                expected_status=r["expected_status"],
                latest=latest,
            ),
        )
    return TargetListResponse(items=items)


@app.get(
    "/targets/{target_id}/checks",
    response_model=CheckListResponse,
    tags=["targets"],
    dependencies=[TokenDep],
)
async def list_checks(
    target_id: UUID,
    pool: PoolDep,
    query: Annotated[ChecksQuery, Query()],
) -> CheckListResponse:
    conditions = ["target_id = $1"]
    params: list[Any] = [target_id]

    if query.from_time is not None:
        params.append(query.from_time)
        conditions.append(f"checked_at >= ${len(params)}")
    if query.to_time is not None:
        params.append(query.to_time)
        conditions.append(f"checked_at < ${len(params)}")
    if query.cursor is not None:
        try:
            c_time, c_event = decode_cursor(query.cursor)
        except ValueError:
            raise HTTPException(status_code=400, detail="invalid cursor") from None
        params.append(c_time)
        params.append(c_event)
        conditions.append(
            f"(checked_at, event_id) < (${len(params) - 1}, ${len(params)})",
        )

    params.append(query.limit + 1)
    limit_param = len(params)
    sql = f"""
        SELECT event_id, checked_at, response_time_ms, status_code,
       regex_matched, failure_reason, expected_status
        FROM checks
        WHERE {" AND ".join(conditions)}
        ORDER BY checked_at DESC, event_id DESC
        LIMIT ${limit_param}
    """

    async with pool.acquire() as conn:
        exists = await conn.fetchval("SELECT 1 FROM targets WHERE id = $1", target_id)
        if not exists:
            raise HTTPException(status_code=404, detail="target not found")
        rows = await conn.fetch(sql, *params)

    has_more = len(rows) > query.limit
    rows = rows[: query.limit]
    items = [
        CheckItem(
            event_id=r["event_id"],
            checked_at=r["checked_at"],
            response_time_ms=r["response_time_ms"],
            status_code=r["status_code"],
            regex_matched=r["regex_matched"],
            failure_reason=r["failure_reason"],
            expected_status=r["expected_status"],
        )
        for r in rows
    ]
    next_cursor = None
    if has_more and rows:
        last = rows[-1]
        next_cursor = encode_cursor(last["checked_at"], last["event_id"])
    return CheckListResponse(items=items, next_cursor=next_cursor)


@app.get(
    "/targets/{target_id}/stats",
    tags=["targets"],
    response_model=TargetStats,
    dependencies=[TokenDep],
)
async def get_stats(
    target_id: UUID,
    pool: PoolDep,
    query: Annotated[StatsQuery, Query()],
) -> TargetStats:
    conditions = ["target_id = $1"]
    params: list[Any] = [target_id]
    if query.from_time is not None:
        params.append(query.from_time)
        conditions.append(f"checked_at >= ${len(params)}")
    if query.to_time is not None:
        params.append(query.to_time)
        conditions.append(f"checked_at < ${len(params)}")

    sql = f"""
        SELECT
            count(*) AS total_checks,
            count(*) FILTER (
                WHERE failure_reason IS NULL
                  AND status_code IS NOT NULL
                  AND (
                      (expected_status IS NOT NULL AND status_code = expected_status)
                      OR (expected_status IS NULL AND status_code BETWEEN 200 AND 499)
                  )
            ) AS available_checks,
            avg(response_time_ms)::float8 AS avg_ms,
            min(response_time_ms) AS min_ms,
            max(response_time_ms) AS max_ms,
            percentile_cont(0.5) WITHIN GROUP (ORDER BY response_time_ms) AS p50_ms,
            percentile_cont(0.95) WITHIN GROUP (ORDER BY response_time_ms) AS p95_ms
        FROM checks
        WHERE {" AND ".join(conditions)}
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
        from_time=query.from_time,
        to_time=query.to_time,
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


@app.get(
    "/targets/{target_id}/feed",
    tags=["targets"],
    response_class=StreamingResponse,
    responses={200: {"content": {"text/event-stream": {}}}},
    dependencies=[TokenDep],
)
async def target_feed(
    target_id: UUID,
    request: Request,
    pool: PoolDep,
    query: Annotated[FeedQuery, Query()],
) -> StreamingResponse:
    async with pool.acquire() as conn:
        exists = await conn.fetchval("SELECT 1 FROM targets WHERE id = $1", target_id)
    if not exists:
        raise HTTPException(status_code=404, detail="target not found")

    return StreamingResponse(
        stream_feed(
            pool,
            request.app.state.feed_broker,
            target_id,
            heartbeat_seconds=query.heartbeat_seconds,
            mode=query.mode,
            request=request,
        ),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
