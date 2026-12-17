import asyncio
import contextlib
import logging
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Literal
from uuid import UUID

import asyncpg
from fastapi import Request

from lettuce.api.schemas import TargetFeedEvent
from lettuce.common.db import connect
from lettuce.common.events import CheckNotification

logger = logging.getLogger(__name__)

NOTIFY_CHANNEL = "checks_changed"

LATEST_CHECK_SQL = """
                   SELECT checked_at,
                          response_time_ms,
                          status_code,
                          regex_matched,
                          failure_reason,
                          expected_status
                   FROM checks
                   WHERE target_id = $1
                   ORDER BY checked_at DESC
                   LIMIT 1 \
                   """


class FeedBroker:
    """In-process pub/sub: target_id -> set of bounded asyncio.Queue."""

    def __init__(self, queue_maxsize: int = 100) -> None:
        self._subscribers: dict[UUID, set[asyncio.Queue[CheckNotification]]] = {}
        self._maxsize = queue_maxsize

    @asynccontextmanager
    async def subscription(
        self,
        target_id: UUID,
    ) -> AsyncGenerator[asyncio.Queue[CheckNotification]]:
        q = self.subscribe(target_id)
        try:
            yield q
        finally:
            self.unsubscribe(target_id, q)

    def subscribe(self, target_id: UUID) -> asyncio.Queue[CheckNotification]:
        q: asyncio.Queue[CheckNotification] = asyncio.Queue(maxsize=self._maxsize)
        self._subscribers.setdefault(target_id, set()).add(q)
        return q

    def unsubscribe(self, target_id: UUID, q: asyncio.Queue[CheckNotification]) -> None:
        subs = self._subscribers.get(target_id)
        if subs is not None:
            subs.discard(q)
            if not subs:
                self._subscribers.pop(target_id, None)

    def publish(self, notification: CheckNotification) -> None:
        for q in list(self._subscribers.get(notification.target_id, ())):
            try:
                q.put_nowait(notification)
            except asyncio.QueueFull:
                with contextlib.suppress(asyncio.QueueEmpty):
                    q.get_nowait()
                with contextlib.suppress(asyncio.QueueFull):
                    q.put_nowait(notification)


class PgListener:
    def __init__(self, database_url: str, broker: FeedBroker) -> None:
        self._url = database_url
        self._broker = broker
        self._conn: asyncpg.Connection | None = None
        self._task: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()
        self._ready = asyncio.Event()
        self._last_error: BaseException | None = None

    def _on_notify(
        self,
        conn: asyncpg.Connection,
        pid: int,
        channel: str,
        payload: str,
    ) -> None:
        try:
            notification = CheckNotification.model_validate_json(payload)
        except Exception:
            logger.exception("invalid notification payload on %s", channel)
            return
        self._broker.publish(notification)

    async def _run(self) -> None:
        while not self._stop.is_set():
            try:
                async with connect(self._url) as conn:
                    self._conn = conn
                    await conn.add_listener(NOTIFY_CHANNEL, self._on_notify)
                    self._last_error = None
                    self._ready.set()
                    logger.info("listening on channel %s", NOTIFY_CHANNEL)
                    while not self._stop.is_set() and not conn.is_closed():
                        await asyncio.sleep(5.0)
                        try:
                            await conn.fetchval("SELECT 1")
                        except Exception:
                            logger.exception("listener ping failed; reconnecting")
                            break
            except Exception as exc:
                self._last_error = exc
                logger.exception("listener connection failed; retrying in 2s")
                await asyncio.sleep(2.0)
            finally:
                self._ready.clear()
                self._conn = None

    async def start(self) -> None:
        self._stop.clear()
        self._task = asyncio.create_task(self._run(), name="pg-listener")

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        if self._conn is not None and not self._conn.is_closed():
            with contextlib.suppress(Exception):
                await self._conn.close()
            self._conn = None

    async def wait_ready(self, timeout: float | None = 10.0) -> None:
        try:
            await asyncio.wait_for(self._ready.wait(), timeout=timeout)
        except TimeoutError:
            if self._last_error is not None:
                raise RuntimeError("PgListener did not become ready") from self._last_error
            raise

    async def __aenter__(self) -> "PgListener":
        await self.start()
        try:
            await self.wait_ready()
        except BaseException:
            await self.stop()
            raise
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.stop()


async def stream_feed(
    pool: asyncpg.Pool,
    broker: FeedBroker,
    target_id: UUID,
    *,
    heartbeat_seconds: int | None,
    mode: Literal["changes", "all"],
    request: Request,
) -> AsyncIterator[str]:
    async with broker.subscription(target_id) as queue:
        last_ok: bool | None = None
        last_event: TargetFeedEvent | None = None

        async with pool.acquire() as conn:
            row = await conn.fetchrow(LATEST_CHECK_SQL, target_id)

        if row is not None:
            initial = TargetFeedEvent(target_id=target_id, **dict(row))
            last_ok = initial.ok
            last_event = initial
            yield f"data: {initial.model_dump_json()}\n\n"

        while True:
            if await request.is_disconnected():
                return
            try:
                if heartbeat_seconds is not None:
                    notification = await asyncio.wait_for(
                        queue.get(),
                        timeout=heartbeat_seconds,
                    )
                else:
                    notification = await queue.get()
            except TimeoutError:
                if last_event is not None:
                    yield f"data: {last_event.model_dump_json()}\n\n"
                continue

            event = TargetFeedEvent(
                target_id=notification.target_id,
                checked_at=notification.checked_at,
                response_time_ms=notification.response_time_ms,
                status_code=notification.status_code,
                regex_matched=notification.regex_matched,
                failure_reason=notification.failure_reason,
                expected_status=notification.expected_status,
            )

            emit = should_emit(
                mode=mode,
                event_ok=event.ok,
                last_ok=last_ok,
                event_checked_at=event.checked_at,
                last_checked_at=last_event.checked_at if last_event is not None else None,
            )

            last_ok = event.ok
            last_event = event

            if emit:
                yield f"data: {event.model_dump_json()}\n\n"


def should_emit(
    *,
    mode: Literal["changes", "all"],
    event_ok: bool,
    last_ok: bool | None,
    event_checked_at: datetime,
    last_checked_at: datetime | None,
) -> bool:
    if mode == "all":
        return last_checked_at is None or event_checked_at != last_checked_at
    return event_ok != last_ok
