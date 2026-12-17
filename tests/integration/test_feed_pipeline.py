import asyncio
import uuid
from datetime import UTC, datetime

import asyncpg
import pytest

from lettuce.api.feed import (
    NOTIFY_CHANNEL,
    FeedBroker,
    PgListener,
    stream_feed,
)
from lettuce.common.events import CheckNotification

pytestmark = pytest.mark.integration


class _FakeRequest:
    async def is_disconnected(self) -> bool:
        return False


async def _seed_target_and_check(
    pool: asyncpg.Pool, tid: uuid.UUID, status_code: int = 200
) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO targets (id, url, name, interval_seconds) VALUES ($1, $2, $3, 30)",
            tid,
            f"https://example.com/{tid.hex[:6]}",
            f"t-{tid.hex[:6]}",
        )
        await conn.execute(
            "INSERT INTO checks (event_id, target_id, checked_at, response_time_ms, status_code) "
            "VALUES ($1, $2, now(), 100, $3)",
            uuid.uuid4(),
            tid,
            status_code,
        )


async def test_pg_listener_delivers_notification(fresh_db_url: str, db_pool: asyncpg.Pool):
    broker = FeedBroker()
    async with PgListener(fresh_db_url, broker):
        tid = uuid.uuid4()
        q = broker.subscribe(tid)

        notif = CheckNotification(
            target_id=tid,
            checked_at=datetime.now(UTC),
            response_time_ms=42,
            status_code=200,
        )
        async with db_pool.acquire() as conn:
            await conn.execute("SELECT pg_notify($1, $2)", NOTIFY_CHANNEL, notif.model_dump_json())

        received = await asyncio.wait_for(q.get(), timeout=5)
        assert received.target_id == tid
        assert received.status_code == 200


async def test_stream_feed_initial_then_change(fresh_db_url: str, db_pool: asyncpg.Pool):
    tid = uuid.uuid4()
    await _seed_target_and_check(db_pool, tid, status_code=200)

    broker = FeedBroker()
    async with PgListener(fresh_db_url, broker) as listener:
        await listener.wait_ready(timeout=10)

        gen = stream_feed(
            db_pool,
            broker,
            tid,
            heartbeat_seconds=None,
            mode="changes",
            request=_FakeRequest(),  # type: ignore[arg-type]
        )

        # 1) initial event from the seeded check
        first = await asyncio.wait_for(gen.__anext__(), timeout=5)
        assert first.startswith("data: ")
        assert '"status_code":200' in first
        assert '"ok":true' in first

        # 2) trigger an ok change via pg_notify (500 → ok becomes false)
        notif = CheckNotification(
            target_id=tid,
            checked_at=datetime.now(UTC),
            response_time_ms=55,
            status_code=500,
        )
        async with db_pool.acquire() as conn:
            await conn.execute("SELECT pg_notify($1, $2)", NOTIFY_CHANNEL, notif.model_dump_json())

        second = await asyncio.wait_for(gen.__anext__(), timeout=5)
        assert '"status_code":500' in second
        assert '"ok":false' in second

        await gen.aclose()


async def test_stream_feed_suppresses_non_changes(db_pool: asyncpg.Pool):
    """mode=changes: a new check with the same ok must not emit."""
    tid = uuid.uuid4()
    await _seed_target_and_check(db_pool, tid, status_code=200)

    broker = FeedBroker()
    gen = stream_feed(
        db_pool,
        broker,
        tid,
        heartbeat_seconds=None,
        mode="changes",
        request=_FakeRequest(),  # type: ignore[arg-type]
    )

    first = await asyncio.wait_for(gen.__anext__(), timeout=5)
    assert '"status_code":200' in first

    # publish a notification with the same ok (status 201 → ok true)
    notif = CheckNotification(
        target_id=tid,
        checked_at=datetime.now(UTC),
        response_time_ms=10,
        status_code=201,
    )
    broker.publish(notif)

    # no yield expected — assert by attempting to read with a short timeout
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(gen.__anext__(), timeout=1)

    await gen.aclose()
