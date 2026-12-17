import uuid
from datetime import UTC, datetime

import asyncpg
import pytest

from lettuce.common.events import CheckEvent, FailureReason
from lettuce.writer.store import CheckStore

pytestmark = pytest.mark.integration


def make_event(target_id: uuid.UUID | None = None, **overrides) -> CheckEvent:
    tid = target_id or uuid.uuid4()
    defaults = dict(
        target_id=tid,
        target_url=f"https://example.com/{tid.hex[:6]}",
        target_name=f"t-{tid.hex[:6]}",
        checked_at=datetime.now(UTC),
        interval_seconds=30,
        status_code=200,
    )
    return CheckEvent(**{**defaults, **overrides})


async def test_store_creates_target_and_check(db_pool: asyncpg.Pool):
    store = CheckStore(db_pool)
    event = make_event()
    await store.store(event)
    async with db_pool.acquire() as conn:
        target = await conn.fetchrow("SELECT * FROM targets WHERE id = $1", event.target_id)
        check = await conn.fetchrow("SELECT * FROM checks WHERE event_id = $1", event.event_id)
    assert target is not None and target["url"] == event.target_url
    assert check is not None and check["status_code"] == 200


async def test_store_is_idempotent(db_pool: asyncpg.Pool):
    store = CheckStore(db_pool)
    event = make_event()
    await store.store(event)
    await store.store(event)  # same event_id
    async with db_pool.acquire() as conn:
        count = await conn.fetchval(
            "SELECT count(*) FROM checks WHERE event_id = $1", event.event_id
        )
    assert count == 1


async def test_store_updates_target_config(db_pool: asyncpg.Pool):
    tid = uuid.uuid4()
    e1 = make_event(target_id=tid, target_name="old", interval_seconds=30)
    e2 = make_event(target_id=tid, target_name="new", interval_seconds=60, status_code=201)
    await CheckStore(db_pool).store(e1)
    # fresh store → fresh cache → upsert runs again
    await CheckStore(db_pool).store(e2)
    async with db_pool.acquire() as conn:
        target = await conn.fetchrow("SELECT * FROM targets WHERE id = $1", tid)
    assert target["name"] == "new"
    assert target["interval_seconds"] == 60


async def test_store_expected_status_snapshot(db_pool: asyncpg.Pool):
    store = CheckStore(db_pool)
    event = make_event(status_code=503, expected_status=503)
    await store.store(event)
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT expected_status FROM checks WHERE event_id = $1", event.event_id
        )
    assert row["expected_status"] == 503


async def test_store_dns_failure(db_pool: asyncpg.Pool):
    store = CheckStore(db_pool)
    event = make_event(status_code=None, failure_reason=FailureReason.DNS)
    await store.store(event)
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM checks WHERE event_id = $1", event.event_id)
    assert row["status_code"] is None
    assert row["failure_reason"] == "dns"


async def test_store_multiple_targets(db_pool: asyncpg.Pool):
    store = CheckStore(db_pool)
    events = [make_event() for _ in range(3)]
    for e in events:
        await store.store(e)
    async with db_pool.acquire() as conn:
        tcount = await conn.fetchval("SELECT count(*) FROM targets")
        ccount = await conn.fetchval("SELECT count(*) FROM checks")
    assert tcount == 3
    assert ccount == 3
