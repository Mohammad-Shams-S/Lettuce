import uuid

import asyncpg
import pytest

from lettuce.common.events import FailureReason
from lettuce.writer.store import CheckStore

pytestmark = pytest.mark.integration


async def test_store_creates_target_and_check(db_pool: asyncpg.Pool, make_event):
    store = CheckStore(db_pool)
    event = make_event()
    await store.store(event)
    async with db_pool.acquire() as conn:
        target = await conn.fetchrow("SELECT * FROM targets WHERE id = $1", event.target_id)
        check = await conn.fetchrow("SELECT * FROM checks WHERE event_id = $1", event.event_id)
    assert target is not None and target["url"] == event.target_url
    assert check is not None and check["status_code"] == 200


async def test_store_is_idempotent(db_pool: asyncpg.Pool, make_event):
    store = CheckStore(db_pool)
    event = make_event()
    await store.store(event)
    await store.store(event)  # same event_id
    async with db_pool.acquire() as conn:
        count = await conn.fetchval(
            "SELECT count(*) FROM checks WHERE event_id = $1", event.event_id
        )
    assert count == 1


async def test_store_updates_target_config(db_pool: asyncpg.Pool, make_event):
    store = CheckStore(db_pool)
    tid = uuid.uuid4()
    e1 = make_event(target_id=tid, target_name="old", interval_seconds=30)
    e2 = make_event(target_id=tid, target_name="new", interval_seconds=60, status_code=201)
    await store.store(e1)
    await store.store(e2)  # same store: the config change is detected and upserted
    async with db_pool.acquire() as conn:
        target = await conn.fetchrow("SELECT * FROM targets WHERE id = $1", tid)
    assert target["name"] == "new"
    assert target["interval_seconds"] == 60


async def test_store_url_change_keeps_target_and_history(db_pool: asyncpg.Pool, make_event):
    store = CheckStore(db_pool)
    tid = uuid.uuid4()
    e1 = make_event(target_id=tid, target_name="site", target_url="https://old.example.com")
    e2 = make_event(target_id=tid, target_name="site", target_url="https://new.example.com")
    await store.store(e1)
    await store.store(e2)
    async with db_pool.acquire() as conn:
        target = await conn.fetchrow("SELECT url FROM targets WHERE id = $1", tid)
        count = await conn.fetchval("SELECT count(*) FROM checks WHERE target_id = $1", tid)
    assert target["url"] == "https://new.example.com"
    assert count == 2


async def test_store_expected_status_snapshot(db_pool: asyncpg.Pool, make_event):
    store = CheckStore(db_pool)
    event = make_event(status_code=503, expected_status=503)
    await store.store(event)
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT expected_status FROM checks WHERE event_id = $1", event.event_id
        )
    assert row["expected_status"] == 503


async def test_store_dns_failure(db_pool: asyncpg.Pool, make_event):
    store = CheckStore(db_pool)
    event = make_event(status_code=None, failure_reason=FailureReason.DNS)
    await store.store(event)
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM checks WHERE event_id = $1", event.event_id)
    assert row["status_code"] is None
    assert row["failure_reason"] == "dns"


async def test_store_multiple_targets(db_pool: asyncpg.Pool, make_event):
    store = CheckStore(db_pool)
    events = [make_event() for _ in range(3)]
    for e in events:
        await store.store(e)
    async with db_pool.acquire() as conn:
        tcount = await conn.fetchval("SELECT count(*) FROM targets")
        ccount = await conn.fetchval("SELECT count(*) FROM checks")
    assert tcount == 3
    assert ccount == 3


async def test_consume_handles_name_conflict_loudly(db_pool: asyncpg.Pool, caplog, make_event):
    import asyncio
    import logging
    from types import SimpleNamespace

    from lettuce.writer.app import consume
    from lettuce.writer.store import CheckStore

    old_id = uuid.uuid4()
    async with db_pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO targets (id, url, name, interval_seconds) VALUES ($1, $2, $3, 30)",
            old_id,
            "https://example.com/alpha",
            "alpha",
        )
    conflicting = make_event(
        target_id=uuid.uuid4(),
        target_name="alpha",
        target_url="https://example.com/alpha",
    )

    stop = asyncio.Event()

    class OneShotConsumer:
        def __init__(self, msg):
            self._msg = msg
            self.commits = 0

        async def getone(self):
            return self._msg

        async def commit(self):
            self.commits += 1
            stop.set()  # ← same fix

    consumer = OneShotConsumer(
        SimpleNamespace(topic="checks", offset=0, value=conflicting.to_bytes())
    )

    with caplog.at_level(logging.CRITICAL, logger="lettuce.writer.app"):
        await consume(consumer, CheckStore(db_pool), stop)

    assert consumer.commits == 1
    assert any("target config conflict" in r.message for r in caplog.records)
