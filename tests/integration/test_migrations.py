import uuid

import asyncpg
import pytest

from lettuce.common.db import connect
from lettuce.migrations.__main__ import SQL_DIR, apply_migrations

pytestmark = pytest.mark.integration


async def test_apply_creates_all_tables(fresh_db_url: str):
    async with connect(fresh_db_url) as conn:
        rows = await conn.fetch(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'public'",
        )
    names = {r["tablename"] for r in rows}
    assert {
        "targets",
        "checks",
        "api_users",
        "api_tokens",
        "schema_migrations",
    } <= names


async def test_apply_is_idempotent(fresh_db_url: str):
    async with connect(fresh_db_url) as conn:
        before = await conn.fetchval("SELECT count(*) FROM schema_migrations")
        await apply_migrations(conn)
        after = await conn.fetchval("SELECT count(*) FROM schema_migrations")
    assert before == after


async def test_all_migration_files_recorded(fresh_db_url: str):
    async with connect(fresh_db_url) as conn:
        recorded = {r["version"] for r in await conn.fetch("SELECT version FROM schema_migrations")}
    expected = {p.stem for p in SQL_DIR.glob("*.sql")}
    assert recorded == expected


async def test_outcome_check_rejects_both(db_pool: asyncpg.Pool):
    tid = uuid.uuid4()
    async with db_pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO targets (id, url, name, interval_seconds) VALUES ($1, $2, $3, 30)",
            tid,
            f"https://example.com/{tid.hex[:6]}",
            f"t-{tid.hex[:6]}",
        )
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                """
                INSERT INTO checks (event_id, target_id, checked_at, status_code, 
                                    failure_reason)
                VALUES ($1, $2, now(), 200, 'dns')
                """,
                uuid.uuid4(),
                tid,
            )


async def test_outcome_check_rejects_neither(db_pool: asyncpg.Pool):
    tid = uuid.uuid4()
    async with db_pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO targets (id, url, name, interval_seconds) VALUES ($1, $2, $3, 30)",
            tid,
            f"https://example.com/{tid.hex[:6]}",
            f"t-{tid.hex[:6]}",
        )
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO checks (event_id, target_id, checked_at) VALUES ($1, $2, now())",
                uuid.uuid4(),
                tid,
            )


async def test_outcome_check_accepts_one(db_pool: asyncpg.Pool):
    tid = uuid.uuid4()
    async with db_pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO targets (id, url, name, interval_seconds) VALUES ($1, $2, $3, 30)",
            tid,
            f"https://example.com/{tid.hex[:6]}",
            f"t-{tid.hex[:6]}",
        )
        await conn.execute(
            "INSERT INTO checks (event_id, target_id, checked_at, status_code) "
            "VALUES ($1, $2, now(), 200)",
            uuid.uuid4(),
            tid,
        )
        await conn.execute(
            "INSERT INTO checks (event_id, target_id, checked_at, failure_reason) "
            "VALUES ($1, $2, now(), 'timeout')",
            uuid.uuid4(),
            tid,
        )
