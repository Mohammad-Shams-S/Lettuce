import os
import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime

import asyncpg
import pytest
import pytest_asyncio
from testcontainers.community.kafka import KafkaContainer
from testcontainers.community.postgres import PostgresContainer

from lettuce.common.db import connect
from lettuce.common.events import CheckEvent
from lettuce.migrations.__main__ import apply_migrations

os.environ.setdefault("TESTCONTAINERS_HOST_OVERRIDE", "127.0.0.1")


@pytest.fixture(scope="session")
def pg_container() -> Iterator[PostgresContainer]:
    with PostgresContainer("postgres:16-alpine") as pg:
        yield pg


@pytest.fixture(scope="session")
def pg_admin_url(pg_container: PostgresContainer) -> str:
    host = pg_container.get_container_host_ip()
    if host == "localhost":
        host = "127.0.0.1"
    port = pg_container.get_exposed_port(5432)
    return (
        f"postgresql://{pg_container.username}:{pg_container.password}"
        f"@{host}:{port}/{pg_container.dbname}"
    )


@pytest_asyncio.fixture
async def fresh_db_url(pg_admin_url: str) -> AsyncIterator[str]:
    """CREATE DATABASE, run all migrations, DROP DATABASE on teardown."""
    db_name = f"test_{uuid.uuid4().hex[:12]}"
    async with connect(pg_admin_url) as admin:
        await admin.execute(f'CREATE DATABASE "{db_name}"')
        base = pg_admin_url.rsplit("/", 1)[0]
        test_url = f"{base}/{db_name}"

        async with connect(test_url) as conn:
            await apply_migrations(conn)

        try:
            yield test_url
        finally:
            await admin.execute(f'DROP DATABASE IF EXISTS "{db_name}" WITH (FORCE)')


@pytest_asyncio.fixture
async def db_pool(fresh_db_url: str) -> AsyncIterator[asyncpg.Pool]:
    async with asyncpg.create_pool(fresh_db_url, min_size=1, max_size=5) as pool:
        yield pool


@pytest.fixture(scope="session")
def kafka_container() -> Iterator[KafkaContainer]:
    with KafkaContainer() as kafka:
        yield kafka


@pytest.fixture(scope="session")
def kafka_bootstrap(kafka_container: KafkaContainer) -> str:
    return kafka_container.get_bootstrap_server().replace("localhost", "127.0.0.1")


@pytest.fixture(scope="session")
def make_event():
    def _make(target_id: uuid.UUID | None = None, **overrides) -> CheckEvent:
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

    return _make
