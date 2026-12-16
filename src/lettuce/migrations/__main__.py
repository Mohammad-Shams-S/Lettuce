import asyncio
import logging
from pathlib import Path

import asyncpg

from lettuce.common.config import get_settings
from lettuce.common.logging import configure_logging

logger = logging.getLogger(__name__)

SQL_DIR = Path(__file__).parent / "sql"

SCHEMA_MIGRATIONS_DDL = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version    TEXT PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


async def apply_migrations(conn: asyncpg.Connection) -> None:
    await conn.execute(SCHEMA_MIGRATIONS_DDL)
    applied = {
        r["version"]
        for r in await conn.fetch("SELECT version FROM schema_migrations")
    }
    files = sorted(SQL_DIR.glob("*.sql"))
    for path in files:
        version = path.stem  # e.g. "0001_init"
        if version in applied:
            logger.info("skip %s (already applied)", version)
            continue
        sql = path.read_text(encoding="utf-8")
        async with conn.transaction():
            await conn.execute(sql)
            await conn.execute(
                "INSERT INTO schema_migrations (version) VALUES ($1)", version
            )
        logger.info("applied %s", version)


async def main() -> None:
    configure_logging()
    settings = get_settings()
    conn = await asyncpg.connect(settings.require_database_url())
    try:
        await apply_migrations(conn)
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())