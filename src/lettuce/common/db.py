from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import asyncpg


@asynccontextmanager
async def connect(database_url: str) -> AsyncGenerator[asyncpg.Connection]:
    """`asyncpg.connect` as an async context manager.

    asyncpg's Connection does not implement the async context manager
    protocol — only Pool and the connections acquired from a pool do.
    This wraps await connect() + close() for standalone connections.

    Only import this from services whose extras include asyncpg
    (writer, api, migrations).
    """
    conn = await asyncpg.connect(database_url)
    try:
        yield conn
    finally:
        await conn.close()
