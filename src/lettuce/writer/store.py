import logging

import asyncpg

from lettuce.common.events import CheckEvent

logger = logging.getLogger(__name__)

UPSERT_TARGET_SQL = """
WITH ins AS (
    INSERT INTO targets (url, name, interval_seconds, regex)
    VALUES ($1, $2, $3, $4)
    ON CONFLICT (url) DO NOTHING
    RETURNING id
)
SELECT COALESCE(
    (SELECT id FROM ins),
    (SELECT id FROM targets WHERE url = $1)
) AS id
"""

INSERT_CHECK_SQL = """
INSERT INTO checks (
    event_id, target_id, checked_at, response_time_ms,
    status_code, regex_matched, failure_reason
)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (event_id) DO NOTHING
"""


class CheckStore:
    """Writes check events to Postgres. Holds an in-process url -> target_id cache."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self._target_ids: dict[str, int] = {}

    async def _resolve_target_id(self, event: CheckEvent) -> int:
        cached = self._target_ids.get(event.target_url)
        if cached is not None:
            return cached
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                UPSERT_TARGET_SQL,
                event.target_url,
                event.target_name,
                event.interval_seconds,
                event.regex,
            )
        target_id = row["id"]
        self._target_ids[event.target_url] = target_id
        return target_id

    async def store(self, event: CheckEvent) -> None:
        target_id = await self._resolve_target_id(event)
        async with self._pool.acquire() as conn:
            await conn.execute(
                INSERT_CHECK_SQL,
                event.event_id,
                target_id,
                event.checked_at,
                event.response_time_ms,
                event.status_code,
                event.regex_matched,
                event.failure_reason.value if event.failure_reason else None,
            )