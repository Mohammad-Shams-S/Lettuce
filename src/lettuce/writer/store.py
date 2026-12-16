from uuid import UUID

import asyncpg

from lettuce.common.events import CheckEvent

UPSERT_TARGET_SQL = """
INSERT INTO targets (id, url, name, interval_seconds, regex)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (id) DO UPDATE
    SET name = EXCLUDED.name,
        interval_seconds = EXCLUDED.interval_seconds,
        regex = EXCLUDED.regex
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
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self._known_targets: set[UUID] = set()

    async def _ensure_target(self, event: CheckEvent) -> None:
        if event.target_id in self._known_targets:
            return
        async with self._pool.acquire() as conn:
            await conn.execute(
                UPSERT_TARGET_SQL,
                event.target_id,
                event.target_url,
                event.target_name,
                event.interval_seconds,
                event.regex,
            )
        self._known_targets.add(event.target_id)

    async def store(self, event: CheckEvent) -> None:
        await self._ensure_target(event)
        async with self._pool.acquire() as conn:
            await conn.execute(
                INSERT_CHECK_SQL,
                event.event_id,
                event.target_id,
                event.checked_at,
                event.response_time_ms,
                event.status_code,
                event.regex_matched,
                event.failure_reason.value if event.failure_reason else None,
            )