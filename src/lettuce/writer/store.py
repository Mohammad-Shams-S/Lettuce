from uuid import UUID

import asyncpg

from lettuce.common.events import CheckEvent, CheckNotification


class TargetConflictError(Exception):
    """Incoming target id conflicts with an existing target name in the db."""


UPSERT_TARGET_SQL = """
INSERT INTO targets (id, url, name, interval_seconds, regex, expected_status)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (id) DO UPDATE
    SET url              = EXCLUDED.url,
        name             = EXCLUDED.name,
        interval_seconds = EXCLUDED.interval_seconds,
        regex            = EXCLUDED.regex,
        expected_status  = EXCLUDED.expected_status
"""

INSERT_CHECK_SQL = """
INSERT INTO checks (
    event_id, target_id, checked_at, response_time_ms,
    status_code, regex_matched, failure_reason, expected_status
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (event_id) DO NOTHING
RETURNING event_id
"""

NOTIFY_CHANNEL = "checks_changed"

NOTIFY_SQL = "SELECT pg_notify($1, $2)"


class CheckStore:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self._target_configs: dict[UUID, tuple[str, str, int, str | None, int | None]] = {}

    async def _ensure_target(self, event: CheckEvent) -> None:
        config = (
            event.target_url,
            event.target_name,
            event.interval_seconds,
            event.regex,
            event.expected_status,
        )
        if self._target_configs.get(event.target_id) == config:
            return
        async with self._pool.acquire() as conn:
            try:
                await conn.execute(
                    UPSERT_TARGET_SQL,
                    event.target_id,
                    event.target_url,
                    event.target_name,
                    event.interval_seconds,
                    event.regex,
                    event.expected_status,
                )
            except asyncpg.UniqueViolationError as exc:
                existing_id = await conn.fetchval(
                    "SELECT id FROM targets WHERE name = $1", event.target_name
                )
                raise TargetConflictError(
                    f"target {event.target_name!r}: incoming id {event.target_id} "
                    f"conflicts with existing id {existing_id}"
                ) from exc
        self._target_configs[event.target_id] = config

    async def store(self, event: CheckEvent) -> None:
        await self._ensure_target(event)
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                INSERT_CHECK_SQL,
                event.event_id,
                event.target_id,
                event.checked_at,
                event.response_time_ms,
                event.status_code,
                event.regex_matched,
                event.failure_reason.value if event.failure_reason else None,
                event.expected_status,
            )
            if row is not None:
                notification = CheckNotification(
                    target_id=event.target_id,
                    checked_at=event.checked_at,
                    response_time_ms=event.response_time_ms,
                    status_code=event.status_code,
                    regex_matched=event.regex_matched,
                    failure_reason=event.failure_reason,
                    expected_status=event.expected_status,
                )
                await conn.execute(NOTIFY_SQL, NOTIFY_CHANNEL, notification.model_dump_json())
