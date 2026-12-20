import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from random import uniform as random_uniform

import httpx
from aiokafka import AIOKafkaProducer

from lettuce.checker.probe import check_target
from lettuce.common.targets import TargetConfig

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class PendingEvent:
    key: bytes
    payload: bytes


async def run_target(
    target: TargetConfig,
    *,
    client: httpx.AsyncClient,
    queue: asyncio.Queue[PendingEvent],
    timeout_seconds: float,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> None:
    await sleep(random_uniform(0, min(target.interval_seconds, 5)))
    while True:
        tick_started = time.perf_counter()
        checked_at = datetime.now(UTC)

        try:
            event = await check_target(
                client,
                target,
                timeout_seconds=timeout_seconds,
                checked_at=checked_at,
            )
            pending = PendingEvent(key=str(target.id).encode("utf-8"), payload=event.to_bytes())
            try:
                queue.put_nowait(pending)
            except asyncio.QueueFull:
                logger.warning("publish queue full; dropping check for %s", target.url)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("unexpected error while checking %s", target.url)

        elapsed = time.perf_counter() - tick_started
        delay = target.interval_seconds - elapsed
        if delay <= 0:
            logger.warning(
                "check for %s took %.1fs (interval %ss); scheduling immediately",
                target.url,
                elapsed,
                target.interval_seconds,
            )
            delay = 0
        await sleep(delay)


async def publisher(
    producer: AIOKafkaProducer,
    queue: asyncio.Queue[PendingEvent],
    topic: str,
    *,
    retry_delay: float = 1.0,
) -> None:
    """Drain the publish queue; retry sends until they succeed or we are cancelled."""
    while True:
        pending = await queue.get()
        try:
            while True:
                try:
                    await producer.send_and_wait(topic, pending.payload, key=pending.key)
                    break
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception(
                        "sending event for %s failed; retrying in %.1fs",
                        pending.key.decode("utf-8", "replace"),
                        retry_delay,
                    )
                    await asyncio.sleep(retry_delay)
        finally:
            queue.task_done()
