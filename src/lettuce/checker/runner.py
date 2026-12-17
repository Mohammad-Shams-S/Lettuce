import asyncio
import logging
import time
from datetime import UTC, datetime
from random import uniform as random_uniform

import httpx
from aiokafka import AIOKafkaProducer

from lettuce.checker.probe import check_target
from lettuce.common.targets import TargetConfig

logger = logging.getLogger(__name__)


async def run_target(
    target: TargetConfig,
    *,
    client: httpx.AsyncClient,
    producer: AIOKafkaProducer,
    topic: str,
    timeout_seconds: float,
) -> None:
    await asyncio.sleep(random_uniform(0, min(target.interval_seconds, 5)))
    logger.info("checker task started for %s", target.url)
    while True:
        tick_started = time.perf_counter()
        checked_at = datetime.now(UTC)

        try:
            logger.debug("starting check for %s", target.url)
            event = await check_target(
                client,
                target,
                timeout_seconds=timeout_seconds,
                checked_at=checked_at,
            )
            logger.debug("check completed for %s", target.url)
            await producer.send_and_wait(
                topic,
                event.to_bytes(),
                key=target.url.encode("utf-8"),
            )
            logger.debug("written check for %s to Kafka", target.url)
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
        await asyncio.sleep(delay)
