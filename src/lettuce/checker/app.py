import asyncio
import contextlib
import logging
import signal

import httpx
from aiokafka import AIOKafkaProducer

from lettuce.checker.runner import PendingEvent, publisher, run_target
from lettuce.common.config import get_settings
from lettuce.common.logging import configure_logging
from lettuce.common.targets import load_targets

logger = logging.getLogger(__name__)


async def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    targets = load_targets(settings.targets_config)
    bootstrap_servers = settings.require_kafka_bootstrap_servers()
    logger.info("starting checker for %d target(s)", len(targets))

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)

    async with (
        AIOKafkaProducer(
            bootstrap_servers=bootstrap_servers,
            client_id="lettuce-checker",
            acks="all",
        ) as producer,
        httpx.AsyncClient(
            follow_redirects=True,
            headers={"User-Agent": "lettuce/0.1 (+availability-monitor)"},
        ) as client,
    ):
        queue: asyncio.Queue[PendingEvent] = asyncio.Queue(maxsize=settings.publish_queue_maxsize)
        target_tasks = [
            asyncio.create_task(
                run_target(
                    target,
                    client=client,
                    queue=queue,
                    timeout_seconds=settings.check_timeout_seconds,
                ),
                name=f"check-{target.url}",
            )
            for target in targets
        ]
        publisher_task = asyncio.create_task(
            publisher(producer, queue, settings.kafka_topic),
            name="checker-publisher",
        )

        try:
            await stop_event.wait()
        finally:
            for task in target_tasks:
                task.cancel()
            if target_tasks:
                await asyncio.gather(*target_tasks, return_exceptions=True)
            # give the publisher a bounded window to drain what was already checked
            try:
                await asyncio.wait_for(queue.join(), timeout=10.0)
            except TimeoutError:
                logger.warning(
                    "publisher did not drain within 10s; discarding %d queued event(s)",
                    queue.qsize(),
                )
            publisher_task.cancel()
            await asyncio.gather(publisher_task, return_exceptions=True)

    logger.info("checker stopped")
