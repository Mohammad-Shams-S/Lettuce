import asyncio
import logging
import signal

import httpx
from aiokafka import AIOKafkaProducer

from lettuce.checker.runner import run_target
from lettuce.common.config import get_settings
from lettuce.common.logging import configure_logging
from lettuce.common.targets import load_targets

logger = logging.getLogger(__name__)


async def main() -> None:
    configure_logging()
    settings = get_settings()
    targets = load_targets(settings.targets_config)
    bootstrap_servers = settings.require_kafka_bootstrap_servers()
    logger.info("starting checker for %d target(s)", len(targets))

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            # Windows dev runs; rely on KeyboardInterrupt instead.
            pass

    producer = AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers,
        client_id="lettuce-checker",
        acks="all",
    )
    await producer.start()

    client = httpx.AsyncClient(
        follow_redirects=True,
        headers={"User-Agent": "lettuce/0.1 (+availability-monitor)"},
    )

    tasks = [
        asyncio.create_task(
            run_target(
                target,
                client=client,
                producer=producer,
                topic=settings.kafka_topic,
                timeout_seconds=settings.check_timeout_seconds,
            ),
            name=f"check-{target.url}",
        )
        for target in targets
    ]

    try:
        await stop_event.wait()
    finally:
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await producer.stop()
        await client.aclose()
        logger.info("checker stopped")