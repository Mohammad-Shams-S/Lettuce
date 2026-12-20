import asyncio
import contextlib
import logging
import signal

import asyncpg
from aiokafka import AIOKafkaConsumer
from aiokafka.structs import ConsumerRecord
from pydantic import ValidationError

from lettuce.common.config import get_settings
from lettuce.common.events import CheckEvent
from lettuce.common.logging import configure_logging
from lettuce.writer.store import CheckStore, TargetConflictError

logger = logging.getLogger(__name__)

MAX_BACKOFF_SECONDS = 30.0


async def _next_message(
    consumer: AIOKafkaConsumer,
    stop: asyncio.Event,
) -> ConsumerRecord | None:
    """Await the next Kafka message or the stop signal, whichever fires first.

    Returns None if stop is set.
    """
    getter = asyncio.create_task(consumer.getone())
    stopper = asyncio.create_task(stop.wait())
    try:
        done, pending = await asyncio.wait(
            {getter, stopper},
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        if stopper in done:
            if getter in done:
                getter.exception()
            return None
        return getter.result()
    except asyncio.CancelledError:
        getter.cancel()
        stopper.cancel()
        raise


async def consume(
    consumer: AIOKafkaConsumer,
    store: CheckStore,
    stop: asyncio.Event,
) -> None:
    while not stop.is_set():
        msg = await _next_message(consumer, stop)
        if msg is None:
            break

        if msg.value is None:
            logger.warning("skipping tombstone record at %s[%d]", msg.topic, msg.offset)
            try:
                await consumer.commit()
            except Exception:
                logger.exception("commit failed; will rely on redelivery")
            continue

        try:
            event = CheckEvent.from_bytes(msg.value)  # msg.value narrowed to bytes
        except (ValidationError, ValueError, TypeError):
            logger.exception("dropping malformed event at %s[%d]", msg.topic, msg.offset)
            continue
        backoff = 1.0
        while True:
            if stop.is_set():
                return
            try:
                await store.store(event)
                break
            except TargetConflictError:
                logger.critical(
                    "target config conflict for event %s (offset %s); "
                    "the writer will drop events for this target until the "
                    "config is fixed. Fix config/targets.yaml, or wipe the db "
                    "with `docker compose down -v`.",
                    event.event_id,
                    msg.offset,
                    exc_info=True,
                )
                break
            except (
                asyncpg.InterfaceError,
                asyncpg.DataError,
                asyncpg.IntegrityConstraintViolationError,
            ):
                logger.exception("non-retryable DB error for event %s; dropping", event.event_id)
                break
            except asyncpg.PostgresError:
                logger.exception(
                    "DB write failed for event %s; retrying in %.1fs",
                    event.event_id,
                    backoff,
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, MAX_BACKOFF_SECONDS)
            except Exception:
                logger.exception(
                    "unexpected error storing event %s",
                    event.event_id,
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, MAX_BACKOFF_SECONDS)
        try:
            await consumer.commit()
        except Exception:
            logger.exception("commit failed.")


async def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    database_url = settings.require_database_url()
    bootstrap_servers = settings.require_kafka_bootstrap_servers()

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)

    pool = asyncpg.create_pool(database_url, min_size=1, max_size=5)
    async with pool:
        consumer = AIOKafkaConsumer(
            settings.kafka_topic,
            bootstrap_servers=bootstrap_servers,
            group_id=settings.kafka_consumer_group,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            client_id="lettuce-writer",
        )
        async with consumer:
            store = CheckStore(pool)
            logger.info(
                "writer started; topic=%s group=%s",
                settings.kafka_topic,
                settings.kafka_consumer_group,
            )
            await consume(consumer, store, stop)
    logger.info("writer stopped")


if __name__ == "__main__":
    asyncio.run(main())
