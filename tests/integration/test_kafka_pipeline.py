import asyncio
import uuid

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import TopicAlreadyExistsError

from lettuce.common.events import CheckEvent
from lettuce.writer.app import consume
from lettuce.writer.store import CheckStore


async def _ensure_topic(bootstrap: str, topic: str, partitions: int = 1) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    await admin.start()
    try:
        await admin.create_topics(
            [NewTopic(topic, num_partitions=partitions, replication_factor=1)]
        )
    except TopicAlreadyExistsError:
        pass
    finally:
        await admin.close()


async def _produce(bootstrap: str, topic: str, events: list[CheckEvent]) -> None:
    await _ensure_topic(bootstrap, topic)
    async with AIOKafkaProducer(bootstrap_servers=bootstrap) as producer:
        for e in events:
            await producer.send_and_wait(topic, e.to_bytes(), key=e.target_url.encode())


async def _consume_all(bootstrap: str, topic: str, n: int) -> list[CheckEvent]:
    consumer = AIOKafkaConsumer(bootstrap_servers=bootstrap)
    await consumer.start()
    try:
        tp = TopicPartition(topic, 0)
        consumer.assign([tp])
        await consumer.seek_to_beginning(tp)

        out: list[CheckEvent] = []
        for _ in range(n):
            msg = await asyncio.wait_for(consumer.getone(), timeout=10)
            out.append(CheckEvent.from_bytes(msg.value))
        return out
    finally:
        await consumer.stop()


async def test_produce_consume_store(db_pool: asyncpg.Pool, kafka_bootstrap: str, make_event):
    """The full happy path: produce → consume → CheckStore → Postgres."""
    topic = f"checks-test-{uuid.uuid4().hex[:8]}"
    event = make_event()

    await _produce(kafka_bootstrap, topic, [event])
    events = await _consume_all(kafka_bootstrap, topic, 1)
    assert events[0] == event

    await CheckStore(db_pool).store(events[0])
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT status_code FROM checks WHERE event_id = $1", event.event_id
        )
    assert row is not None
    assert row["status_code"] == 200


async def test_redelivery_idempotent(db_pool: asyncpg.Pool, kafka_bootstrap: str, make_event):
    """The same event delivered twice results in one row (ON CONFLICT event_id)."""
    topic = f"checks-test-{uuid.uuid4().hex[:8]}"
    event = make_event()

    await _produce(kafka_bootstrap, topic, [event, event])
    events = await _consume_all(kafka_bootstrap, topic, 2)
    assert events[0] == events[1] == event

    store = CheckStore(db_pool)
    for e in events:
        await store.store(e)

    async with db_pool.acquire() as conn:
        count = await conn.fetchval(
            "SELECT count(*) FROM checks WHERE event_id = $1", event.event_id
        )
    assert count == 1


async def test_consume_loop_with_real_consumer(
    db_pool: asyncpg.Pool, kafka_bootstrap: str, make_event
):
    """The writer's actual consume() loop, real AIOKafkaConsumer, real CheckStore."""
    topic = f"checks-test-{uuid.uuid4().hex[:8]}"
    event = make_event()
    await _produce(kafka_bootstrap, topic, [event])

    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=kafka_bootstrap,
        group_id=f"test-{uuid.uuid4().hex[:8]}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    await consumer.start()
    try:
        store = CheckStore(db_pool)
        stop = asyncio.Event()
        task = asyncio.create_task(consume(consumer, store, stop))

        # wait until the row lands (bounded: 200 × 50 ms = 10 s; the
        # group's initial rebalance delay is ~3 s on the default broker)
        for _ in range(200):
            async with db_pool.acquire() as conn:
                row = await conn.fetchrow(
                    "SELECT 1 FROM checks WHERE event_id = $1", event.event_id
                )
            if row is not None:
                break
            await asyncio.sleep(0.05)
        else:
            raise AssertionError("event was not stored in time")

        stop.set()
        try:
            await asyncio.wait_for(task, timeout=5)
        except TimeoutError:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    finally:
        await consumer.stop()
