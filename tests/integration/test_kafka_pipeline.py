import asyncio

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import TopicAlreadyExistsError

from lettuce.common.events import CheckEvent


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
