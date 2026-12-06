"""Message bus: Kafka in production, an in-memory queue for tests.

Events are keyed by stream_id, so Kafka sends every event for one stream to the
same partition. That keeps each stream's events in order while different
streams are processed in parallel by different workers.
"""
import asyncio
import json
from typing import AsyncIterator, Protocol

from . import config


class Bus(Protocol):
    async def start(self) -> None: ...
    async def stop(self) -> None: ...
    async def publish(self, key: str, event: dict) -> None: ...


class KafkaBus:
    def __init__(self, bootstrap: str = config.KAFKA_BOOTSTRAP, topic: str = config.EVENTS_TOPIC):
        from aiokafka import AIOKafkaProducer
        self.topic = topic
        self.producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap,
            acks="all",                 # wait until the event is safely replicated
            enable_idempotence=True,    # no duplicates from producer retries
            linger_ms=5,                # small batching window for throughput
            value_serializer=lambda v: json.dumps(v).encode(),
            key_serializer=lambda k: k.encode(),
        )

    async def start(self):
        await self.producer.start()

    async def stop(self):
        await self.producer.stop()

    async def publish(self, key: str, event: dict):
        await self.producer.send_and_wait(self.topic, value=event, key=key)


async def kafka_consume(bootstrap: str = config.KAFKA_BOOTSTRAP,
                        topic: str = config.EVENTS_TOPIC,
                        group: str = config.CONSUMER_GROUP) -> AsyncIterator[tuple[dict, callable]]:
    """Yield (event, commit) pairs. Call commit() only after the event is processed,
    so a crash mid-way means the event is redelivered (at-least-once delivery)."""
    from aiokafka import AIOKafkaConsumer
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        group_id=group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode()),
    )
    await consumer.start()
    try:
        async for msg in consumer:
            yield msg.value, consumer.commit
    finally:
        await consumer.stop()


class InMemoryBus:
    """Drop-in replacement for tests: same publish() interface, backed by a queue."""

    def __init__(self):
        self.queue: asyncio.Queue[dict] = asyncio.Queue()

    async def start(self):
        pass

    async def stop(self):
        pass

    async def publish(self, key: str, event: dict):
        await self.queue.put(event)
