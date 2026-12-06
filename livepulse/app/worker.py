"""Background worker: reads events from Kafka and applies them.

Run several copies to scale out. Kafka's consumer group gives each worker its
own set of partitions, and since events are keyed by stream id, each stream's
events are still handled in order by exactly one worker.
"""
import asyncio
import logging

from redis.asyncio import Redis

from . import config
from .bus import kafka_consume
from .db import create_tables, make_engine, make_sessionmaker
from .processing import apply_event

log = logging.getLogger("livepulse.worker")


async def run() -> None:
    engine = make_engine()
    await create_tables(engine)
    sessions = make_sessionmaker(engine)
    r = Redis.from_url(config.REDIS_URL)
    processed = duplicates = 0
    async for event, commit in kafka_consume():
        while True:
            try:
                applied = await apply_event(event, r, sessions)
                break
            except Exception:
                log.exception("failed to apply event %s, retrying", event.get("event_id"))
                await asyncio.sleep(1)
        await commit()  # only after success: a crash before this means redelivery
        processed += applied
        duplicates += not applied
        if (processed + duplicates) % 1000 == 0:
            log.info("processed=%d duplicates_skipped=%d", processed, duplicates)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(run())
