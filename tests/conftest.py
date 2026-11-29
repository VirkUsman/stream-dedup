from __future__ import annotations

import os
import uuid

import pytest
import pytest_asyncio
from redis.asyncio import Redis

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:56442/0")
KAFKA_BROKERS = os.environ.get("KAFKA_BROKERS", "localhost:59442")


@pytest.fixture
def prefix() -> str:
    return f"t{uuid.uuid4().hex[:8]}:"


@pytest_asyncio.fixture
async def redis(prefix: str):
    r = Redis.from_url(REDIS_URL)
    yield r
    async for k in r.scan_iter(match=f"{prefix}*", count=1000):
        await r.delete(k)
    await r.aclose()


@pytest_asyncio.fixture(autouse=True)
async def drop_topics(prefix: str):
    """Redpanda at 512M refuses new partitions once enough topics exist, so clean up."""
    yield
    from aiokafka import AIOKafkaConsumer
    from aiokafka.admin import AIOKafkaAdminClient

    admin = AIOKafkaAdminClient(bootstrap_servers=KAFKA_BROKERS)
    await admin.start()
    c = AIOKafkaConsumer(bootstrap_servers=KAFKA_BROKERS)
    await c.start()
    try:
        mine = [t for t in await c.topics() if t.startswith(prefix.rstrip(":") + ".")]
        if mine:
            await admin.delete_topics(mine)
    finally:
        try:
            await c.stop()
        except BaseException:
            pass
        await admin.close()
