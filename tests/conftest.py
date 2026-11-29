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
