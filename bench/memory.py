"""Redis memory per million events, measured with INFO memory.

    uv run python -m bench.memory --events 1000000 --keys 1000

Flushes the Redis database it points at, so aim it at a throwaway instance.
"""

from __future__ import annotations

import argparse
import asyncio

from redis.asyncio import Redis

from stream_dedup.dedup import Dedup

from .common import REDIS_URL, make_events


async def used(redis: Redis) -> int:
    info = await redis.info("memory")
    return int(info["used_memory"])


async def measure(redis: Redis, n: int, keys: int, batch: int) -> dict[str, float]:
    await redis.flushdb()
    await redis.execute_command("MEMORY", "PURGE")
    base = await used(redis)
    events = make_events(n, keys, 0.0)
    dd = Dedup(redis, prefix="m:", window_ms=3_600_000, seq_ttl_ms=3_600_000)
    await dd.load()
    for s in range(0, n, batch):
        await dd.check([(e, 0, i) for i, e in enumerate(events[s : s + batch], start=s)])
    after = await used(redis)
    dbsize = await redis.dbsize()
    return {
        "events": n,
        "redis_keys": dbsize,
        "total_mb": (after - base) / 1e6,
        "bytes_per_event": (after - base) / n,
    }


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", type=int, default=1_000_000)
    ap.add_argument("--keys", type=int, default=1000)
    ap.add_argument("--batch", type=int, default=1000)
    a = ap.parse_args()
    redis = Redis.from_url(REDIS_URL)
    for label, keys in (("few keys", a.keys), ("one key per event (worst case)", a.events)):
        r = await measure(redis, a.events, keys, a.batch)
        print(
            f"{label}: {r['events']:,.0f} events, {r['redis_keys']:,.0f} redis keys, "
            f"{r['total_mb']:.1f} MB used, {r['bytes_per_event']:.0f} bytes/event "
            f"(= {r['bytes_per_event']:.0f} MB per million)"
        )
    await redis.flushdb()
    await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
