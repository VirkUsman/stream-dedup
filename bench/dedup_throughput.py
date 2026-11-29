"""Events per second through the Redis dedup path (pipelined Lua), without Kafka.

uv run python -m bench.dedup_throughput --events 200000 --dup-ratio 0.3 --batch 500
"""

from __future__ import annotations

import argparse
import asyncio
import statistics
import time

from redis.asyncio import Redis

from stream_dedup.dedup import Dedup

from .common import REDIS_URL, make_events


async def run_once(redis: Redis, prefix: str, events, batch: int) -> tuple[float, int, int]:
    dd = Dedup(redis, prefix=prefix, window_ms=600_000)
    await dd.load()
    batches = [
        [(e, i % 3, i) for i, e in enumerate(events[s : s + batch], start=s)]
        for s in range(0, len(events), batch)
    ]
    dups = 0
    t0 = time.perf_counter()
    for b in batches:
        verdicts = await dd.check(b)
        dups += sum(v.is_duplicate for v in verdicts)
    dt = time.perf_counter() - t0
    return len(events) / dt, dups, len(events)


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", type=int, default=200_000)
    ap.add_argument("--keys", type=int, default=1000)
    ap.add_argument("--dup-ratio", type=float, default=0.3)
    ap.add_argument("--batch", type=int, default=500)
    ap.add_argument("--runs", type=int, default=3)
    a = ap.parse_args()
    events = make_events(a.events, a.keys, a.dup_ratio)
    redis = Redis.from_url(REDIS_URL)
    rates: list[float] = []
    for run in range(a.runs):
        prefix = f"bench{run}:"
        rate, dups, total = await run_once(redis, prefix, events, a.batch)
        rates.append(rate)
        print(f"run {run + 1}: {rate:,.0f} events/s ({total} events, {dups} duplicates dropped)")
        async for k in redis.scan_iter(match=f"{prefix}*", count=5000):
            await redis.delete(k)
    print(
        f"median {statistics.median(rates):,.0f} events/s, batch={a.batch}, dup_ratio={a.dup_ratio}"
    )
    await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
