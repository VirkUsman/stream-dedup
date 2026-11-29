"""Events per second through the whole worker: Kafka poll, Lua dedup, transactional commit.

    uv run python -m bench.e2e_throughput --events 50000 --dup-ratio 0.3

Produces first (not timed), then times the worker until every event is accounted for.
"""

from __future__ import annotations

import argparse
import asyncio
import time
import uuid
from dataclasses import replace

from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient
from redis.asyncio import Redis

from stream_dedup.config import Settings
from stream_dedup.topics import ensure_topics
from stream_dedup.worker import Worker

from .common import KAFKA_BROKERS, REDIS_URL, make_events


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", type=int, default=50_000)
    ap.add_argument("--keys", type=int, default=1000)
    ap.add_argument("--dup-ratio", type=float, default=0.3)
    ap.add_argument("--batch", type=int, default=500)
    ap.add_argument("--partitions", type=int, default=2)
    a = ap.parse_args()

    run = f"bench{uuid.uuid4().hex[:6]}"
    s = replace(
        Settings.from_env(),
        kafka_brokers=KAFKA_BROKERS,
        redis_url=REDIS_URL,
        input_topic=f"{run}.in",
        output_topic=f"{run}.out",
        dlq_topic=f"{run}.dlq",
        group_id=f"g-{run}",
        key_prefix=f"{run}:",
        partitions=a.partitions,
        batch_size=a.batch,
        batch_wait_ms=50,
    )
    await ensure_topics(s)
    events = make_events(a.events, a.keys, a.dup_ratio)
    p = AIOKafkaProducer(bootstrap_servers=KAFKA_BROKERS, linger_ms=20)
    await p.start()
    for e in events:
        await p.send(s.input_topic, e.to_json(), key=e.key.encode())
    await p.flush()
    await p.stop()

    w = Worker(s)
    await w.start()
    total = len(events)

    def seen() -> int:
        return int(
            sum(
                w.metrics.events.labels(o)._value.get()  # noqa: SLF001
                for o in ("new", "gap", "ooo", "dup")
            )
        )

    task = asyncio.create_task(w.run())
    t0 = time.perf_counter()
    while seen() < total:  # noqa: ASYNC110
        await asyncio.sleep(0.05)
    dt = time.perf_counter() - t0
    w.stopping.set()
    await task
    await w.stop()
    print(
        f"{total:,} records in, {a.events:,} emitted, {total - a.events:,} dropped as duplicates: "
        f"{total / dt:,.0f} records/s end to end in {dt:.1f}s "
        f"(batch={a.batch}, partitions={a.partitions})"
    )

    admin = AIOKafkaAdminClient(bootstrap_servers=KAFKA_BROKERS)
    await admin.start()
    await admin.delete_topics([s.input_topic, s.output_topic, s.dlq_topic])
    await admin.close()
    r = Redis.from_url(REDIS_URL)
    async for k in r.scan_iter(match=f"{run}:*", count=5000):
        await r.delete(k)
    await r.aclose()


if __name__ == "__main__":
    asyncio.run(main())
