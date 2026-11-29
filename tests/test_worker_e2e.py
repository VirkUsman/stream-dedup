import asyncio
import json
from contextlib import asynccontextmanager

from stream_dedup.worker import Worker

from .kafka_util import produce, read_all, settings_for


@asynccontextmanager
async def running(settings):
    w = Worker(settings)
    await w.start()
    task = asyncio.create_task(w.run())
    try:
        yield w
    finally:
        w.stopping.set()
        await asyncio.wait_for(task, 20)
        await w.stop()


def e(i, key, seq, **payload):
    return {"id": i, "key": key, "seq": seq, "payload": payload}


async def test_dedups_and_routes_to_dlq(prefix):
    s = settings_for(prefix)
    docs = [
        e("a", "k1", 0),
        e("a", "k1", 0),  # duplicate
        e("b", "k1", 1),
        e("c", "k2", 0, fail=True, reason="boom"),
        b"{not json",
        e("d", "k1", 3),  # gap: seq 2 missing
        e("b", "k1", 1),  # duplicate again
    ]
    async with running(s):
        await produce(s, docs)
        out = await read_all(s, s.output_topic, expect=3)
        dlq = await read_all(s, s.dlq_topic, expect=2)
    ids = sorted(json.loads(v)["id"] for v, *_ in out)
    assert ids == ["a", "b", "d"]
    reasons = sorted(h["x-dlq-reason"] for _, h, *_ in dlq)
    assert reasons == ["handler_error", "poison"]
    statuses = {json.loads(v)["id"]: h["x-dedup-status"] for v, h, *_ in out}
    assert statuses["d"] == "gap"


async def test_offsets_are_committed_with_the_output(prefix):
    from .kafka_util import group_lag

    s = settings_for(prefix)
    async with running(s):
        await produce(s, [e(f"id{i}", "k", i) for i in range(30)])
        await read_all(s, s.output_topic, expect=30)
        for _ in range(50):
            if await group_lag(s) == 0:
                break
            await asyncio.sleep(0.2)
    assert await group_lag(s) == 0


async def test_worker_metrics_count_outcomes(prefix):
    from prometheus_client import generate_latest

    s = settings_for(prefix)
    async with running(s) as w:
        await produce(s, [e("m1", "mk", 0), e("m1", "mk", 0), b"junk"])
        await read_all(s, s.output_topic, expect=1)
        await asyncio.sleep(1)
        text = generate_latest(w.metrics.registry).decode()
    assert 'dedup_events_total{outcome="new"} 1.0' in text
    assert 'dedup_events_total{outcome="dup"} 1.0' in text
    assert 'dedup_dlq_total{reason="poison"} 1.0' in text
    assert "dedup_batches_total" in text and "dedup_consumer_lag" in text
