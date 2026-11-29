"""Chaos tests: real Redpanda, real Redis, and a worker in a separate process we can kill.

Every test asserts the exact output, not "at least": the point is that nothing is lost
and nothing is emitted twice.
"""

import asyncio
import json
import random
from collections import Counter

import pytest

from .kafka_util import (
    WorkerProc,
    await_count,
    ensure,
    group_lag,
    produce,
    settings_for,
    wait_until,
)

pytestmark = pytest.mark.chaos


def ids_of(out) -> list[str]:
    return [json.loads(v)["id"] for v, *_ in out]


def event(n: int, keys: int = 8) -> dict:
    # Event n is the (n // keys)-th event of key n % keys, so every key's sequence is dense.
    return {"id": f"e{n}", "key": f"k{n % keys}", "seq": n // keys, "payload": {"n": n}}


@pytest.fixture
def worker_factory():
    procs: list[WorkerProc] = []

    def make(settings, **env):
        w = WorkerProc(settings)
        w.start(**env)
        procs.append(w)
        return w

    yield make
    for p in procs:
        p.terminate()


async def test_duplicate_burst_emits_each_event_once(prefix, worker_factory):
    s = settings_for(prefix)
    await ensure(s)
    unique = [event(n) for n in range(300)]
    burst = [e for e in unique for _ in range(6)]  # each event sent six times back to back
    await produce(s, burst)
    worker_factory(s)
    out = await await_count(s, s.output_topic, 300)
    assert sorted(ids_of(out)) == sorted(e["id"] for e in unique)
    assert len(out) == 300


async def test_shuffled_duplicates_still_dedup_and_gaps_close(prefix, worker_factory, redis):
    s = settings_for(prefix)
    await ensure(s)
    unique = [event(n) for n in range(200)]
    msgs = unique + random.Random(7).sample(unique, 120)
    random.Random(8).shuffle(msgs)
    await produce(s, msgs)
    worker_factory(s)
    out = await await_count(s, s.output_topic, 200)
    assert sorted(ids_of(out)) == sorted(e["id"] for e in unique)
    # Everything eventually arrived, so no key may be left with an open gap.
    assert [k async for k in redis.scan_iter(match=f"{prefix}g:*")] == []


async def test_worker_killed_mid_batch_then_restarted(prefix, worker_factory):
    s = settings_for(prefix, batch_size=100)
    await ensure(s)
    total = 600
    await produce(s, [event(n) for n in range(total)])
    w = worker_factory(s, PROCESS_DELAY_MS="8")  # a 100 record batch takes about 0.8s

    async def some_committed():
        return await group_lag(s) < total

    assert await wait_until(some_committed, timeout=60)
    await asyncio.sleep(0.4)  # land inside the next batch's open transaction
    w.kill()
    visible_after_kill = await await_count(s, s.output_topic, 0, timeout=1)
    assert 0 < len(visible_after_kill) < total, "kill did not land mid-run"
    assert await group_lag(s) > 0

    worker_factory(s)
    out = await await_count(s, s.output_topic, total)
    ids = ids_of(out)
    assert len(ids) == total
    assert Counter(ids) == Counter(e["id"] for e in map(event, range(total)))
    assert await group_lag(s) == 0


async def test_crash_after_redis_write_before_commit(prefix, worker_factory):
    """The dangerous window: dedup state is written and output is sent, offsets are not
    committed. Replay must emit again (the aborted copy is invisible) and not drop the
    events as duplicates of themselves."""
    s = settings_for(prefix, batch_size=50)
    await ensure(s)
    total = 150
    await produce(s, [event(n) for n in range(total)])
    w = worker_factory(s, FAULT_CRASH_BATCH="2")
    assert await wait_until(lambda: _exited(w), timeout=60)
    assert w.proc.returncode == 137

    worker_factory(s)
    out = await await_count(s, s.output_topic, total)
    assert sorted(ids_of(out)) == sorted(f"e{n}" for n in range(total))
    replayed = [h for _, h, *_ in out if h["x-dedup-replayed"] == "1"]
    assert replayed, "restart should have re-read events whose Redis entries already existed"
    assert await group_lag(s) == 0


async def _exited(w) -> bool:
    return w.proc.poll() is not None


async def test_lag_recovery_after_pause(prefix, worker_factory):
    s = settings_for(prefix, batch_size=500)
    await ensure(s)
    w = worker_factory(s)
    await produce(s, [event(n) for n in range(100)])
    await await_count(s, s.output_topic, 100)
    assert await wait_until(lambda: _lag_is(s, 0))
    w.terminate()  # a clean pause: the worker stops, the log keeps growing

    backlog = 2000
    await produce(s, [event(n) for n in range(100, 100 + backlog)])
    assert await group_lag(s) == backlog

    worker_factory(s)
    assert await wait_until(lambda: _lag_is(s, 0), timeout=90)
    out = await await_count(s, s.output_topic, 100 + backlog)
    assert Counter(ids_of(out)) == Counter(f"e{n}" for n in range(100 + backlog))


async def _lag_is(s, n) -> bool:
    return await group_lag(s) == n
