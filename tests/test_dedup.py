import asyncio

import pytest

from stream_dedup.dedup import GAP, NEW, OOO, Dedup
from stream_dedup.models import Event


def ev(i: str, key: str, seq: int) -> Event:
    return Event(i, key, seq, {})


@pytest.fixture
def dd(redis, prefix):
    return Dedup(redis, prefix=prefix, window_ms=60_000, max_gap_track=5)


async def test_first_then_duplicate(dd):
    assert (await dd.check_one(ev("a", "k", 0), 0, 1)).status == NEW
    v = await dd.check_one(ev("a", "k", 0), 0, 2)
    assert v.is_duplicate and not v.replayed


async def test_same_coordinates_is_a_replay_not_a_duplicate(dd):
    await dd.check_one(ev("a", "k", 0), 0, 1)
    v = await dd.check_one(ev("a", "k", 0), 0, 1)
    assert v.status == NEW and v.replayed


async def test_replay_keeps_original_status(dd):
    await dd.check_one(ev("a", "k", 0), 0, 1)
    await dd.check_one(ev("b", "k", 5), 0, 2)
    v = await dd.check_one(ev("b", "k", 5), 0, 2)
    assert v.status == GAP and v.replayed


async def test_gap_detected_and_recorded(dd):
    await dd.check_one(ev("a", "k", 0), 0, 1)
    v = await dd.check_one(ev("b", "k", 3), 0, 2)
    assert v.status == GAP
    assert await dd.gaps("k") == [1, 2]


async def test_out_of_order_fills_gap(dd, redis, prefix):
    await dd.check_one(ev("a", "k", 0), 0, 1)
    await dd.check_one(ev("c", "k", 3), 0, 2)
    v = await dd.check_one(ev("b", "k", 1), 0, 3)
    assert v.status == OOO
    assert await dd.gaps("k") == [2]
    await dd.check_one(ev("b2", "k", 2), 0, 4)
    assert await dd.gaps("k") == []
    assert await redis.scard(f"{prefix}gi:0") == 0


async def test_gap_tracking_is_capped(dd, redis, prefix):
    await dd.check_one(ev("a", "k", 0), 0, 1)
    await dd.check_one(ev("b", "k", 100), 0, 2)
    assert len(await dd.gaps("k")) == 5
    assert int(await redis.hget(f"{prefix}s:k", "untracked")) == 94


async def test_keys_are_independent(dd):
    assert (await dd.check_one(ev("a", "k1", 0), 0, 1)).status == NEW
    assert (await dd.check_one(ev("b", "k2", 7), 0, 2)).status == NEW
    assert (await dd.check_one(ev("c", "k2", 8), 0, 3)).status == NEW


async def test_batch_sees_its_own_earlier_updates(dd):
    batch = [(ev("a", "k", 0), 0, 1), (ev("a", "k", 0), 0, 2), (ev("b", "k", 2), 0, 3)]
    out = await dd.check(batch)
    assert [v.status for v in out] == [NEW, "dup", GAP]


async def test_window_expires(redis, prefix):
    dd = Dedup(redis, prefix=prefix, window_ms=150)
    await dd.check_one(ev("a", "k", 0), 0, 1)
    await asyncio.sleep(0.3)
    assert (await dd.check_one(ev("a", "k", 1), 0, 2)).status != "dup"


async def test_window_slides_on_duplicates(redis, prefix):
    dd = Dedup(redis, prefix=prefix, window_ms=400)
    await dd.check_one(ev("a", "k", 0), 0, 1)
    for off in range(2, 6):
        await asyncio.sleep(0.2)
        assert (await dd.check_one(ev("a", "k", 0), 0, off)).is_duplicate
    # 0.8s since the first sighting, longer than one window, still suppressed.


async def test_script_reloads_after_flush(dd, redis):
    await dd.load()
    await redis.script_flush()
    assert (await dd.check_one(ev("z", "kz", 0), 0, 1)).status == NEW


async def test_concurrent_same_id_exactly_one_wins(dd):
    results = await asyncio.gather(
        *(dd.check_one(ev("same", "k", 0), 0, i) for i in range(50))
    )
    assert sum(1 for v in results if not v.is_duplicate) == 1
