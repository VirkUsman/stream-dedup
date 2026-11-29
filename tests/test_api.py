import asyncio
import json
from contextlib import asynccontextmanager

import httpx

from stream_dedup.api import create_app
from stream_dedup.worker import Worker

from .kafka_util import produce, read_all, settings_for


@asynccontextmanager
async def stack(settings):
    w = Worker(settings)
    await w.start()
    task = asyncio.create_task(w.run())
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
            try:
                yield client
            finally:
                w.stopping.set()
                await asyncio.wait_for(task, 20)
                await w.stop()


def e(i, key, seq, **payload):
    return {"id": i, "key": key, "seq": seq, "payload": payload}


async def test_health_and_metrics(prefix):
    s = settings_for(prefix)
    async with stack(s) as c:
        r = await c.get("/health")
        assert r.status_code == 200 and r.json() == {"redis": "ok", "kafka": "ok"}
        m = await c.get("/metrics")
        assert m.status_code == 200 and "dedup_keys_with_gaps" in m.text


async def test_list_inspect_and_replay_dlq(prefix):
    s = settings_for(prefix)
    async with stack(s) as c:
        await produce(s, [e("ok1", "k", 0), e("bad1", "k2", 0, fail=True, reason="x"), b"junk{"])
        await read_all(s, s.output_topic, expect=1)
        items = []
        for _ in range(40):
            items = (await c.get("/dlq")).json()
            if len(items) == 2:
                break
            await asyncio.sleep(0.25)
        assert sorted(i["reason"] for i in items) == ["handler_error", "poison"]
        poison = next(i for i in items if i["reason"] == "poison")
        assert poison["value_text"] == "junk{" and poison["value_json"] is None
        assert poison["replayed"] is False

        one = (await c.get(f"/dlq/{poison['partition']}/{poison['offset']}")).json()
        assert one["offset"] == poison["offset"]
        assert (await c.get("/dlq/0/9999")).status_code == 404

        # Replay the poison event with a repaired body: it must come out of the worker.
        fixed = e("fixed1", "k3", 0)
        r = await c.post(
            f"/dlq/{poison['partition']}/{poison['offset']}/replay", json={"value": fixed}
        )
        assert r.status_code == 200 and r.json()["replayed"] is True
        again = await c.post(f"/dlq/{poison['partition']}/{poison['offset']}/replay")
        assert again.status_code == 409
        forced = await c.post(f"/dlq/{poison['partition']}/{poison['offset']}/replay?force=true")
        assert forced.status_code == 200  # same junk bytes go round again and land back in the DLQ

        out = await read_all(s, s.output_topic, expect=2)
        assert sorted(json.loads(v)["id"] for v, *_ in out) == ["fixed1", "ok1"]


async def test_bulk_replay_reports_each_outcome(prefix):
    s = settings_for(prefix)
    async with stack(s) as c:
        await produce(s, [e("b1", "k", 0, fail=True), e("b2", "k", 1, fail=True)])
        items = []
        for _ in range(40):
            items = (await c.get("/dlq")).json()
            if len(items) == 2:
                break
            await asyncio.sleep(0.25)
        refs = [{"partition": i["partition"], "offset": i["offset"]} for i in items]
        first = await c.post("/dlq/replay", json={"items": refs[:1]})
        assert len(first.json()["replayed"]) == 1
        second = await c.post(
            "/dlq/replay", json={"items": [*refs, {"partition": 0, "offset": 9999}]}
        )
        body = second.json()
        assert len(body["replayed"]) == 1
        assert len(body["skipped_already_replayed"]) == 1
        assert body["not_found"] == [{"partition": 0, "offset": 9999}]


async def test_gap_report_and_stats(prefix):
    s = settings_for(prefix)
    async with stack(s) as c:
        await produce(s, [e("a", "gk", 0), e("b", "gk", 4), e("dup", "gk", 5), e("dup", "gk", 5)])
        await read_all(s, s.output_topic, expect=3)
        rep = (await c.get("/gaps")).json()
        assert rep["keys_with_gaps"] == 1
        assert "gk" in sum(rep["partitions"].values(), [])
        k = (await c.get("/gaps/gk")).json()
        assert k["missing"] == [1, 2, 3] and k["max_seq"] == 5
        assert (await c.get("/gaps/nope")).status_code == 404
        await asyncio.sleep(0.5)
        st = (await c.get("/stats")).json()
        assert st.get("dup") == 1 and st.get("gap") == 1


async def test_replaying_a_failed_event_closes_its_gap(prefix):
    s = settings_for(prefix)
    async with stack(s) as c:
        await produce(s, [e("a", "rk", 0), e("b", "rk", 1, fail=True, reason="x"), e("c", "rk", 2)])
        await read_all(s, s.output_topic, expect=2)
        assert (await c.get("/gaps/rk")).json()["missing"] == [1]
        (item,) = (await c.get("/dlq")).json()
        r = await c.post(
            f"/dlq/{item['partition']}/{item['offset']}/replay", json={"value": e("b", "rk", 1)}
        )
        assert r.status_code == 200
        out = await read_all(s, s.output_topic, expect=3)
        by_id = {json.loads(v)["id"]: h["x-dedup-status"] for v, h, *_ in out}
        assert by_id == {"a": "new", "b": "ooo", "c": "gap"}
        assert (await c.get("/gaps/rk")).json()["missing"] == []
        assert (await c.get("/gaps")).json()["keys_with_gaps"] == 0
