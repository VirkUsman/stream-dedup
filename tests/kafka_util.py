"""Helpers shared by the integration and chaos tests."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
import sys
import time
from dataclasses import dataclass, replace

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient

from stream_dedup.config import Settings
from stream_dedup.topics import ensure_topics


async def _stop(c: AIOKafkaConsumer) -> None:
    # An assign()-only consumer re-raises the cancellation of its own background task
    # from stop() on this aiokafka version, which would fail the test for no reason.
    try:
        await c.stop()
    except asyncio.CancelledError:
        pass


async def _partitions(settings: Settings, topic: str) -> list[int]:
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_brokers)
    await admin.start()
    try:
        (d,) = await admin.describe_topics([topic])
        return [p["partition"] for p in d["partitions"]]
    finally:
        await admin.close()


async def produce(settings: Settings, docs: list[dict | bytes], *, topic: str | None = None) -> None:
    p = AIOKafkaProducer(bootstrap_servers=settings.kafka_brokers, linger_ms=5)
    await p.start()
    try:
        for d in docs:
            if isinstance(d, dict):
                await p.send(topic or settings.input_topic, json.dumps(d).encode(), key=d["key"].encode())
            else:
                await p.send(topic or settings.input_topic, d, key=b"raw")
        await p.flush()
    finally:
        await p.stop()


async def read_all(settings: Settings, topic: str, *, expect: int | None = None, timeout: float = 30):
    """Read a whole topic with read_committed, returning (value, headers) pairs.

    With `expect`, wait until at least that many records are visible.
    """
    c = AIOKafkaConsumer(
        bootstrap_servers=settings.kafka_brokers,
        isolation_level="read_committed",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    await c.start()
    try:
        parts = await _partitions(settings, topic)
        tps = [TopicPartition(topic, p) for p in parts]
        c.assign(tps)
        await c.seek_to_beginning(*tps)
        out: list = []
        deadline = time.monotonic() + timeout
        while True:
            got = await c.getmany(timeout_ms=500)
            for rs in got.values():
                for r in rs:
                    out.append((r.value, {k: v.decode() for k, v in r.headers}, r.partition, r.offset))
            if expect is None:
                ends = await c.end_offsets(tps)
                positions = [await c.position(tp) for tp in tps]
                if all(pos >= ends[tp] for pos, tp in zip(positions, tps, strict=True)):
                    return out
            elif len(out) >= expect:
                # keep draining briefly to catch surplus records
                await asyncio.sleep(0.5)
                got = await c.getmany(timeout_ms=500)
                for rs in got.values():
                    for r in rs:
                        out.append((r.value, {k: v.decode() for k, v in r.headers}, r.partition, r.offset))
                return out
            if time.monotonic() > deadline:
                return out
    finally:
        await _stop(c)


async def group_lag(settings: Settings) -> int:
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_brokers)
    await admin.start()
    c = AIOKafkaConsumer(bootstrap_servers=settings.kafka_brokers, enable_auto_commit=False)
    await c.start()
    try:
        committed = await admin.list_consumer_group_offsets(settings.group_id)
        parts = await _partitions(settings, settings.input_topic)
        tps = [TopicPartition(settings.input_topic, p) for p in parts]
        ends = await c.end_offsets(tps)
        lag = 0
        for tp in tps:
            meta = committed.get(tp)
            lag += ends[tp] - (meta.offset if meta else 0)
        return lag
    finally:
        await _stop(c)
        await admin.close()


def settings_for(prefix: str, **over) -> Settings:
    base = prefix.rstrip(":")
    return replace(
        Settings.from_env(),
        input_topic=f"{base}.in",
        output_topic=f"{base}.out",
        dlq_topic=f"{base}.dlq",
        group_id=f"g-{base}",
        key_prefix=prefix,
        batch_wait_ms=50,
        **over,
    )


@dataclass
class WorkerProc:
    settings: Settings
    proc: subprocess.Popen | None = None

    def start(self, **env: str) -> None:
        e = {**os.environ}
        for k, v in self.settings.__dict__.items():
            e[k.upper()] = str(v)
        e.update({"KAFKA_BROKERS": self.settings.kafka_brokers, "REDIS_URL": self.settings.redis_url})
        e.update(env)
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "stream_dedup.worker"],
            env=e,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    def kill(self) -> None:
        assert self.proc
        self.proc.send_signal(signal.SIGKILL)
        self.proc.wait()

    def terminate(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()

    def alive(self) -> bool:
        return self.proc is not None and self.proc.poll() is None


async def ensure(settings: Settings) -> None:
    await ensure_topics(settings)


async def await_count(settings: Settings, topic: str, n: int, timeout: float = 60) -> list:
    """Poll until the committed record count reaches n, then read again after a pause so
    that surplus records (the double-emit this suite exists to catch) would show up."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        got = await read_all(settings, topic, expect=None)
        if len(got) >= n:
            break
        await asyncio.sleep(0.5)
    await asyncio.sleep(1.5)
    return await read_all(settings, topic, expect=None)


async def wait_until(predicate, timeout: float = 60, every: float = 0.3) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await predicate():
            return True
        await asyncio.sleep(every)
    return False
