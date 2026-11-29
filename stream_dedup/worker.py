"""The consumer loop.

One batch is one Kafka transaction:

    poll -> decode/handle -> Lua dedup -> send output + DLQ -> send offsets -> commit

Offsets are committed by the same transaction that publishes the output, so a crash at any
point either leaves all of it visible or none of it. See README, "Delivery guarantee".
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
from dataclasses import dataclass
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord, TopicPartition
from prometheus_client import start_http_server
from redis.asyncio import Redis

from .config import Settings
from .dedup import DUP, Dedup
from .handler import HandlerError, handle
from .metrics import WorkerMetrics
from .models import Event, PoisonError, decode
from .topics import ensure_topics

log = logging.getLogger("stream_dedup.worker")


@dataclass
class Item:
    record: ConsumerRecord
    event: Event | None = None
    out: dict[str, Any] | None = None
    dlq_reason: str | None = None
    dlq_error: str | None = None


def _hdr(**kw: object) -> list[tuple[str, bytes]]:
    return [(k.replace("_", "-"), str(v).encode()) for k, v in kw.items()]


class Worker:
    def __init__(self, settings: Settings, metrics: WorkerMetrics | None = None) -> None:
        self.s = settings
        self.metrics = metrics or WorkerMetrics()
        self.redis = Redis.from_url(settings.redis_url)
        self.dedup = Dedup(
            self.redis,
            prefix=settings.key_prefix,
            window_ms=settings.window_ms,
            seq_ttl_ms=settings.seq_ttl_ms,
            max_gap_track=settings.max_gap_track,
        )
        self.consumer: AIOKafkaConsumer | None = None
        self.producer: AIOKafkaProducer | None = None
        self.stopping = asyncio.Event()
        self.batch_no = 0

    async def start(self) -> None:
        await ensure_topics(self.s)
        await self.dedup.load()
        self.producer = AIOKafkaProducer(
            bootstrap_servers=self.s.kafka_brokers,
            transactional_id=f"{self.s.group_id}-{self.s.worker_id}",
            linger_ms=5,
        )
        # Starting a producer with this transactional id fences any older instance and
        # aborts a transaction it left open, which is how a killed worker is cleaned up.
        await self.producer.start()
        self.consumer = AIOKafkaConsumer(
            self.s.input_topic,
            bootstrap_servers=self.s.kafka_brokers,
            group_id=self.s.group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            isolation_level="read_committed",
            max_poll_records=self.s.batch_size,
        )
        await self.consumer.start()

    async def stop(self) -> None:
        if self.consumer:
            await self.consumer.stop()
        if self.producer:
            await self.producer.stop()
        await self.redis.aclose()

    async def run(self) -> None:
        assert self.consumer
        while not self.stopping.is_set():
            batches = await self.consumer.getmany(
                timeout_ms=self.s.batch_wait_ms, max_records=self.s.batch_size
            )
            records = [r for rs in batches.values() for r in rs]
            if not records:
                continue
            try:
                await self.process_batch(records)
            except Exception:
                log.exception("batch failed, rewinding to the last committed offsets")
                await self._rewind(records)
                await asyncio.sleep(1)

    async def _rewind(self, records: list[ConsumerRecord]) -> None:
        assert self.consumer
        first: dict[TopicPartition, int] = {}
        for r in records:
            tp = TopicPartition(r.topic, r.partition)
            first[tp] = min(first.get(tp, r.offset), r.offset)
        for tp, off in first.items():
            self.consumer.seek(tp, off)

    async def process_batch(self, records: list[ConsumerRecord]) -> None:
        assert self.producer and self.consumer
        t0 = asyncio.get_running_loop().time()
        self.batch_no += 1
        items = [self._prepare(r) for r in records]

        live = [i for i in items if i.dlq_reason is None]
        verdicts = await self.dedup.check(
            [(i.event, i.record.partition, i.record.offset) for i in live]  # type: ignore[misc]
        )

        counts: dict[str, int] = {}
        async with self.producer.transaction():
            for i, v in zip(live, verdicts, strict=True):
                counts[v.status] = counts.get(v.status, 0) + 1
                if v.status == DUP:
                    continue
                if self.s.process_delay_ms:
                    await asyncio.sleep(self.s.process_delay_ms / 1000)
                r = i.record
                await self.producer.send(
                    self.s.output_topic,
                    value=_dumps(i.out),
                    key=r.key,
                    headers=_hdr(
                        x_dedup_status=v.status,
                        x_dedup_replayed=int(v.replayed),
                        x_source=f"{r.topic}:{r.partition}:{r.offset}",
                    ),
                )
            for i in items:
                if i.dlq_reason is None:
                    continue
                r = i.record
                counts["dlq"] = counts.get("dlq", 0) + 1
                self.metrics.dlq.labels(i.dlq_reason).inc()
                await self.producer.send(
                    self.s.dlq_topic,
                    value=r.value if r.value is not None else b"",
                    key=r.key,
                    headers=_hdr(
                        x_dlq_reason=i.dlq_reason,
                        x_dlq_error=(i.dlq_error or "")[:500],
                        x_source_topic=r.topic,
                        x_source_partition=r.partition,
                        x_source_offset=r.offset,
                    ),
                )
            offsets: dict[TopicPartition, int] = {}
            for r in records:
                tp = TopicPartition(r.topic, r.partition)
                offsets[tp] = max(offsets.get(tp, 0), r.offset + 1)
            await self.producer.send_offsets_to_transaction(offsets, self.s.group_id)
            if self.s.fault_crash_batch and self.batch_no == self.s.fault_crash_batch:
                log.error("fault injection: dying with Redis written and commit not sent")
                os._exit(137)
        for name, n in counts.items():
            self.metrics.events.labels(name).inc(n)
        self.metrics.batches.inc()
        self.metrics.batch_seconds.observe(asyncio.get_running_loop().time() - t0)
        await self._update_lag()
        await self._bump_stats(counts)

    def _prepare(self, r: ConsumerRecord) -> Item:
        item = Item(record=r)
        try:
            item.event = decode(r.value)
            item.out = handle(item.event)
        except PoisonError as exc:
            item.dlq_reason, item.dlq_error = "poison", str(exc)
        except HandlerError as exc:
            item.dlq_reason, item.dlq_error = "handler_error", str(exc)
        return item

    async def _update_lag(self) -> None:
        assert self.consumer
        for tp in self.consumer.assignment():
            hw = self.consumer.highwater(tp)
            if hw is not None:
                pos = await self.consumer.position(tp)
                self.metrics.lag.labels(str(tp.partition)).set(max(hw - pos, 0))

    async def _bump_stats(self, counts: dict[str, int]) -> None:
        try:
            pipe = self.redis.pipeline(transaction=False)
            for name, n in counts.items():
                pipe.hincrby(f"{self.s.key_prefix}stats", name, n)
            await pipe.execute()
        except Exception:  # stats are advisory, never fail a committed batch over them
            log.warning("could not update stats counters", exc_info=True)


def _dumps(doc: dict[str, Any] | None) -> bytes:
    return json.dumps(doc, separators=(",", ":")).encode()


async def amain() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    settings = Settings.from_env()
    worker = Worker(settings)
    if settings.metrics_port:
        start_http_server(settings.metrics_port, registry=worker.metrics.registry)
    await worker.start()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, worker.stopping.set)
    log.info("worker %s consuming %s", settings.worker_id, settings.input_topic)
    try:
        await worker.run()
    finally:
        await worker.stop()


def main() -> None:
    asyncio.run(amain())


if __name__ == "__main__":
    main()
