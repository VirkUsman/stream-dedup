"""Reading, inspecting and replaying the dead-letter topic."""

from __future__ import annotations

import json
import time
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from pydantic import BaseModel
from redis.asyncio import Redis

from .config import Settings
from .dedup import text
from .kafka_util import stop_consumer


class DlqItem(BaseModel):
    partition: int
    offset: int
    timestamp_ms: int
    key: str | None
    reason: str
    error: str
    source_topic: str
    source_partition: int
    source_offset: int
    replayed: bool
    replayed_at_ms: int | None = None
    value_text: str
    value_json: Any | None = None


class AlreadyReplayed(Exception):
    pass


class NotFound(Exception):
    pass


class DlqStore:
    def __init__(self, settings: Settings, redis: Redis, producer: AIOKafkaProducer) -> None:
        self.s = settings
        self.redis = redis
        self.producer = producer
        self._ledger = f"{settings.key_prefix}dlq:replayed"

    async def _consumer(
        self, partitions: list[int] | None
    ) -> tuple[AIOKafkaConsumer, list[TopicPartition]]:
        c = AIOKafkaConsumer(
            bootstrap_servers=self.s.kafka_brokers,
            enable_auto_commit=False,
            isolation_level="read_committed",
        )
        await c.start()
        try:
            known = await self.producer.partitions_for(self.s.dlq_topic)
            wanted = sorted(known if partitions is None else known & set(partitions))
            tps = [TopicPartition(self.s.dlq_topic, p) for p in wanted]
            c.assign(tps)
            return c, tps
        except BaseException:
            await stop_consumer(c)
            raise

    async def _replayed(self) -> dict[str, int]:
        raw = await self.redis.hgetall(self._ledger)
        return {text(k): int(v) for k, v in raw.items()}

    def _item(self, r: Any, replayed: dict[str, int]) -> DlqItem:
        h = {k: v.decode(errors="replace") for k, v in r.headers}
        value = r.value or b""
        text = value.decode(errors="replace")
        try:
            parsed = json.loads(value)
        except (UnicodeDecodeError, json.JSONDecodeError):
            parsed = None
        ref = f"{r.partition}:{r.offset}"
        return DlqItem(
            partition=r.partition,
            offset=r.offset,
            timestamp_ms=r.timestamp,
            key=r.key.decode(errors="replace") if r.key else None,
            reason=h.get("x-dlq-reason", "unknown"),
            error=h.get("x-dlq-error", ""),
            source_topic=h.get("x-source-topic", ""),
            source_partition=int(h.get("x-source-partition", -1)),
            source_offset=int(h.get("x-source-offset", -1)),
            replayed=ref in replayed,
            replayed_at_ms=replayed.get(ref),
            value_text=text,
            value_json=parsed,
        )

    async def list(self, partition: int | None, offset: int, limit: int) -> list[DlqItem]:
        c, tps = await self._consumer(None if partition is None else [partition])
        try:
            if not tps:
                return []
            ends = await c.end_offsets(tps)
            for tp in tps:
                c.seek(tp, offset)
            replayed = await self._replayed()
            items: list[DlqItem] = []
            while len(items) < limit:
                got = await c.getmany(timeout_ms=400, max_records=limit - len(items))
                if not got:
                    positions = [await c.position(tp) for tp in tps]
                    if all(p >= ends[tp] for p, tp in zip(positions, tps, strict=True)):
                        break
                    continue
                for recs in got.values():
                    items.extend(self._item(r, replayed) for r in recs)
            items.sort(key=lambda i: (i.partition, i.offset))
            return items[:limit]
        finally:
            await stop_consumer(c)

    async def get(self, partition: int, offset: int) -> DlqItem:
        c, tps = await self._consumer([partition])
        try:
            if not tps:
                raise NotFound(f"no partition {partition}")
            c.seek(tps[0], offset)
            got = await c.getmany(timeout_ms=3000, max_records=1)
            for recs in got.values():
                for r in recs:
                    if r.offset == offset:
                        return self._item(r, await self._replayed())
            raise NotFound(f"no record at {partition}:{offset}")
        finally:
            await stop_consumer(c)

    async def replay(
        self,
        partition: int,
        offset: int,
        *,
        force: bool = False,
        value: dict[str, Any] | None = None,
    ) -> DlqItem:
        item = await self.get(partition, offset)
        if item.replayed and not force:
            raise AlreadyReplayed(f"{partition}:{offset} was replayed at {item.replayed_at_ms}")
        body = (
            json.dumps(value, separators=(",", ":")).encode()
            if value is not None
            else (item.value_text.encode())
        )
        await self.producer.send_and_wait(
            self.s.input_topic,
            value=body,
            key=item.key.encode() if item.key else None,
            headers=[("x-replayed-from", f"{self.s.dlq_topic}:{partition}:{offset}".encode())],
        )
        now = int(time.time() * 1000)
        await self.redis.hset(self._ledger, f"{partition}:{offset}", now)
        item.replayed, item.replayed_at_ms = True, now
        return item
