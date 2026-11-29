"""Python side of the Lua dedup script."""

from __future__ import annotations

import time
from dataclasses import dataclass
from importlib import resources

from redis.asyncio import Redis
from redis.exceptions import NoScriptError

from .models import Event

NEW, GAP, OOO, DUP = "new", "gap", "ooo", "dup"


@dataclass(frozen=True)
class Verdict:
    status: str
    replayed: bool

    @property
    def is_duplicate(self) -> bool:
        return self.status == DUP


class Dedup:
    def __init__(
        self,
        redis: Redis,
        *,
        prefix: str = "sd:",
        window_ms: int = 300_000,
        seq_ttl_ms: int = 86_400_000,
        max_gap_track: int = 1000,
    ) -> None:
        self.redis = redis
        self.prefix = prefix
        self.window_ms = window_ms
        self.seq_ttl_ms = seq_ttl_ms
        self.max_gap_track = max_gap_track
        self._source = resources.files("stream_dedup").joinpath("dedup.lua").read_text()
        self._sha: str | None = None

    async def load(self) -> None:
        self._sha = await self.redis.script_load(self._source)

    def _args(self, e: Event, partition: int, offset: int, now_ms: int) -> list[str | int]:
        p = self.prefix
        return [
            f"{p}d:{e.id}",
            f"{p}s:{e.key}",
            f"{p}g:{e.key}",
            f"{p}gi:{partition}",
            self.window_ms,
            e.seq,
            partition,
            offset,
            now_ms,
            self.seq_ttl_ms,
            self.max_gap_track,
            e.key,
        ]

    async def check(self, events: list[tuple[Event, int, int]]) -> list[Verdict]:
        """Run the script for each (event, partition, offset), in order, in one round trip.

        Order matters: two events of the same key in one batch must see each other's
        sequence updates, and a pipeline sends them to Redis in the order queued.
        """
        if not events:
            return []
        if self._sha is None:
            await self.load()
        assert self._sha is not None
        now_ms = int(time.time() * 1000)
        for attempt in range(2):
            pipe = self.redis.pipeline(transaction=False)
            for e, partition, offset in events:
                pipe.evalsha(self._sha, 4, *self._args(e, partition, offset, now_ms))
            try:
                raw = await pipe.execute()
            except NoScriptError:
                if attempt == 1:
                    raise
                await self.load()
                continue
            return [Verdict(text(r[0]), bool(r[1])) for r in raw]
        raise AssertionError("unreachable")

    async def check_one(self, e: Event, partition: int = 0, offset: int = 0) -> Verdict:
        return (await self.check([(e, partition, offset)]))[0]

    async def gaps(self, key: str) -> list[int]:
        raw = await self.redis.hkeys(f"{self.prefix}g:{key}")
        return sorted(int(text(k)) for k in raw)


def text(v: bytes | str) -> str:
    return v.decode() if isinstance(v, bytes) else v
