"""HTTP surface: DLQ list, inspect and replay, gap reports, health and Prometheus metrics."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, Any

from aiokafka import AIOKafkaProducer
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    generate_latest,
)
from pydantic import BaseModel, Field
from redis.asyncio import Redis

from .config import Settings
from .dedup import Dedup, text
from .dlq import AlreadyReplayed, DlqItem, DlqStore, NotFound


class ReplayBody(BaseModel):
    value: dict[str, Any] | None = Field(
        default=None, description="Replace the event body, e.g. to fix a poison event"
    )


class Ref(BaseModel):
    partition: int = Field(ge=0)
    offset: int = Field(ge=0)


class BulkReplay(BaseModel):
    items: list[Ref] = Field(min_length=1, max_length=500)
    force: bool = False


class BulkResult(BaseModel):
    replayed: list[Ref]
    skipped_already_replayed: list[Ref]
    not_found: list[Ref]


class GapKey(BaseModel):
    key: str
    missing: list[int]
    missing_shown: int
    untracked: int
    max_seq: int | None


class GapReport(BaseModel):
    partitions: dict[int, list[str]]
    keys_with_gaps: int


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    registry = CollectorRegistry()
    replays = Counter(
        "dlq_replays_total", "Replay requests by result", ["result"], registry=registry
    )
    stats_gauge = Gauge(
        "dedup_stats_events",
        "Events by outcome as counted by workers",
        ["outcome"],
        registry=registry,
    )
    gap_gauge = Gauge("dedup_keys_with_gaps", "Keys with at least one open gap", registry=registry)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        redis = Redis.from_url(settings.redis_url)
        producer = AIOKafkaProducer(
            bootstrap_servers=settings.kafka_brokers, enable_idempotence=True
        )
        await producer.start()
        app.state.redis = redis
        app.state.producer = producer
        app.state.store = DlqStore(settings, redis, producer)
        app.state.dedup = Dedup(redis, prefix=settings.key_prefix)
        try:
            yield
        finally:
            await producer.stop()
            await redis.aclose()

    app = FastAPI(title="stream-dedup", version="0.1.0", lifespan=lifespan)

    def store(request: Request) -> DlqStore:
        return request.app.state.store  # type: ignore[no-any-return]

    Store = Annotated[DlqStore, Depends(store)]

    @app.get("/health")
    async def health(request: Request, response: Response) -> dict[str, str]:
        out = {"redis": "ok", "kafka": "ok"}
        try:
            await request.app.state.redis.ping()
        except Exception as exc:
            out["redis"] = f"error: {type(exc).__name__}"
        try:
            await request.app.state.producer.client.force_metadata_update()
        except Exception as exc:
            out["kafka"] = f"error: {type(exc).__name__}"
        if any(v != "ok" for v in out.values()):
            response.status_code = 503
        return out

    async def _stats(request: Request) -> dict[str, int]:
        raw = await request.app.state.redis.hgetall(f"{settings.key_prefix}stats")
        return {k.decode(): int(v) for k, v in raw.items()}

    @app.get("/stats")
    async def stats(request: Request) -> dict[str, int]:
        return await _stats(request)

    async def _gap_index(request: Request) -> dict[int, list[str]]:
        redis: Redis = request.app.state.redis
        out: dict[int, list[str]] = {}
        async for k in redis.scan_iter(match=f"{settings.key_prefix}gi:*", count=500):
            part = int(text(k).rsplit(":", 1)[1])
            members = sorted(text(m) for m in await redis.smembers(k))
            if members:
                out[part] = members
        return dict(sorted(out.items()))

    @app.get("/metrics")
    async def metrics(request: Request) -> Response:
        for name, n in (await _stats(request)).items():
            stats_gauge.labels(name).set(n)
        gap_gauge.set(sum(len(v) for v in (await _gap_index(request)).values()))
        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)

    @app.get("/dlq", response_model=list[DlqItem])
    async def list_dlq(
        s: Store,
        partition: int | None = Query(default=None, ge=0),
        offset: int = Query(default=0, ge=0),
        limit: int = Query(default=50, ge=1, le=500),
    ) -> list[DlqItem]:
        return await s.list(partition, offset, limit)

    @app.get("/dlq/{partition}/{offset}", response_model=DlqItem)
    async def inspect(partition: int, offset: int, s: Store) -> DlqItem:
        try:
            return await s.get(partition, offset)
        except NotFound as exc:
            raise HTTPException(404, str(exc)) from exc

    @app.post("/dlq/{partition}/{offset}/replay", response_model=DlqItem)
    async def replay_one(
        partition: int, offset: int, s: Store, body: ReplayBody | None = None, force: bool = False
    ) -> DlqItem:
        try:
            item = await s.replay(
                partition, offset, force=force, value=body.value if body else None
            )
        except NotFound as exc:
            replays.labels("not_found").inc()
            raise HTTPException(404, str(exc)) from exc
        except AlreadyReplayed as exc:
            replays.labels("conflict").inc()
            raise HTTPException(409, str(exc)) from exc
        replays.labels("ok").inc()
        return item

    @app.post("/dlq/replay", response_model=BulkResult)
    async def replay_bulk(body: BulkReplay, s: Store) -> BulkResult:
        res = BulkResult(replayed=[], skipped_already_replayed=[], not_found=[])
        for ref in body.items:
            try:
                await s.replay(ref.partition, ref.offset, force=body.force)
                res.replayed.append(ref)
                replays.labels("ok").inc()
            except AlreadyReplayed:
                res.skipped_already_replayed.append(ref)
                replays.labels("conflict").inc()
            except NotFound:
                res.not_found.append(ref)
                replays.labels("not_found").inc()
        return res

    @app.get("/gaps", response_model=GapReport)
    async def gaps(request: Request) -> GapReport:
        idx = await _gap_index(request)
        return GapReport(partitions=idx, keys_with_gaps=sum(len(v) for v in idx.values()))

    @app.get("/gaps/{key}", response_model=GapKey)
    async def gaps_for_key(
        key: str, request: Request, limit: int = Query(default=200, ge=1, le=5000)
    ) -> GapKey:
        redis: Redis = request.app.state.redis
        missing = await request.app.state.dedup.gaps(key)
        state = await redis.hgetall(f"{settings.key_prefix}s:{key}")
        if not state:
            raise HTTPException(404, f"no sequence state for key {key!r}")
        st = {text(k): int(v) for k, v in state.items()}
        return GapKey(
            key=key,
            missing=missing[:limit],
            missing_shown=min(len(missing), limit),
            untracked=st.get("untracked", 0),
            max_seq=st.get("max"),
        )

    return app
