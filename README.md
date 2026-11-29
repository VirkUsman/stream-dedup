# stream-dedup

A Kafka consumer that removes duplicate events with Redis, notices out-of-order arrivals and
sequence gaps, and parks poison or failing events on a dead-letter topic. A small FastAPI service
lists, inspects and replays that dead-letter topic and reports gaps. Python 3.12, aiokafka,
redis-py, Redpanda for the broker in compose and CI.

## How an event moves

```
events.in --> decode + handle --> Lua dedup (Redis) --> events.out
                  |  fail                                   (same Kafka transaction)
                  +--------------------------------------> events.dlq
```

Events are JSON: `{"id": "...", "key": "...", "seq": 12, "payload": {...}}`. `id` is the identity
used for deduplication. `key` plus `seq` give a per-key sequence used to find gaps.

One poll is one batch, and one batch is one Kafka transaction: output records, dead-letter
records and the consumer offsets are committed together (`send_offsets_to_transaction`).

### The Lua script (`stream_dedup/dedup.lua`)

One `EVALSHA` per event, pipelined per batch, atomic in Redis:

- `d:<id>` holds `partition:offset:status` with a TTL equal to the window. If it exists, the event is
  a duplicate. Each duplicate sighting pushes the TTL forward, so the window slides: an id that keeps
  being retried stays suppressed for as long as the retries keep coming.
- `s:<key>` keeps the highest sequence seen. A sequence above `max + 1` is a gap, and the missing
  numbers go into `g:<key>` and the per-partition index `gi:<partition>`. A sequence at or below `max`
  is out of order, and if it was one of the missing numbers it closes that gap.
- Gap tracking is capped per jump (`MAX_GAP_TRACK`, default 1000). Beyond that only a counter
  (`untracked`) grows, so one corrupt sequence number cannot fill Redis.

Statuses: `new`, `gap`, `ooo` (out of order), `dup`. Duplicates are dropped and counted, everything
else is emitted with an `x-dedup-status` header.

### Delivery guarantee

Read this before relying on it.

- **Output topic, read by a `read_committed` consumer: each non-duplicate event appears exactly once**,
  across worker crashes and restarts, provided Redis keeps its data.
- Why it holds. The worker writes Redis state first, then sends output inside a Kafka transaction, then
  commits offsets in that same transaction. A crash before the commit aborts the transaction: the
  output is invisible and the offsets did not move. On restart the same records are read again.
  Their Redis entries already exist, but they were written by this exact `(partition, offset)`, and the
  script treats a match as a replay and emits it again instead of dropping it as a duplicate. Without
  that rule a crash between the Redis write and the commit would lose events. Removing it makes
  `test_crash_after_redis_write_before_commit` fail (checked by hand).
- A restarted worker uses the same `transactional.id`, which fences the old instance and aborts any
  transaction it left open. Give every worker in a group its own `WORKER_ID`.
- **Not covered.** If Redis loses data (flush, failover with a stale replica, AOF gap), duplicates
  inside the window can pass. A `read_uncommitted` reader of the output topic sees aborted records.
  Input duplicates older than the window are not recognised. Counters behind `/stats` are advisory and
  can miss a batch if the process dies right after commit.
- Events that fail the handler or cannot be decoded are written to the dead-letter topic in the same
  transaction, and they do not touch dedup state, so replaying one is a first delivery.

## Run it

```
make up                      # Redis on 56442, Redpanda Kafka on 59442, admin on 59443
uv sync
uv run python -m stream_dedup.worker
uv run uvicorn stream_dedup.api:create_app --factory --port 8000
make down
```

Settings are environment variables (`stream_dedup/config.py`): `KAFKA_BROKERS`, `REDIS_URL`,
`INPUT_TOPIC`, `OUTPUT_TOPIC`, `DLQ_TOPIC`, `GROUP_ID`, `WORKER_ID`, `WINDOW_MS`, `BATCH_SIZE`,
`METRICS_PORT` (worker Prometheus endpoint, off when 0) and others. `PROCESS_DELAY_MS` and
`FAULT_CRASH_BATCH` exist only for the chaos tests.

### Replay service

| Endpoint | What it does |
|---|---|
| `GET /dlq?partition=&offset=&limit=` | list dead-letter events, with reason, error, source coordinates and replay state |
| `GET /dlq/{partition}/{offset}` | inspect one, with the raw text and parsed JSON |
| `POST /dlq/{partition}/{offset}/replay` | publish it back to the input topic; optional body `{"value": {...}}` replaces the event so a poison event can be repaired; 409 if already replayed unless `?force=true` |
| `POST /dlq/replay` | bulk replay, reports replayed, skipped and not-found |
| `GET /gaps`, `GET /gaps/{key}` | keys with open gaps per partition; missing sequence numbers for one key |
| `GET /stats`, `GET /health`, `GET /metrics` | worker counters, Redis and Kafka reachability, Prometheus text |

A replay writes `x-replayed-from` and records the replay in a Redis hash. A failed event that is
replayed unchanged will fail again and return to the dead-letter topic with a new offset.

## Tests

`uv run pytest` ran 39 tests, all passing (M, pytest's own count, 62 s, against the compose stack).
They use the real Redis and Redpanda, no mocks.

- Lua script: new, duplicate, replay, gap, gap fill, gap cap, sliding window, expiry, script reload
  after `SCRIPT FLUSH`, 50 concurrent sightings of one id (exactly one wins).
- Worker end to end: dedup, DLQ routing, offsets committed with output, metrics by outcome.
- API: list, inspect, replay, double-replay conflict, bulk, gap report, and replaying a failed event
  closing its gap.
- Chaos (`-m chaos`, the worker is a separate process): a burst where every event is sent six times;
  shuffled duplicates, after which no gap may remain; `SIGKILL` in the middle of a batch's open
  transaction, then restart; a crash after the Redis write and before the commit; a pause with
  2,000 events of lag and recovery. Each one asserts the exact set of output ids, not a lower bound.

## Benchmarks

All numbers are from this machine (Apple Silicon Mac, Docker through Colima, Redis 7.4.12, Redpanda
v24.3.7 with `--smp 1 --memory 512M`), one run each unless stated. Other work was running on the
machine, so treat them as indicative.

| What | Command | Result |
|---|---|---|
| Dedup path, pipelined Lua, batch 500, 30% duplicates | `uv run python -m bench.dedup_throughput` | median of 3 runs: **47,673 events/s** (49,099 / 47,673 / 47,043; 260,000 events per run) |
| Whole worker, Kafka in and out with transactions | `uv run python -m bench.e2e_throughput --events 100000` | **22,404 records/s** (130,000 records in 5.8 s, 100,000 emitted) |
| Redis memory, 1,000 keys, 1M ids | `uv run python -m bench.memory --events 1000000` | **112.9 MB per million events** (113 bytes each, 1,001,000 Redis keys) |
| Redis memory, a distinct key for every event | same command | **225.6 MB per million events** (2,000,000 Redis keys) |

Memory is `used_memory` from `INFO memory` before and after loading, with a one hour TTL so nothing
expires during the load. Most of the cost is the `d:<id>` string, so a shorter id is a smaller bill.
The end-to-end figure is bounded by the transaction commit per batch; a larger `BATCH_SIZE` raises it.
I did not benchmark more than one worker or more than 2 partitions.

## Limits

- Single Redis node. Keys are not hash-tagged, so Redis Cluster would need the Lua script's keys
  grouped per event key first.
- The handler is a stub (`handler.py`) that passes events through and fails when `payload.fail` is true.
- Gap detection assumes a dense sequence starting at the first one seen for a key.
- Replay publishes to the input topic and marks the ledger afterwards. A crash between the two can
  replay twice, which dedup then absorbs.
- Redpanda at 512M refuses new partitions after a few dozen, so tests delete their topics.
- Not run: a multi-broker cluster, consumer-group rebalances under load, Redis failover.

## License

MIT
