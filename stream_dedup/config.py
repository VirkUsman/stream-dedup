"""Settings, read from environment variables so the same image runs anywhere."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


@dataclass(frozen=True)
class Settings:
    kafka_brokers: str = "localhost:59442"
    redis_url: str = "redis://localhost:56442/0"
    input_topic: str = "events.in"
    output_topic: str = "events.out"
    dlq_topic: str = "events.dlq"
    group_id: str = "stream-dedup"
    # Transactional ids must be stable per worker instance so a restarted worker
    # fences the one it replaces and aborts its open transaction.
    worker_id: str = "worker-0"
    key_prefix: str = "sd:"
    # How long an event id is remembered. Each duplicate sighting slides it forward.
    window_ms: int = 300_000
    # How long per-key sequence state and gap records are kept.
    seq_ttl_ms: int = 86_400_000
    max_gap_track: int = 1000
    partitions: int = 3
    batch_size: int = 200
    batch_wait_ms: int = 100
    # Test hooks. Zero means off.
    process_delay_ms: int = 0
    fault_crash_batch: int = 0
    metrics_port: int = 0

    @classmethod
    def from_env(cls) -> Settings:
        d = cls()
        e = os.environ
        return cls(
            kafka_brokers=e.get("KAFKA_BROKERS", d.kafka_brokers),
            redis_url=e.get("REDIS_URL", d.redis_url),
            input_topic=e.get("INPUT_TOPIC", d.input_topic),
            output_topic=e.get("OUTPUT_TOPIC", d.output_topic),
            dlq_topic=e.get("DLQ_TOPIC", d.dlq_topic),
            group_id=e.get("GROUP_ID", d.group_id),
            worker_id=e.get("WORKER_ID", d.worker_id),
            key_prefix=e.get("KEY_PREFIX", d.key_prefix),
            window_ms=_int("WINDOW_MS", d.window_ms),
            seq_ttl_ms=_int("SEQ_TTL_MS", d.seq_ttl_ms),
            max_gap_track=_int("MAX_GAP_TRACK", d.max_gap_track),
            partitions=_int("PARTITIONS", d.partitions),
            batch_size=_int("BATCH_SIZE", d.batch_size),
            batch_wait_ms=_int("BATCH_WAIT_MS", d.batch_wait_ms),
            process_delay_ms=_int("PROCESS_DELAY_MS", d.process_delay_ms),
            fault_crash_batch=_int("FAULT_CRASH_BATCH", d.fault_crash_batch),
            metrics_port=_int("METRICS_PORT", d.metrics_port),
        )
