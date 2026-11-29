from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram


class WorkerMetrics:
    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or CollectorRegistry()
        self.events = Counter(
            "dedup_events_total",
            "Events by outcome",
            ["outcome"],
            registry=self.registry,
        )
        self.dlq = Counter(
            "dedup_dlq_total",
            "Events sent to the dead-letter topic",
            ["reason"],
            registry=self.registry,
        )
        self.batches = Counter(
            "dedup_batches_total", "Committed transactions", registry=self.registry
        )
        self.batch_seconds = Histogram(
            "dedup_batch_seconds",
            "Wall time of one batch from poll to commit",
            buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
            registry=self.registry,
        )
        self.lag = Gauge(
            "dedup_consumer_lag",
            "Records behind the log end",
            ["partition"],
            registry=self.registry,
        )
