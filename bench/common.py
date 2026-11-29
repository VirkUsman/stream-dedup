from __future__ import annotations

import os
import random

from stream_dedup.models import Event

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:56442/0")
KAFKA_BROKERS = os.environ.get("KAFKA_BROKERS", "localhost:59442")


def make_events(n: int, keys: int, dup_ratio: float, seed: int = 1) -> list[Event]:
    """n unique events with dense per-key sequences, plus dup_ratio * n repeats mixed in."""
    rng = random.Random(seed)
    unique = [Event(f"id{i}", f"key{i % keys}", i // keys, {"i": i}) for i in range(n)]
    repeats = [rng.choice(unique) for _ in range(int(n * dup_ratio))]
    out = unique + repeats
    # Keep first sightings in order, spread the repeats after them, so sequences stay dense.
    tail = out[n:]
    rng.shuffle(tail)
    return unique + tail
