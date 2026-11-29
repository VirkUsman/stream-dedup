"""Event schema and the decode step that decides what counts as poison."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any


class PoisonError(Exception):
    """The bytes cannot be turned into an Event, so retrying will never help."""


@dataclass(frozen=True)
class Event:
    id: str
    key: str
    seq: int
    payload: dict[str, Any]

    def to_json(self) -> bytes:
        return json.dumps(
            {"id": self.id, "key": self.key, "seq": self.seq, "payload": self.payload},
            separators=(",", ":"),
        ).encode()


def decode(raw: bytes | None) -> Event:
    if raw is None:
        raise PoisonError("empty value")
    try:
        doc = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PoisonError(f"invalid json: {exc}") from exc
    if not isinstance(doc, dict):
        raise PoisonError("event is not a json object")
    event_id, key, seq = doc.get("id"), doc.get("key"), doc.get("seq")
    if not isinstance(event_id, str) or not event_id:
        raise PoisonError("missing or non-string id")
    if not isinstance(key, str) or not key:
        raise PoisonError("missing or non-string key")
    if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
        raise PoisonError("seq must be a non-negative integer")
    payload = doc.get("payload", {})
    if not isinstance(payload, dict):
        raise PoisonError("payload must be an object")
    return Event(event_id, key, seq, payload)
