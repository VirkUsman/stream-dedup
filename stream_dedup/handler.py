"""The business step between dedup and output.

Kept deliberately small. It runs BEFORE the dedup script, so an event that fails here is
routed to the dead-letter topic without leaving a mark in Redis, which is what lets a
replay of it through the input topic be treated as a first delivery.
"""

from __future__ import annotations

from typing import Any

from .models import Event


class HandlerError(Exception):
    """Processing failed for a reason that may be fixed later, so the event is parked."""


def handle(event: Event) -> dict[str, Any]:
    if event.payload.get("fail") is True:
        raise HandlerError(str(event.payload.get("reason", "handler refused the event")))
    return {"id": event.id, "key": event.key, "seq": event.seq, "payload": event.payload}
