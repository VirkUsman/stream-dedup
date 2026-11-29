from __future__ import annotations

import asyncio

from aiokafka import AIOKafkaConsumer


async def stop_consumer(c: AIOKafkaConsumer) -> None:
    # An assign()-only consumer re-raises the cancellation of its own background task
    # from stop() on this aiokafka version, which would turn a clean read into an error.
    try:
        await c.stop()
    except asyncio.CancelledError:
        pass
