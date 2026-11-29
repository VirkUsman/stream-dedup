from __future__ import annotations

import asyncio

from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import TopicAlreadyExistsError

from .config import Settings


async def ensure_topics(settings: Settings, timeout: float = 30) -> None:
    """Create the three topics and wait until the broker serves metadata for all of them.

    create_topics can return before the new topic is visible to producers, and the first
    send then fails with UnknownTopicOrPartition.
    """
    names = (settings.input_topic, settings.output_topic, settings.dlq_topic)
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_brokers)
    await admin.start()
    try:
        for name in names:
            try:
                resp = await admin.create_topics(
                    [NewTopic(name, num_partitions=settings.partitions, replication_factor=1)]
                )
            except TopicAlreadyExistsError:
                continue
            for topic, code, message in resp.topic_errors:
                if code not in (0, 36):  # 36 = already exists
                    raise RuntimeError(f"could not create {topic}: {code} {message}")
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while True:
            described = await admin.describe_topics(list(names))
            if all(
                t.get("error_code") == 0 and len(t["partitions"]) == settings.partitions
                for t in described
            ):
                return
            if loop.time() > deadline:
                raise TimeoutError(f"topics not ready: {names}")
            await asyncio.sleep(0.2)
    finally:
        await admin.close()
