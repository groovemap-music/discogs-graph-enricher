"""Real RabbitMQ: removed-record marking reads the dead-letter queue, not the work queue."""

from __future__ import annotations

import asyncio
import os

import aio_pika
import pytest
from common import AsyncResilientRabbitMQ

from graphinator import graphinator
from graphinator.queue_names import dead_letter_queue_name, queue_name


pytestmark = pytest.mark.integration


@pytest.mark.asyncio
async def test_queue_depth_reads_the_dead_letter_queue_not_the_work_queue(monkeypatch: pytest.MonkeyPatch) -> None:
    """Real RabbitMQ: a message in the artists .dlq counts for dead_letter=True and not for the work queue."""
    connection = await aio_pika.connect(os.environ["RABBITMQ_URL"])
    try:
        channel = await connection.channel()
        # Names are the real ones; a unique consumer would not match what queue_depth reads.
        work = await channel.declare_queue(queue_name("graphinator", "artists"), durable=True, arguments={"x-queue-type": "quorum"})
        dlq = await channel.declare_queue(dead_letter_queue_name("graphinator", "artists"), durable=True, arguments={"x-queue-type": "classic"})
        await work.purge()
        await dlq.purge()
        manager = AsyncResilientRabbitMQ(
            connection_url=os.environ["RABBITMQ_URL"], max_retries=3, heartbeat=600, connection_attempts=3, retry_delay=1.0
        )
        managed = await manager.connect()  # the wrapper the service reads depths through
        try:
            await channel.default_exchange.publish(aio_pika.Message(b"{}"), routing_key=dlq.name)
            monkeypatch.setattr(graphinator, "active_connection", managed)
            for _attempt in range(20):
                if await graphinator.queue_depth("artists", dead_letter=True) == 1:
                    break
                await asyncio.sleep(0.25)
            assert await graphinator.queue_depth("artists", dead_letter=True) == 1
            assert await graphinator.queue_depth("artists") == 0
        finally:
            await dlq.purge()
            await managed.close()
    finally:
        await connection.close()
