"""Real RabbitMQ: removed-record marking reads the dead-letter queue, whatever state the service's connection is in."""

from __future__ import annotations

import asyncio
import os
from types import SimpleNamespace

import aio_pika
import pytest

from graphinator import graphinator
from graphinator.queue_names import dead_letter_queue_name, queue_name


pytestmark = [pytest.mark.integration, pytest.mark.skipif(not os.environ.get("RABBITMQ_URL"), reason="RABBITMQ_URL not set")]


@pytest.mark.asyncio
async def test_dead_letter_depth_reads_the_dlq_with_the_service_connection_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    """A message in the artists .dlq counts; the work queue's does not; no service connection is needed or touched."""
    url = os.environ["RABBITMQ_URL"]
    connection = await aio_pika.connect(url)
    dlq_name = dead_letter_queue_name("graphinator", "artists")
    try:
        channel = await connection.channel()
        # The names and arguments are the service's, so later tests declare the same queues.
        work = await channel.declare_queue(
            queue_name("graphinator", "artists"),
            durable=True,
            arguments={"x-queue-type": "quorum", "x-dead-letter-exchange": f"{dlq_name[:-4]}.dlx", "x-delivery-limit": 20},
        )
        dlq = await channel.declare_queue(dlq_name, durable=True, arguments={"x-queue-type": "classic"})
        await work.purge()
        await dlq.purge()
        try:
            await channel.default_exchange.publish(aio_pika.Message(b"{}"), routing_key=dlq.name)
            await channel.default_exchange.publish(aio_pika.Message(b"{}"), routing_key=work.name)
            monkeypatch.setattr(graphinator, "config", SimpleNamespace(amqp_connection=url))
            # The state the service is in during long maintenance: its connection was closed on purpose.
            monkeypatch.setattr(graphinator, "active_connection", None)
            monkeypatch.setattr(graphinator, "active_channel", None)
            await graphinator.close_rabbitmq_connection()
            for _attempt in range(20):
                if await graphinator.dead_letter_depth("artists") == 1:
                    break
                await asyncio.sleep(0.25)
            assert await graphinator.dead_letter_depth("artists") == 1
            assert graphinator.active_connection is None
            assert graphinator.active_channel is None
        finally:
            await work.purge()
            await dlq.purge()
    finally:
        await connection.close()


@pytest.mark.asyncio
async def test_an_unreachable_broker_reads_as_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(graphinator, "config", SimpleNamespace(amqp_connection="amqp://nobody:nobody@127.0.0.1:1/"))
    assert await graphinator.dead_letter_depth("artists") is None
