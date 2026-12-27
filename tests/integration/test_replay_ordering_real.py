"""A replayed older record never replaces newer graph data, on real Neo4j (and real RabbitMQ).

The records are shaped like the pinned ``groovemap.catalog-events`` contract's: its releases
fixture payload, with the envelope discogs-ingestion v0.6.0 and later send (``type``, ``id``,
``sha256``, ``dump_version``). The contract declares ``dump_version`` on every data event.

- F1: a newer copy, then an older one (a dead-letter replay, a delivery held across dumps),
  through the service's real message handler on a real queue, both write paths. The node and
  every edge stay the newer copy's.
- F2: Discogs reverted an edit. Dump 1 wrote h1, dump 3 delivered h1 again unchanged, then the
  middle dump's h2 is replayed. The gate compares with the newest dump that confirmed the node
  (dump 3), so h2 is skipped.
- F6: a changed record without ``dump_version`` cannot replace a versioned node, and it is
  counted in ``/health``.
"""

from __future__ import annotations

import asyncio
import copy
import json
import os
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock

import aio_pika
import pytest
import pytest_asyncio
from common.neo4j_resilient import AsyncResilientNeo4jDriver
from meteorjson import dumps
from neo4j import AsyncDriver, AsyncGraphDatabase

import graphinator.graphinator as graphinator
from graphinator.batch_processor import BatchConfig, Neo4jBatchProcessor, PendingMessage
from graphinator.entity_projection import process_release
from graphinator.record_version import reset_unversioned_skip_counts, unversioned_skip_counts


if TYPE_CHECKING:
    from collections.abc import AsyncIterator


pytestmark = [pytest.mark.asyncio, pytest.mark.integration, pytest.mark.timeout(90)]

CONTRACT = json.loads((Path(__file__).resolve().parents[2] / "contracts/catalog-events/v1/contract.json").read_text())
RELEASE_FIXTURE: dict[str, Any] = CONTRACT["fixture_payloads"]["discogs"]["releases"]
RELEASE_ID = "replayed-release"
EDGE_TYPES = "BY|ON|IS|CREDITED_TO|ISSUED_ON"


def contract_release(fields: dict[str, Any], dump_version: str | None, *, record_id: str = RELEASE_ID) -> dict[str, Any]:
    """A releases data event as discogs-ingestion sends it: the contract fixture, its envelope, and one variation."""
    event = copy.deepcopy(RELEASE_FIXTURE)
    event.update(
        {
            "type": "data",
            "id": record_id,
            "sha256": fields["sha256"],
            "title": fields["title"],
            "artists": [{"id": fields["artist"], "name": f"Artist {fields['artist']}"}],
            "genres": [fields["genre"]],
        }
    )
    event["labels"] = [{**event["labels"][0], "id": fields["label"], "name": f"Label {fields['label']}"}]
    if dump_version is not None:
        event["dump_version"] = dump_version
    return event


NEWER = {"sha256": "h-new", "title": "Newer title", "artist": "A-new", "label": 895, "genre": "Jazz"}
OLDER = {"sha256": "h-old", "title": "Older title", "artist": "A-old", "label": 896, "genre": "Rock"}


async def release_state(driver: AsyncDriver, record_id: str = RELEASE_ID) -> dict[str, Any]:
    async with driver.session(database="neo4j") as session:
        result = await session.run(
            f"""
            MATCH (r:Release {{id: $id}})
            OPTIONAL MATCH (r)-[e:{EDGE_TYPES}]->(t)
            WITH r, collect(type(e) + ':' + toString(coalesce(t.id, t.name))) AS edges
            RETURN r.title AS title, r.sha256 AS sha256, r.dump_version AS dump_version,
                   r.last_seen_dump AS last_seen_dump, edges
            """,
            id=record_id,
        )
        row = await result.single(strict=True)
        state = dict(row)
    state["edges"] = sorted(state["edges"])
    return state


def edges_of(fields: dict[str, Any]) -> list[str]:
    """The BY, ON and IS edges a release with these fields gets (company and medium edges are shared)."""
    return [f"BY:{fields['artist']}", f"IS:{fields['genre']}", f"ON:{fields['label']}"]


def projected(state: dict[str, Any]) -> dict[str, Any]:
    return {
        "title": state["title"],
        "sha256": state["sha256"],
        "edges": [edge for edge in state["edges"] if edge.split(":")[0] in {"BY", "IS", "ON"}],
    }


def expected(fields: dict[str, Any]) -> dict[str, Any]:
    return {"title": fields["title"], "sha256": fields["sha256"], "edges": edges_of(fields)}


# --- F2 on real Neo4j, through both write paths -------------------------------------------


@pytest_asyncio.fixture
async def neo4j_driver() -> AsyncIterator[AsyncDriver]:
    driver = AsyncGraphDatabase.driver(
        os.environ["NEO4J_URI"],
        auth=(os.environ.get("NEO4J_INTEGRATION_USER", "neo4j"), os.environ["NEO4J_INTEGRATION_PASSWORD"]),
    )
    await driver.verify_connectivity()
    try:
        yield driver
    finally:
        await driver.close()


async def deliver(driver: AsyncDriver, path: str, record: dict[str, Any]) -> None:
    """One delivery through the single-record or the batch write path, acknowledged and not dead-lettered."""
    if path == "single":
        async with driver.session(database="neo4j") as session:
            await session.execute_write(process_release, record)
        return
    processor = Neo4jBatchProcessor(driver, BatchConfig(batch_size=1, flush_interval=1))
    message = PendingMessage("releases", record, AsyncMock(), AsyncMock())
    await processor._engine.submit("releases", message, message)
    assert await processor.flush_queue("releases") is True
    message.ack_callback.assert_awaited_once()
    message.nack_callback.assert_not_awaited()


@pytest.mark.parametrize("path", ["single", "batch"])
async def test_a_reverted_edit_replayed_from_the_middle_dump_keeps_the_newest_data(neo4j_driver: AsyncDriver, path: str) -> None:
    """S4: h1 in dump 1, h1 unchanged in dump 3, then dump 2's h2 replayed. The graph keeps h1."""
    h1 = {"sha256": "h1", "title": "Original title", "artist": "A1", "label": 895, "genre": "Jazz"}
    h2 = {"sha256": "h2", "title": "Vandalised title", "artist": "A99", "label": 896, "genre": "Pop"}

    await deliver(neo4j_driver, path, contract_release(h1, "20261001"))
    await deliver(neo4j_driver, path, contract_release(h1, "20261201"))
    confirmed = await release_state(neo4j_driver)
    assert (confirmed["dump_version"], confirmed["last_seen_dump"]) == ("20261001", "20261201"), "unchanged: confirmed, not rewritten"

    await deliver(neo4j_driver, path, contract_release(h2, "20261101"))

    state = await release_state(neo4j_driver)
    assert projected(state) == expected(h1)
    assert (state["dump_version"], state["last_seen_dump"]) == ("20261001", "20261201")

    # A real change in a later dump still writes, edges included.
    h3 = {"sha256": "h3", "title": "Corrected title", "artist": "A3", "label": 897, "genre": "Soul"}
    await deliver(neo4j_driver, path, contract_release(h3, "20270101"))
    state = await release_state(neo4j_driver)
    assert projected(state) == expected(h3)
    assert state["dump_version"] == "20270101"


# --- F1 and F6 end to end: the real handler on a real queue -------------------------------


@dataclass
class Stack:
    channel: aio_pika.abc.AbstractChannel
    queue: aio_pika.abc.AbstractQueue
    dlq: aio_pika.abc.AbstractQueue
    driver: AsyncResilientNeo4jDriver

    async def publish(self, event: dict[str, Any]) -> None:
        await self.channel.default_exchange.publish(
            aio_pika.Message(dumps(event), delivery_mode=aio_pika.DeliveryMode.PERSISTENT), routing_key=self.queue.name
        )

    async def settle(self, sentinel: str, timeout: float = 30.0) -> None:
        """Publish a sentinel record and wait until it is written.

        The consumer's prefetch is 1, so the broker delivers the sentinel only once every earlier
        delivery is settled: when the sentinel is in the graph, they all were.
        """
        await self.publish(contract_release({**NEWER, "sha256": f"h-{sentinel}"}, "20261201", record_id=sentinel))
        deadline = time.monotonic() + timeout
        while True:
            async with self.driver.session(database="neo4j") as session:
                result = await session.run("MATCH (r:Release {id: $id}) RETURN count(r) AS n", id=sentinel)
                row = await result.single()
            if row and row["n"]:
                return
            assert time.monotonic() < deadline, f"timed out waiting for {sentinel}"
            await asyncio.sleep(0.05)

    async def dead_letters(self) -> int:
        declared = await self.channel.declare_queue(self.dlq.name, passive=True)
        return int(declared.declaration_result.message_count or 0)


@pytest_asyncio.fixture(params=[True, False], ids=["batch", "non-batch"])
async def stack(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Stack]:
    if not os.environ.get("RABBITMQ_URL"):
        pytest.skip("RABBITMQ_URL not set")
    driver = AsyncResilientNeo4jDriver(
        uri=os.environ["NEO4J_URI"], auth=(os.environ.get("NEO4J_INTEGRATION_USER", "neo4j"), os.environ["NEO4J_INTEGRATION_PASSWORD"])
    )
    processor = Neo4jBatchProcessor(driver, BatchConfig(batch_size=10, flush_interval=0.05)) if request.param else None
    monkeypatch.setattr(graphinator, "graph", driver)
    monkeypatch.setattr(graphinator, "BATCH_MODE", request.param)
    monkeypatch.setattr(graphinator, "batch_processor", processor)
    monkeypatch.setattr(graphinator, "shutdown_requested", False)
    graphinator.outage_backoff.reset()
    reset_unversioned_skip_counts()

    connection = await aio_pika.connect(os.environ["RABBITMQ_URL"])
    channel = await connection.channel(publisher_confirms=True)
    await channel.set_qos(prefetch_count=1)
    name = f"gm-fxyb-{uuid.uuid4().hex[:8]}"
    exchange = await channel.declare_exchange(f"{name}.dlx", aio_pika.ExchangeType.FANOUT, durable=True)
    dlq = await channel.declare_queue(f"{name}.dlq", durable=True, arguments={"x-queue-type": "classic"})
    await dlq.bind(exchange)
    queue = await channel.declare_queue(
        name, durable=True, arguments={"x-queue-type": "quorum", "x-delivery-limit": 20, "x-dead-letter-exchange": f"{name}.dlx"}
    )
    periodic = asyncio.create_task(processor.periodic_flush()) if processor is not None else None
    tag = await queue.consume(graphinator.on_release_message)
    try:
        yield Stack(channel, queue, dlq, driver)
    finally:
        await queue.cancel(tag)
        if processor is not None and periodic is not None:
            processor.shutdown()
            await asyncio.wait_for(asyncio.gather(periodic, return_exceptions=True), 10)
        await queue.delete(if_unused=False, if_empty=False)
        await dlq.delete(if_unused=False, if_empty=False)
        await exchange.delete()
        await connection.close()
        await driver.close()
        reset_unversioned_skip_counts()


async def test_an_older_contract_record_after_a_newer_one_leaves_the_newer_node_and_edges(stack: Stack) -> None:
    """F1: newer, then older, through the real handler. The older copy is acknowledged and writes nothing."""
    await stack.publish(contract_release(NEWER, "20261201"))
    await stack.settle("sentinel-1")
    before = await release_state(stack.driver)
    assert projected(before) == expected(NEWER)
    # The contract fixture's company and medium blocks are projected too.
    assert any(edge.startswith("CREDITED_TO:") for edge in before["edges"])

    await stack.publish(contract_release(OLDER, "20261101"))
    await stack.settle("sentinel-2")

    after = await release_state(stack.driver)
    assert after == before, "the older copy changed the node or its edges"
    assert after["dump_version"] == "20261201"
    assert await stack.dead_letters() == 0, "the older copy is acknowledged, not dead-lettered"


async def test_a_changed_record_without_a_version_is_held_back_and_reported(stack: Stack) -> None:
    """F6: a producer that stops stamping dump_version does not overwrite, and /health shows it."""
    await stack.publish(contract_release(NEWER, "20261201"))
    await stack.settle("sentinel-1")
    before = await release_state(stack.driver)

    await stack.publish(contract_release(OLDER, None))
    await stack.settle("sentinel-2")

    assert await release_state(stack.driver) == before
    assert await stack.dead_letters() == 0
    assert unversioned_skip_counts() == {"Release": 1}
    assert graphinator.get_health_data()["unversioned_changes_skipped"] == {"Release": 1}
