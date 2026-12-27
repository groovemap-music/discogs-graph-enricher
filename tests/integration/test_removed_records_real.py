"""F10 on a real Neo4j: records Discogs dropped are marked, never deleted.

Every record the consumer sees is stamped ``last_seen_dump``, including those the hash
gate skips. Once a dump is complete (post-import maintenance runs only after all four
extraction_complete signals) nodes last seen in an older dump get ``removed_from_discogs``
and ``removed_in_dump``. A partial dump never reaches that step, and a record that returns
has its mark cleared.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from neo4j import AsyncDriver, AsyncGraphDatabase

from graphinator import graphinator, record_version
from graphinator.batch_processor import BatchConfig, Neo4jBatchProcessor, PendingMessage
from graphinator.entity_projection import process_artist


if TYPE_CHECKING:
    from collections.abc import AsyncIterator


pytestmark = pytest.mark.integration

D1, D2, D3 = "20260101", "20260201", "20260301"


def artist(artist_id: str, dump: str) -> dict[str, Any]:
    return {"id": artist_id, "name": f"Band {artist_id}", "sha256": f"hash-{artist_id}", "dump_version": dump, "members": [{"id": "10"}]}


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
        async with driver.session(database="neo4j") as session:
            await session.run("MATCH (node) DETACH DELETE node")
        await driver.close()


async def run(driver: AsyncDriver, query: str, **parameters: Any) -> list[dict[str, Any]]:
    async with driver.session(database="neo4j") as session:
        result = await session.run(query, **parameters)
        return [dict(row) async for row in result]


async def deliver(driver: AsyncDriver, path: str, records: list[dict[str, Any]]) -> None:
    if path == "single":
        for record in records:
            async with driver.session(database="neo4j") as session:
                await session.execute_write(process_artist, record)
        return
    processor = Neo4jBatchProcessor(driver, BatchConfig(batch_size=len(records), flush_interval=1))
    for record in records:
        message = PendingMessage("artists", record, AsyncMock(), AsyncMock())
        await processor._engine.submit("artists", message, message)
    await processor.flush_all()


async def complete_dump(driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch, version: str) -> bool:
    """Run the marking step the way post-import maintenance does for a complete dump."""
    monkeypatch.setattr(graphinator, "graph", driver)
    token = graphinator._maintenance_version.set(version)
    try:
        return await graphinator.mark_removed_records()
    finally:
        graphinator._maintenance_version.reset(token)


async def marks(driver: AsyncDriver) -> dict[str, Any]:
    rows = await run(
        driver, "MATCH (a:Artist) WHERE a.sha256 IS NOT NULL RETURN a.id AS id, a.removed_from_discogs AS gone, a.removed_in_dump AS dump"
    )
    return {row["id"]: (row["gone"], row["dump"]) for row in rows}


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
async def test_removed_records_are_marked_after_a_complete_dump_and_nothing_is_deleted(
    neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    await deliver(neo4j_driver, path, [artist("1", D1), artist("2", D1)])
    # The next dump still has artist 1, unchanged (the hash gate skips it); artist 2 is gone.
    await deliver(neo4j_driver, path, [artist("1", D2)])

    assert await complete_dump(neo4j_driver, monkeypatch, D2) is True

    assert await marks(neo4j_driver) == {"1": (None, None), "2": (True, D2)}
    assert await run(neo4j_driver, "MATCH (a:Artist {id: '2'}) RETURN a.name AS name") == [{"name": "Band 2"}]


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
async def test_a_partial_dump_marks_nothing(neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch, path: str) -> None:
    """Without all four completion signals maintenance, and so the marking step, never runs."""
    await deliver(neo4j_driver, path, [artist("1", D1), artist("2", D1)])
    await deliver(neo4j_driver, path, [artist("1", D2)])  # the dump died before artist 2 arrived

    assert await marks(neo4j_driver) == {"1": (None, None), "2": (None, None)}

    # And a dump that stamped no record of this type cannot mark the whole graph either.
    assert await complete_dump(neo4j_driver, monkeypatch, D3) is True
    assert await marks(neo4j_driver) == {"1": (None, None), "2": (None, None)}


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
async def test_a_record_that_reappears_is_unmarked(neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch, path: str) -> None:
    await deliver(neo4j_driver, path, [artist("1", D1), artist("2", D1)])
    await deliver(neo4j_driver, path, [artist("1", D2)])
    await complete_dump(neo4j_driver, monkeypatch, D2)
    assert (await marks(neo4j_driver))["2"] == (True, D2)

    await deliver(neo4j_driver, path, [artist("1", D3), artist("2", D3)])

    assert await marks(neo4j_driver) == {"1": (None, None), "2": (None, None)}
    # A late replay of the old copy neither moves last_seen_dump back nor un-removes anything.
    await complete_dump(neo4j_driver, monkeypatch, D3)
    await deliver(neo4j_driver, path, [artist("2", D1)])
    rows = await run(neo4j_driver, "MATCH (a:Artist {id: '2'}) RETURN a.last_seen_dump AS seen")
    assert rows == [{"seen": D3}]


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
async def test_a_skipped_record_is_stamped_but_not_reprojected(neo4j_driver: AsyncDriver, path: str) -> None:
    await deliver(neo4j_driver, path, [artist("1", D1)])
    await run(neo4j_driver, "MATCH (a:Artist {id: '1'}) CREATE (:Artist {id: '11'})-[:MEMBER_OF]->(a)")

    await deliver(neo4j_driver, path, [artist("1", D2)])

    members = await run(neo4j_driver, "MATCH (m:Artist)-[:MEMBER_OF]->(:Artist {id: '1'}) RETURN m.id AS id ORDER BY id")
    assert [row["id"] for row in members] == ["10", "11"]  # the stale edge survives: the projection was skipped
    [row] = await run(neo4j_driver, "MATCH (a:Artist {id: '1'}) RETURN a.last_seen_dump AS seen, a.projection_version AS projection")
    assert row == {"seen": D2, "projection": record_version.PROJECTION_VERSION}


def dlq_depths(monkeypatch: pytest.MonkeyPatch, depths: dict[str, int | None]) -> None:
    async def depth(data_type: str, *, dead_letter: bool = False) -> int | None:
        assert dead_letter, "marking must read the dead-letter queue, not the work queue"
        return depths.get(data_type, 0)

    monkeypatch.setattr(graphinator, "queue_depth", depth)


@pytest.fixture(autouse=True)
def empty_dead_letter_queues(monkeypatch: pytest.MonkeyPatch) -> None:
    dlq_depths(monkeypatch, {})


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
async def test_a_dead_lettered_record_is_never_marked_removed_and_replay_clears_an_earlier_mark(
    neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch, path: str, caplog: pytest.LogCaptureFixture
) -> None:
    await deliver(neo4j_driver, path, [artist("1", D1), artist("2", D1), artist("3", D1)])
    # Dump D2: artist 1 unchanged, artist 3 really gone, artist 2's new copy was dead-lettered.
    await deliver(neo4j_driver, path, [artist("1", D2)])

    # The artists DLQ holds it (a fresh process sees the same broker state, so a restart changes nothing).
    dlq_depths(monkeypatch, {"artists": 1})
    assert await complete_dump(neo4j_driver, monkeypatch, D2) is True
    assert await marks(neo4j_driver) == {"1": (None, None), "2": (None, None), "3": (None, None)}

    # A DLQ that cannot be read marks nothing and fails the step so maintenance retries it.
    dlq_depths(monkeypatch, {"artists": None})
    assert await complete_dump(neo4j_driver, monkeypatch, D2) is False
    assert await marks(neo4j_driver) == {"1": (None, None), "2": (None, None), "3": (None, None)}

    # Once the DLQ is replayed and empty, a record Discogs really removed is marked.
    dlq_depths(monkeypatch, {})
    await complete_dump(neo4j_driver, monkeypatch, D2)
    assert await marks(neo4j_driver) == {"1": (None, None), "2": (True, D2), "3": (True, D2)}

    # Replaying artist 2's dead letter (the same dump's copy) is accepted and clears the mark.
    await deliver(neo4j_driver, path, [artist("2", D2)])
    assert await marks(neo4j_driver) == {"1": (None, None), "2": (None, None), "3": (True, D2)}
    rows = await run(neo4j_driver, "MATCH (a:Artist {id: '2'}) RETURN a.dump_version AS written, a.last_seen_dump AS seen")
    assert rows == [{"written": D1, "seen": D2}]  # hash unchanged: skipped, yet stamped and unmarked


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
async def test_a_type_skipped_for_one_dump_is_marked_by_the_next_clean_dump(
    neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    await deliver(neo4j_driver, path, [artist("1", D1), artist("2", D1)])
    await deliver(neo4j_driver, path, [artist("1", D2)])
    dlq_depths(monkeypatch, {"artists": 3})
    await complete_dump(neo4j_driver, monkeypatch, D2)
    assert await marks(neo4j_driver) == {"1": (None, None), "2": (None, None)}

    dlq_depths(monkeypatch, {})
    await deliver(neo4j_driver, path, [artist("1", D3)])
    await complete_dump(neo4j_driver, monkeypatch, D3)

    assert await marks(neo4j_driver) == {"1": (None, None), "2": (True, D3)}
