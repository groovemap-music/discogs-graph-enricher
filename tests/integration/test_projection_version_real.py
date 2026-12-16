"""F9 on a real Neo4j: a projection fix reaches records whose content did not change.

The hash gate compared content only, so a record written by an older projection matched
every later copy of itself and was never written again: the stale edges and missing
stub names that older code left stayed until Discogs edited the record. Each node now
stores the projection version that wrote it, and an older one counts as changed.

The "older projection" graphs are seeded directly with the state the code before each
fix left behind: an artist whose dropped member edge was never pruned (F2), and a
release whose artist and label stubs were created without names.
"""

from __future__ import annotations

import os
import sys
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from neo4j import AsyncDriver, AsyncGraphDatabase

from graphinator import record_version
from graphinator.batch_processor import BatchConfig, Neo4jBatchProcessor, PendingMessage
from graphinator.entity_projection import process_artist, process_release


if TYPE_CHECKING:
    from collections.abc import AsyncIterator


pytestmark = pytest.mark.integration

CURRENT = record_version.PROJECTION_VERSION
ARTIST = {"id": "3", "name": "Band", "sha256": "a-v2", "dump_version": "20260201", "members": [{"id": "10"}]}
RELEASE = {
    "id": "NR1",
    "title": "NR1",
    "sha256": "nr-a",
    "dump_version": "20260201",
    "formats": [],
    "artists": [{"id": "A1", "name": "Stub Artist"}],
    "labels": [{"id": "L1", "name": "Stub Label", "catno": "X 1"}],
}


@pytest_asyncio.fixture
async def neo4j_driver() -> AsyncIterator[AsyncDriver]:
    """Connect to the disposable Neo4j started by ``just test-integration``."""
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


async def deliver(driver: AsyncDriver, path: str, data_type: str, record: dict[str, Any]) -> None:
    """Deliver one record through the single-record or the batch write path."""
    if path == "single":
        process = {"artists": process_artist, "releases": process_release}[data_type]
        async with driver.session(database="neo4j") as session:
            await session.execute_write(process, record)
        return
    processor = Neo4jBatchProcessor(driver, BatchConfig(batch_size=1, flush_interval=1))
    message = PendingMessage(data_type, record, AsyncMock(), AsyncMock())
    await processor._engine.submit(data_type, message, message)
    await processor.flush_all()
    message.ack_callback.assert_awaited_once()
    message.nack_callback.assert_not_awaited()


async def members(driver: AsyncDriver) -> list[str]:
    rows = await run(driver, "MATCH (m:Artist)-[:MEMBER_OF]->(:Artist {id: '3'}) RETURN m.id AS id ORDER BY id")
    return [row["id"] for row in rows]


async def projection_of(driver: AsyncDriver, label: str, node_id: str) -> Any:
    [row] = await run(driver, f"MATCH (n:{label} {{id: $id}}) RETURN n.projection_version AS projection", id=node_id)
    return row["projection"]


async def seed_artist_from_older_projection(driver: AsyncDriver, projection: int | None) -> None:
    """Artist 3 as the code before the F2 prune left it: member 11, dropped by Discogs, still attached."""
    await run(
        driver,
        """
        CREATE (a:Artist {id: '3', name: 'Band', sha256: $sha256, dump_version: $version})
        SET a.projection_version = $projection
        CREATE (:Artist {id: '10'})-[:MEMBER_OF]->(a)
        CREATE (:Artist {id: '11'})-[:MEMBER_OF]->(a)
        """,
        sha256=ARTIST["sha256"],
        version=ARTIST["dump_version"],
        projection=projection,
    )


def bump_projection(monkeypatch: pytest.MonkeyPatch, version: int) -> None:
    """Ship a new projection version: every module that reads the constant sees it."""
    for name, module in list(sys.modules.items()):
        if name.startswith("graphinator") and hasattr(module, "PROJECTION_VERSION"):
            monkeypatch.setattr(module, "PROJECTION_VERSION", version)


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
async def test_an_unchanged_record_written_before_projection_versions_is_reprojected(neo4j_driver: AsyncDriver, path: str) -> None:
    """The F2 fix reaches an artist Discogs has not edited since the old code wrote it."""
    await seed_artist_from_older_projection(neo4j_driver, projection=None)

    await deliver(neo4j_driver, path, "artists", dict(ARTIST))

    assert await members(neo4j_driver) == ["10"]
    assert await projection_of(neo4j_driver, "Artist", "3") == CURRENT


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
async def test_bumping_the_projection_version_reprojects_unchanged_records(
    neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    """At the same version an unchanged record is skipped; after a bump it is written again."""
    await seed_artist_from_older_projection(neo4j_driver, projection=CURRENT)

    # Same content, same projection: the gate skips it and the stale edge stays.
    await deliver(neo4j_driver, path, "artists", dict(ARTIST))
    assert await members(neo4j_driver) == ["10", "11"]
    assert await projection_of(neo4j_driver, "Artist", "3") == CURRENT

    # A fix ships with a bumped version: the same unchanged copy now re-projects the node.
    bump_projection(monkeypatch, CURRENT + 1)
    await deliver(neo4j_driver, path, "artists", dict(ARTIST))
    assert await members(neo4j_driver) == ["10"]
    assert await projection_of(neo4j_driver, "Artist", "3") == CURRENT + 1

    # And from then on the gate skips it again.
    await run(neo4j_driver, "MATCH (a:Artist {id: '3'}) CREATE (:Artist {id: '12'})-[:MEMBER_OF]->(a)")
    await deliver(neo4j_driver, path, "artists", dict(ARTIST))
    assert await members(neo4j_driver) == ["10", "12"]


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
async def test_an_older_copy_still_cannot_reproject_a_newer_node(neo4j_driver: AsyncDriver, path: str) -> None:
    """The dump-version rules come first: only a copy at least as new may re-project."""
    await seed_artist_from_older_projection(neo4j_driver, projection=None)

    await deliver(neo4j_driver, path, "artists", {**ARTIST, "dump_version": "20260101", "members": []})

    assert await members(neo4j_driver) == ["10", "11"]
    assert await projection_of(neo4j_driver, "Artist", "3") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
async def test_a_reimport_names_the_stubs_an_older_projection_left_unnamed(neo4j_driver: AsyncDriver, path: str) -> None:
    """docs/stub-name-backfill.md: a re-import now repairs nameless stubs of unchanged releases."""
    await run(
        neo4j_driver,
        """
        CREATE (r:Release {id: 'NR1', title: 'NR1', sha256: $sha256, dump_version: $version})
        CREATE (r)-[:BY]->(:Artist {id: 'A1'})
        CREATE (r)-[:ON]->(:Label {id: 'L1'})
        """,
        sha256=RELEASE["sha256"],
        version=RELEASE["dump_version"],
    )

    await deliver(neo4j_driver, path, "releases", dict(RELEASE))

    rows = await run(neo4j_driver, "MATCH (n) WHERE n.id IN ['A1', 'L1'] RETURN n.id AS id, n.name AS name, n.sha256 AS sha256 ORDER BY id")
    assert rows == [{"id": "A1", "name": "Stub Artist", "sha256": None}, {"id": "L1", "name": "Stub Label", "sha256": None}]
    assert await projection_of(neo4j_driver, "Release", "NR1") == CURRENT
