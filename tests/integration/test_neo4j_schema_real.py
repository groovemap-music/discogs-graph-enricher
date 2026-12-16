"""The startup constraint check against a real Neo4j (gm-discogs-graph-enricher-wy0p)."""

from __future__ import annotations

import os

import pytest
import pytest_asyncio
from neo4j import AsyncDriver, AsyncGraphDatabase, GraphDatabase

from graphinator.schema_check import REQUIRED_KEY_CONSTRAINTS, MissingConstraintsError, missing_key_constraints, verify_key_constraints
from tests.integration.conftest import PINNED_SCHEMA, apply_pinned_schema


pytestmark = pytest.mark.integration

AUTH = (os.environ.get("NEO4J_INTEGRATION_USER", "neo4j"), os.environ.get("NEO4J_INTEGRATION_PASSWORD", ""))


@pytest_asyncio.fixture
async def driver() -> AsyncDriver:
    async_driver = AsyncGraphDatabase.driver(os.environ["NEO4J_URI"], auth=AUTH)
    try:
        yield async_driver
    finally:
        await async_driver.close()


@pytest.fixture
def schema_restored() -> None:
    """Whatever a test drops, the shared pinned schema is back before the next test."""
    yield
    sync = GraphDatabase.driver(os.environ["NEO4J_URI"], auth=AUTH)
    try:
        apply_pinned_schema(sync)
    finally:
        sync.close()


@pytest.mark.asyncio
async def test_the_pinned_schema_satisfies_the_startup_check(driver: AsyncDriver) -> None:
    await verify_key_constraints(driver)
    assert [c["name"] for c in PINNED_SCHEMA["constraints"]] == [name for name, _, _ in REQUIRED_KEY_CONSTRAINTS]


@pytest.mark.asyncio
@pytest.mark.usefixtures("schema_restored")
async def test_a_database_without_the_schema_is_refused(driver: AsyncDriver) -> None:
    async with driver.session(database="neo4j") as session:
        for name, _, _ in REQUIRED_KEY_CONSTRAINTS:
            await (await session.run(f"DROP CONSTRAINT {name} IF EXISTS")).consume()

    assert await missing_key_constraints(driver) == list(REQUIRED_KEY_CONSTRAINTS)
    with pytest.raises(MissingConstraintsError, match="artist_id"):
        await verify_key_constraints(driver)


@pytest.mark.asyncio
@pytest.mark.usefixtures("schema_restored")
async def test_one_dropped_constraint_is_named_and_the_rest_are_accepted(driver: AsyncDriver) -> None:
    async with driver.session(database="neo4j") as session:
        await (await session.run("DROP CONSTRAINT release_id")).consume()

    assert await missing_key_constraints(driver) == [("release_id", "Release", "id")]
