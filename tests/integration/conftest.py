"""Initialize the disposable Neo4j with the pinned ``database-schema`` key constraints.

The service does not create schema (``database-schema`` owns it), so a bare database is not what
production looks like: without these constraints concurrent ``MERGE`` writers can duplicate nodes.
The statements are the ones promoted in ``contracts/neo4j-schema/v1/constraints.json``.
"""

import json
import os
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING

import aio_pika
import pytest
import pytest_asyncio
from neo4j import GraphDatabase

from graphinator import graphinator


if TYPE_CHECKING:
    from collections.abc import AsyncIterator


PINNED_SCHEMA = json.loads((Path(__file__).resolve().parents[2] / "contracts/neo4j-schema/v1/constraints.json").read_text())


def apply_pinned_schema(driver: object) -> None:
    """Create every pinned key constraint (IF NOT EXISTS, so repeat runs are no-ops)."""
    with driver.session(database="neo4j") as session:  # type: ignore[attr-defined]
        for constraint in PINNED_SCHEMA["constraints"]:
            session.run(constraint["statement"]).consume()


@pytest.fixture(scope="session", autouse=True)
def pinned_schema() -> None:
    driver = GraphDatabase.driver(
        os.environ["NEO4J_URI"],
        auth=(os.environ.get("NEO4J_INTEGRATION_USER", "neo4j"), os.environ["NEO4J_INTEGRATION_PASSWORD"]),
    )
    try:
        apply_pinned_schema(driver)
    finally:
        driver.close()


@pytest.fixture(autouse=True)
def empty_graph() -> None:
    """Start every integration test from a graph with no nodes, keeping the constraints.

    The lane shares one Neo4j. Each file cleans up after itself, but a test that never does (or
    stops before its teardown) used to leave nodes for whichever test came next, and tests that
    count what they wrote then waited out their timeout.
    """
    driver = GraphDatabase.driver(
        os.environ["NEO4J_URI"],
        auth=(os.environ.get("NEO4J_INTEGRATION_USER", "neo4j"), os.environ["NEO4J_INTEGRATION_PASSWORD"]),
    )
    try:
        with driver.session(database="neo4j") as session:
            session.run("MATCH (node) DETACH DELETE node").consume()
    finally:
        driver.close()


@pytest_asyncio.fixture
async def broker_dead_letter_queues(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[None]:
    """The service's four dead-letter queues on the real broker, declared as the service does.

    Removed-record marking reads them, over its own connection built from ``graphinator.config``.
    The declaration matches the service's (a classic ``.dlq``), so a test that runs after this
    one declares the same queue without a PRECONDITION_FAILED.
    """
    url = os.environ.get("RABBITMQ_URL")
    if not url:
        pytest.skip("RABBITMQ_URL not set")
    monkeypatch.setattr(graphinator, "config", SimpleNamespace(amqp_connection=url))
    connection = await aio_pika.connect(url)
    try:
        channel = await connection.channel()
        for data_type in graphinator.DATA_TYPES:
            await channel.declare_queue(
                graphinator.catalog_dead_letter_queue_name("graphinator", data_type), durable=True, arguments={"x-queue-type": "classic"}
            )
        yield
    finally:
        await connection.close()
