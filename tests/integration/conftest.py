"""Initialize the disposable Neo4j with the pinned ``database-schema`` key constraints.

The service does not create schema (``database-schema`` owns it), so a bare database is not what
production looks like: without these constraints concurrent ``MERGE`` writers can duplicate nodes.
The statements are the ones promoted in ``contracts/neo4j-schema/v1/constraints.json``.
"""

import json
import os
from pathlib import Path

import pytest
from neo4j import GraphDatabase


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
