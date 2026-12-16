"""Startup must refuse a Neo4j without the key constraints the MERGE keys rely on (gm-discogs-graph-enricher-wy0p).

The service used to run only ``RETURN 1`` at startup. Releases and artists flush concurrently and both
``MERGE (a:Artist {id})``; with no uniqueness constraint behind that key both can create the node.
``tests/integration/test_neo4j_schema_real.py`` proves the same checks against a real database.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import graphinator.graphinator as g
from graphinator.schema_check import REQUIRED_KEY_CONSTRAINTS, MissingConstraintsError, verify_key_constraints


ROOT = Path(__file__).resolve().parents[1]


def row(label: str, prop: str, *, type_: str = "UNIQUENESS", entity: str = "NODE") -> dict[str, Any]:
    return {"name": f"{label}_{prop}", "type": type_, "entityType": entity, "labelsOrTypes": [label], "properties": [prop]}


class Rows:
    """An async-iterable result, like neo4j's AsyncResult."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows

    def __aiter__(self) -> Rows:
        self._iter = iter(self._rows)
        return self

    async def __anext__(self) -> dict[str, Any]:
        try:
            return next(self._iter)
        except StopIteration:
            raise StopAsyncIteration from None


def graph_with(rows: list[dict[str, Any]]) -> MagicMock:
    session = AsyncMock()
    session.run = AsyncMock(return_value=Rows(rows))
    context = AsyncMock()
    context.__aenter__ = AsyncMock(return_value=session)
    context.__aexit__ = AsyncMock(return_value=None)
    graph = MagicMock()
    graph.session = MagicMock(return_value=context)
    return graph


ALL = [row(label, prop) for _, label, prop in REQUIRED_KEY_CONSTRAINTS]


@pytest.mark.asyncio
async def test_an_empty_database_is_refused_with_every_missing_constraint_named() -> None:
    with pytest.raises(MissingConstraintsError) as caught:
        await verify_key_constraints(graph_with([]))

    assert [name for name, _, _ in caught.value.missing] == [name for name, _, _ in REQUIRED_KEY_CONSTRAINTS]
    assert "artist_id" in str(caught.value)
    assert "database-schema" in str(caught.value)


@pytest.mark.asyncio
async def test_one_missing_constraint_is_named_alone() -> None:
    rows = [r for r in ALL if r["labelsOrTypes"] != ["Artist"]]

    with pytest.raises(MissingConstraintsError) as caught:
        await verify_key_constraints(graph_with(rows))

    assert caught.value.missing == [("artist_id", "Artist", "id")]


@pytest.mark.asyncio
async def test_the_full_set_passes_and_an_equivalent_constraint_under_another_name_counts() -> None:
    await verify_key_constraints(graph_with(ALL))
    renamed = [{**r, "name": "custom_" + r["name"]} for r in ALL]
    await verify_key_constraints(graph_with(renamed))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "wrong",
    [
        row("Artist", "id", type_="NODE_PROPERTY_EXISTENCE"),  # exists-ness does not stop duplicates
        row("Artist", "id", entity="RELATIONSHIP"),
        row("Artist", "name"),  # wrong property
    ],
)
async def test_a_constraint_that_does_not_make_the_key_unique_does_not_count(wrong: dict[str, Any]) -> None:
    rows = [r for r in ALL if r["labelsOrTypes"] != ["Artist"]] + [wrong]

    with pytest.raises(MissingConstraintsError):
        await verify_key_constraints(graph_with(rows))


def test_the_required_set_matches_the_pinned_database_schema_promotion() -> None:
    pinned = json.loads((ROOT / "contracts/neo4j-schema/v1/constraints.json").read_text())

    assert [(c["name"], c["label"], c["property"]) for c in pinned["constraints"]] == list(REQUIRED_KEY_CONSTRAINTS)
    assert len(pinned["producer_commit"]) == 40


@pytest.mark.asyncio
async def test_main_stops_startup_naming_the_missing_constraints(monkeypatch: pytest.MonkeyPatch) -> None:
    result = AsyncMock()
    result.single = AsyncMock(return_value={"test": 1})
    session = AsyncMock()
    session.run = AsyncMock(return_value=result)
    context = AsyncMock()
    context.__aenter__ = AsyncMock(return_value=session)
    context.__aexit__ = AsyncMock(return_value=None)
    driver = MagicMock()
    driver.session = MagicMock(return_value=context)
    driver.close = AsyncMock()
    monkeypatch.setattr(g, "verify_key_constraints", AsyncMock(side_effect=MissingConstraintsError([("artist_id", "Artist", "id")])))
    broker = MagicMock()

    with (
        patch.dict("os.environ", {"STARTUP_DELAY": "0"}),
        patch("graphinator.graphinator.setup_logging"),
        patch("graphinator.graphinator.setup_telemetry"),
        patch("graphinator.graphinator.start_event_loop_monitor"),
        patch("graphinator.graphinator.HealthServer"),
        patch("graphinator.graphinator.AsyncResilientNeo4jDriver", return_value=driver),
        patch("graphinator.graphinator.AsyncResilientRabbitMQ", broker),
        pytest.raises(g.StartupError, match="schema incomplete: missing artist_id"),
    ):
        await g.main()

    broker.assert_not_called()  # never reached the broker, never consumed a message
    assert g.neo4j_verified is False
    assert g.get_health_data()["status"] == "starting"
