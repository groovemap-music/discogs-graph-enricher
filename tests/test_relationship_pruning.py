"""Artists and labels lose the relationships a newer Discogs record no longer lists.

The graph below holds only nodes and relationship edges, and applies the relationship
statements both write paths send, so each test reads what is left in the graph rather
than which statements ran. The Cypher itself is checked against a real Neo4j in
``tests/integration/test_real_neo4j_writes.py``.
"""

from __future__ import annotations

import re
from typing import Any
from unittest.mock import AsyncMock

import pytest

from graphinator.batch_processor import PendingMessage
from graphinator.batch_projection import Neo4jBatchProjector
from graphinator.entity_projection import process_artist, process_label
from graphinator.relationship_projection import (
    PRUNE_ALIASES_CYPHER,
    PRUNE_GROUPS_CYPHER,
    PRUNE_MEMBERS_CYPHER,
    PRUNE_PARENT_LABEL_CYPHER,
    PRUNE_SUBLABELS_CYPHER,
)


# statement -> (relationship type, whether the record's node is the edge's start)
_PRUNES = {
    PRUNE_MEMBERS_CYPHER: ("MEMBER_OF", False),
    PRUNE_GROUPS_CYPHER: ("MEMBER_OF", True),
    PRUNE_ALIASES_CYPHER: ("ALIAS_OF", False),
    PRUNE_PARENT_LABEL_CYPHER: ("SUBLABEL_OF", True),
    PRUNE_SUBLABELS_CYPHER: ("SUBLABEL_OF", False),
}
# The relationship MERGE statements: which parameter holds the far ids, and the direction.
_MERGES = {
    "members": ("MEMBER_OF", "member_id", False),
    "groups": ("MEMBER_OF", "group_id", True),
    "aliases": ("ALIAS_OF", "alias_id", False),
    "parents": ("SUBLABEL_OF", "parent_id", True),
    "sublabels": ("SUBLABEL_OF", "sublabel_id", False),
}


class _Result:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    async def single(self) -> dict[str, Any] | None:
        return self.rows[0] if self.rows else None

    async def __aiter__(self) -> Any:
        for row in self.rows:
            yield row


class EdgeGraph:
    """A driver, session and transaction over one set of relationship edges."""

    def __init__(self, *edges: tuple[str, str, str], musicbrainz: tuple[tuple[str, str, str], ...] = ()) -> None:
        self.edges: dict[tuple[str, str, str], dict[str, Any]] = {edge: {} for edge in edges}
        for edge in musicbrainz:
            self.edges.setdefault(edge, {})["source"] = "musicbrainz"

    def session(self, **_: Any) -> EdgeGraph:
        return self

    async def __aenter__(self) -> EdgeGraph:
        return self

    async def __aexit__(self, *_: Any) -> None:
        return None

    async def execute_write(self, work: Any) -> Any:
        return await work(self)

    def _merge(self, cypher: str, rel_type: str, record_id: str, other_id: str, outgoing: bool) -> None:
        start, end = (record_id, other_id) if outgoing else (other_id, record_id)
        properties = self.edges.setdefault((start, rel_type, end), {})
        if "REMOVE r.mb_created" in cypher:
            properties.pop("mb_created", None)

    async def run(self, cypher: str, **parameters: Any) -> _Result:
        if cypher in _PRUNES:
            rel_type, outgoing = _PRUNES[cypher]
            for record in parameters["records"]:
                for edge in list(self.edges):
                    start, edge_type, end = edge
                    node, other = (start, end) if outgoing else (end, start)
                    if edge_type != rel_type or node != record["key"] or other in record["keep"]:
                        continue
                    if rel_type == "MEMBER_OF" and self.edges[edge].get("source") == "musicbrainz":
                        self.edges[edge]["mb_created"] = True
                    else:
                        del self.edges[edge]
            return _Result([])
        statement = re.search(r"-\[r?:(MEMBER_OF|ALIAS_OF|SUBLABEL_OF)\]", cypher)
        if statement is None:
            return _Result([])
        if "p_id" in parameters:
            self._merge(cypher, "SUBLABEL_OF", parameters["id"], parameters["p_id"], True)
            return _Result([])
        name, rows = next((key, value) for key, value in parameters.items() if isinstance(value, list))
        rel_type, far_key, outgoing = _MERGES[name]
        owner = "label_id" if rel_type == "SUBLABEL_OF" else "artist_id"
        for row in rows:
            # A batch row names both ends; a single-record row is the reference itself.
            record_id, other_id = (row[owner], row[far_key]) if far_key in row else (parameters[owner], row["id"])
            self._merge(cypher, rel_type, record_id, other_id, outgoing)
        return _Result([])


def _refs(*ids: str) -> list[dict[str, str]]:
    return [{"id": reference} for reference in ids]


async def _single(graph: EdgeGraph, data_type: str, record: dict[str, Any]) -> None:
    process = {"artists": process_artist, "labels": process_label}[data_type]
    assert await process(graph, record) is True


async def _batch(graph: EdgeGraph, data_type: str, *records: dict[str, Any]) -> None:
    messages = [PendingMessage(data_type, record, AsyncMock(), AsyncMock()) for record in records]
    await Neo4jBatchProjector(graph).write(data_type, messages)


@pytest.fixture(params=["single", "batch"])
def write(request: pytest.FixtureRequest) -> Any:
    """Deliver one record through each write path."""
    return _single if request.param == "single" else _batch


def _artist(artist_id: str = "3", **lists: list[dict[str, str]]) -> dict[str, Any]:
    return {"id": artist_id, "name": "Band", "sha256": "new", **lists}


def _label(label_id: str = "L", **fields: Any) -> dict[str, Any]:
    return {"id": label_id, "name": "Label", "sha256": "new", **fields}


@pytest.mark.asyncio
async def test_dropped_member_is_removed(write: Any) -> None:
    """The reported case: members [10, 11] become [10]."""
    graph = EdgeGraph(("10", "MEMBER_OF", "3"), ("11", "MEMBER_OF", "3"))

    await write(graph, "artists", _artist(members=_refs("10")))

    assert set(graph.edges) == {("10", "MEMBER_OF", "3")}


@pytest.mark.asyncio
async def test_dropped_group_and_alias_are_removed(write: Any) -> None:
    graph = EdgeGraph(("3", "MEMBER_OF", "20"), ("3", "MEMBER_OF", "21"), ("30", "ALIAS_OF", "3"))

    await write(graph, "artists", _artist(groups=_refs("20")))

    assert set(graph.edges) == {("3", "MEMBER_OF", "20")}


@pytest.mark.asyncio
async def test_artist_prune_leaves_what_the_record_does_not_own(write: Any) -> None:
    """The other direction of an alias pair, and other artists' memberships, stay."""
    untouched = [("3", "ALIAS_OF", "30"), ("10", "MEMBER_OF", "4")]
    graph = EdgeGraph(*untouched)

    await write(graph, "artists", _artist())

    assert set(graph.edges) == set(untouched)


@pytest.mark.asyncio
async def test_changed_parent_label_replaces_the_old_edge(write: Any) -> None:
    graph = EdgeGraph(("L", "SUBLABEL_OF", "old"), ("s1", "SUBLABEL_OF", "L"), ("s2", "SUBLABEL_OF", "L"))

    await write(graph, "labels", _label(parentLabel={"id": "new"}, sublabels=_refs("s1")))

    assert set(graph.edges) == {("L", "SUBLABEL_OF", "new"), ("s1", "SUBLABEL_OF", "L")}


@pytest.mark.asyncio
async def test_label_with_no_hierarchy_left_loses_both_directions(write: Any) -> None:
    graph = EdgeGraph(("L", "SUBLABEL_OF", "old"), ("s1", "SUBLABEL_OF", "L"))

    await write(graph, "labels", _label())

    assert not graph.edges


@pytest.mark.asyncio
async def test_dropped_membership_musicbrainz_asserts_is_kept_and_handed_over(write: Any) -> None:
    edge = ("11", "MEMBER_OF", "3")
    graph = EdgeGraph(musicbrainz=(edge,))

    await write(graph, "artists", _artist(members=_refs("10")))

    # MusicBrainz is now its only claimant, so its withdrawal sweep may delete it.
    assert graph.edges[edge] == {"source": "musicbrainz", "mb_created": True}


@pytest.mark.asyncio
@pytest.mark.parametrize(("field", "edge"), [("members", ("11", "MEMBER_OF", "3")), ("groups", ("3", "MEMBER_OF", "11"))])
async def test_asserting_a_musicbrainz_membership_stops_musicbrainz_deleting_it(write: Any, field: str, edge: tuple[str, str, str]) -> None:
    graph = EdgeGraph(musicbrainz=(edge,))
    graph.edges[edge]["mb_created"] = True

    await write(graph, "artists", _artist(**{field: _refs("11")}))

    assert graph.edges[edge] == {"source": "musicbrainz"}


@pytest.mark.asyncio
async def test_batch_keeps_an_edge_another_record_in_it_still_lists() -> None:
    """Both ends in one batch: all prunes run before any merge."""
    graph = EdgeGraph(("10", "MEMBER_OF", "3"))

    await _batch(graph, "artists", _artist("10", groups=_refs("3")), _artist("3"))

    assert set(graph.edges) == {("10", "MEMBER_OF", "3")}
