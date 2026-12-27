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


# statement -> (relationship type, whether the record's node is the edge's start,
# the flag of the record's own end, the flag of the other end; none for ALIAS_OF)
_PRUNES = {
    PRUNE_MEMBERS_CYPHER: ("MEMBER_OF", False, "listed_by_group", "listed_by_member"),
    PRUNE_GROUPS_CYPHER: ("MEMBER_OF", True, "listed_by_member", "listed_by_group"),
    PRUNE_ALIASES_CYPHER: ("ALIAS_OF", False, None, None),
    PRUNE_PARENT_LABEL_CYPHER: ("SUBLABEL_OF", True, "listed_by_child", "listed_by_parent"),
    PRUNE_SUBLABELS_CYPHER: ("SUBLABEL_OF", False, "listed_by_parent", "listed_by_child"),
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

    def __init__(
        self,
        *edges: tuple[str, str, str],
        musicbrainz: tuple[tuple[str, str, str], ...] = (),
        flagged: dict[tuple[str, str, str], tuple[str, ...]] | None = None,
    ) -> None:
        """``edges`` are legacy (no flags); ``flagged`` maps an edge to the flags it carries."""
        self.edges: dict[tuple[str, str, str], dict[str, Any]] = {edge: {} for edge in edges}
        for edge, flags in (flagged or {}).items():
            self.edges[edge] = dict.fromkeys(flags, True)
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
        # The statement's own text says which flag it sets.
        if flag := re.search(r"SET r\.(listed_by_\w+) = true", cypher):
            properties[flag.group(1)] = True
        if "REMOVE r.mb_created" in cypher:
            properties.pop("mb_created", None)

    async def run(self, cypher: str, **parameters: Any) -> _Result:
        if cypher in _PRUNES:
            rel_type, outgoing, own, other = _PRUNES[cypher]
            for record in parameters["records"]:
                for edge in list(self.edges):
                    start, edge_type, end = edge
                    node, far = (start, end) if outgoing else (end, start)
                    if edge_type != rel_type or node != record["key"] or far in record["keep"]:
                        continue
                    properties = self.edges[edge]
                    if own is not None:
                        properties.pop(own, None)
                        if properties.get(other):
                            continue
                    if properties.get("source") == "musicbrainz":
                        properties["mb_created"] = True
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

    await write(graph, "artists", _artist(groups=_refs("20"), aliases=[]))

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


def _ends(order: str, group: dict[str, Any], member: dict[str, Any]) -> list[dict[str, Any]]:
    return [group, member] if order == "group-first" else [member, group]


ORDERS = pytest.mark.parametrize("order", ["group-first", "member-first"])
MEMBERSHIP = ("M", "MEMBER_OF", "G")
GROUP_RECORD = {"id": "G", "name": "Group", "sha256": "new"}
MEMBER_RECORD = {"id": "M", "name": "Member", "sha256": "new"}


@pytest.mark.asyncio
@ORDERS
async def test_membership_one_end_lists_survives_the_silent_other_end_in_either_order(write: Any, order: str) -> None:
    """The group lists the member; the member's record has no `groups` key: the edge stays."""
    graph = EdgeGraph()

    for record in _ends(order, {**GROUP_RECORD, "members": _refs("M")}, MEMBER_RECORD):
        await write(graph, "artists", record)

    assert graph.edges == {MEMBERSHIP: {"listed_by_group": True}}


@pytest.mark.asyncio
@ORDERS
async def test_last_member_removed_on_both_ends_with_the_keys_missing_deletes_the_edge(write: Any, order: str) -> None:
    graph = EdgeGraph(flagged={MEMBERSHIP: ("listed_by_group", "listed_by_member")})

    for record in _ends(order, GROUP_RECORD, MEMBER_RECORD):
        await write(graph, "artists", record)

    assert not graph.edges


@pytest.mark.asyncio
async def test_membership_removed_on_one_end_only_stays_until_the_other_end_drops_it(write: Any) -> None:
    graph = EdgeGraph(flagged={MEMBERSHIP: ("listed_by_group", "listed_by_member")})

    await write(graph, "artists", GROUP_RECORD)
    assert graph.edges == {MEMBERSHIP: {"listed_by_member": True}}

    await write(graph, "artists", MEMBER_RECORD)
    assert not graph.edges


@pytest.mark.asyncio
@ORDERS
async def test_a_legacy_membership_ends_right_once_both_ends_are_reprojected(write: Any, order: str) -> None:
    """An edge written before the flags: kept when one end lists it, gone when neither does."""
    listed = EdgeGraph(MEMBERSHIP)
    for record in _ends(order, {**GROUP_RECORD, "members": _refs("M")}, MEMBER_RECORD):
        await write(listed, "artists", record)
    assert listed.edges == {MEMBERSHIP: {"listed_by_group": True}}

    unlisted = EdgeGraph(MEMBERSHIP)
    for record in _ends(order, GROUP_RECORD, MEMBER_RECORD):
        await write(unlisted, "artists", record)
    assert not unlisted.edges


@pytest.mark.asyncio
async def test_one_batch_holding_both_ends_keeps_what_either_lists() -> None:
    graph = EdgeGraph(MEMBERSHIP, ("M2", "MEMBER_OF", "G"), ("M3", "MEMBER_OF", "G"))

    await _batch(
        graph,
        "artists",
        {**GROUP_RECORD, "members": _refs("M")},
        {**MEMBER_RECORD, "groups": []},
        {"id": "M2", "sha256": "new"},
        {"id": "M3", "sha256": "new", "groups": _refs("G")},
    )

    assert set(graph.edges) == {MEMBERSHIP, ("M3", "MEMBER_OF", "G")}


@pytest.mark.asyncio
async def test_a_membership_musicbrainz_asserts_is_never_deleted_and_is_handed_over_at_the_last_end(write: Any) -> None:
    graph = EdgeGraph(musicbrainz=(MEMBERSHIP,), flagged={})
    graph.edges[MEMBERSHIP].update(listed_by_group=True, listed_by_member=True)

    await write(graph, "artists", GROUP_RECORD)
    # The member's record still lists it: Discogs still asserts it, so MusicBrainz may not delete it.
    assert graph.edges[MEMBERSHIP] == {"source": "musicbrainz", "listed_by_member": True}

    await write(graph, "artists", MEMBER_RECORD)
    assert graph.edges[MEMBERSHIP] == {"source": "musicbrainz", "mb_created": True}


@pytest.mark.asyncio
@ORDERS
async def test_sublabel_hierarchy_follows_the_same_rule(write: Any, order: str) -> None:
    parent = {"id": "P", "name": "Parent", "sha256": "new"}
    child = {"id": "C", "name": "Child", "sha256": "new"}
    edge = ("C", "SUBLABEL_OF", "P")

    graph = EdgeGraph()
    for record in _ends(order, {**parent, "sublabels": _refs("C")}, child):
        await write(graph, "labels", record)
    assert graph.edges == {edge: {"listed_by_parent": True}}

    graph = EdgeGraph(flagged={edge: ("listed_by_parent", "listed_by_child")})
    await write(graph, "labels", parent)
    assert graph.edges == {edge: {"listed_by_child": True}}
    await write(graph, "labels", child)
    assert not graph.edges

    legacy = EdgeGraph(edge)
    for record in _ends(order, parent, child):
        await write(legacy, "labels", record)
    assert not legacy.edges


@pytest.mark.asyncio
async def test_an_alias_is_asserted_by_one_record_so_a_missing_key_withdraws_it(write: Any) -> None:
    graph = EdgeGraph(("30", "ALIAS_OF", "3"))

    await write(graph, "artists", _artist())

    assert not graph.edges


@pytest.mark.asyncio
async def test_integer_reference_ids_merge_onto_the_text_keyed_nodes(write: Any) -> None:
    """A member listed as the JSON integer 10 is the artist "10", and its prune keeps it."""
    graph = EdgeGraph(("10", "MEMBER_OF", "3"))

    await write(graph, "artists", _artist(members=[{"id": 10}, {"id": 11}]))

    assert set(graph.edges) == {("10", "MEMBER_OF", "3"), ("11", "MEMBER_OF", "3")}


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

    flag = "listed_by_group" if field == "members" else "listed_by_member"
    assert graph.edges[edge] == {"source": "musicbrainz", flag: True}


@pytest.mark.asyncio
async def test_batch_keeps_an_edge_another_record_in_it_still_lists() -> None:
    """Both ends in one batch: all prunes run before any merge."""
    graph = EdgeGraph(("10", "MEMBER_OF", "3"))

    await _batch(graph, "artists", _artist("10", groups=_refs("3")), _artist("3"))

    assert set(graph.edges) == {("10", "MEMBER_OF", "3")}
