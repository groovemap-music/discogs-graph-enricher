"""An older copy of a record must never overwrite the newer one the graph holds.

E3: the graph holds a record written from a newer dump, and an older copy arrives (a
dead-letter replay, or a delivery held across dumps). E4: two copies of one record in
the same batch. Both ran through the real batch projector, which records the Cypher it
sends to a fake session instead of Neo4j.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock

import pytest
from common.delivery import Settlement
from structlog.testing import capture_logs

from graphinator.batch_processor import Neo4jBatchProcessor, PendingMessage
from graphinator.batch_projection import Neo4jBatchProjector
from graphinator.entity_projection import process_artist, process_label, process_master, process_release
from graphinator.record_version import (
    PROJECTION_VERSION,
    STORED_STATE_COLUMNS,
    Decision,
    InvalidDumpVersionError,
    decide,
    has_invalid_dump_version,
    latest_per_id,
    record_dump_version,
    reset_unversioned_skip_counts,
    unversioned_skip_counts,
)


if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable


OLD, NEW = "20261101", "20261201"

NODE_WRITES = {
    "artists": "MERGE (a:Artist {id: artist.id})",
    "labels": "MERGE (l:Label {id: label.id})",
    "masters": "MERGE (m:Master {id: master.id})",
    "releases": "MERGE (r:Release {id: release.id})",
}
NODE_ROWS = {"artists": "artists", "labels": "labels", "masters": "masters", "releases": "releases"}


class _Rows:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = iter(rows)

    def __aiter__(self) -> _Rows:
        return self

    async def __anext__(self) -> dict[str, Any]:
        try:
            return next(self._rows)
        except StopIteration:
            raise StopAsyncIteration from None


class RecordingTx:
    """Collects every statement a write transaction sends."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def run(self, query: str, **parameters: Any) -> _Rows:
        self.calls.append((query, parameters))
        return _Rows([])

    def rows(self, fragment: str, key: str) -> list[dict[str, Any]]:
        """Rows of every statement containing ``fragment``, in call order."""
        return [row for query, parameters in self.calls if fragment in query for row in parameters[key]]


Stored = tuple[str | None, str | None] | tuple[str | None, str | None, Any]


def stored_row(stored: Stored | None) -> dict[str, Any]:
    """The gate's columns for a stored node; a node is current unless told otherwise."""
    if stored is None:
        return {"hash": None, "version": None, "projection": None}
    hash_, version, *rest = stored
    return {"hash": hash_, "version": version, "projection": rest[0] if rest else PROJECTION_VERSION}


class FakeGraph:
    """A driver whose reads answer from ``stored`` and whose writes are recorded.

    ``stored`` maps an id to ``(hash, dump_version)`` for a node the current projection
    wrote, or ``(hash, dump_version, projection_version)``.
    """

    def __init__(self, stored: dict[str, Stored] | None = None) -> None:
        self.stored = stored or {}
        self.tx = RecordingTx()

    @asynccontextmanager
    async def session(self, database: str) -> AsyncIterator[FakeGraph]:
        assert database == "neo4j"
        yield self

    async def run(self, query: str, **parameters: Any) -> _Rows:
        assert "sha256 AS hash" in query
        assert "projection_version AS projection" in query
        return _Rows([{"id": i, **stored_row(self.stored.get(str(i)))} for i in parameters["ids"]])

    async def execute_write(self, work: Callable[[RecordingTx], Awaitable[Any]]) -> Any:
        return await work(self.tx)


def message(data_type: str, data: dict[str, Any]) -> PendingMessage:
    return PendingMessage(data_type, data, AsyncMock(), AsyncMock())


def record(data_type: str, record_id: str, sha256: str, version: Any = None, **fields: Any) -> dict[str, Any]:
    data: dict[str, Any] = {"id": record_id, "sha256": sha256, **fields}
    data["title" if data_type in {"masters", "releases"} else "name"] = f"{sha256} {data_type}"
    if version is not None:
        data["dump_version"] = version
    return data


async def project(graph: FakeGraph, data_type: str, *records: dict[str, Any]) -> list[Settlement]:
    results = await Neo4jBatchProjector(graph).write(data_type, [message(data_type, data) for data in records])
    return [result.settlement for result in results]


class TestOlderCopyAfterNewer:
    """E3: the graph holds a newer version and an older copy is delivered."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data_type", ["artists", "labels", "masters", "releases"])
    async def test_an_older_copy_writes_nothing(self, data_type: str) -> None:
        graph = FakeGraph({"7": ("h-new", NEW)})

        settlements = await project(graph, data_type, record(data_type, "7", "h-old", OLD, genres=["Rock"]))

        # Acknowledged (a newer copy already wrote the node), and the graph is untouched:
        # no node SET and no prune of the newer edges.
        assert settlements == [Settlement.ACK]
        assert projection_calls(graph.tx.calls) == []

    @pytest.mark.asyncio
    async def test_an_unversioned_copy_cannot_overwrite_a_versioned_node(self) -> None:
        graph = FakeGraph({"7": ("h-new", NEW)})

        assert await project(graph, "releases", record("releases", "7", "h-old")) == [Settlement.ACK]
        assert projection_calls(graph.tx.calls) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data_type", ["artists", "labels", "masters", "releases"])
    async def test_a_newer_copy_writes_and_stamps_its_version(self, data_type: str) -> None:
        graph = FakeGraph({"7": ("h-old", OLD)})

        assert await project(graph, data_type, record(data_type, "7", "h-new", NEW)) == [Settlement.ACK]

        [written] = graph.tx.rows(NODE_WRITES[data_type], NODE_ROWS[data_type])
        assert (written["sha256"], written["dump_version"]) == ("h-new", NEW)
        assert any("dump_version = " in query for query, _ in graph.tx.calls if NODE_WRITES[data_type] in query)

    @pytest.mark.asyncio
    async def test_a_newer_dump_with_unchanged_content_writes_nothing(self) -> None:
        graph = FakeGraph({"7": ("h", OLD)})

        assert await project(graph, "releases", record("releases", "7", "h", NEW)) == [Settlement.ACK]
        assert projection_calls(graph.tx.calls) == []

    @pytest.mark.asyncio
    async def test_the_same_dump_with_different_content_still_writes(self) -> None:
        graph = FakeGraph({"7": ("h-a", NEW)})

        await project(graph, "releases", record("releases", "7", "h-b", NEW))

        assert [row["sha256"] for row in graph.tx.rows(NODE_WRITES["releases"], "releases")] == ["h-b"]

    @pytest.mark.asyncio
    async def test_unversioned_records_keep_the_hash_gate(self) -> None:
        graph = FakeGraph({"7": ("h-a", None), "8": ("h-same", None)})

        await project(graph, "releases", record("releases", "7", "h-b"), record("releases", "8", "h-same"))

        [written] = graph.tx.rows(NODE_WRITES["releases"], "releases")
        assert (written["id"], written["dump_version"]) == ("7", None)

    @pytest.mark.asyncio
    async def test_an_unchanged_legacy_node_is_stamped_without_rewriting_it(self) -> None:
        graph = FakeGraph({"7": ("h", None)})

        assert await project(graph, "artists", record("artists", "7", "h", NEW)) == [Settlement.ACK]

        [(query, parameters)] = projection_calls(graph.tx.calls)
        assert "SET n.dump_version = row.dump_version" in query
        assert "n.dump_version IS NULL" in query
        assert parameters == {"rows": [{"id": "7", "dump_version": NEW}]}

    @pytest.mark.asyncio
    async def test_an_integer_dump_version_is_stored_as_text(self) -> None:
        graph = FakeGraph()

        await project(graph, "labels", record("labels", "7", "h", int(NEW)))

        [written] = graph.tx.rows(NODE_WRITES["labels"], "labels")
        assert written["dump_version"] == NEW


class TestUnversionedChanges:
    """F6: a producer that stops stamping dump_version must not freeze the graph silently."""

    @pytest.fixture(autouse=True)
    def _fresh_counts(self) -> None:
        reset_unversioned_skip_counts()

    @pytest.mark.asyncio
    async def test_the_batch_path_counts_and_warns_about_changed_unversioned_copies(self) -> None:
        graph = FakeGraph({"7": ("h-new", NEW), "8": ("h-same", NEW), "9": ("h-old", OLD)})

        with capture_logs() as logs:
            settlements = await project(
                graph,
                "releases",
                record("releases", "7", "h-changed"),
                record("releases", "8", "h-same"),
                record("releases", "9", "h-stale", "20261001"),
            )

        assert settlements == [Settlement.ACK] * 3
        assert graph.tx.rows(NODE_WRITES["releases"], "releases") == []
        # Only the changed, unversioned copy counts: the unchanged one and the stale replay do not.
        assert unversioned_skip_counts() == {"Release": 1}
        [warning] = [entry for entry in logs if entry["log_level"] == "warning"]
        assert "no dump_version" in warning["event"]
        assert (warning["label"], warning["skipped"], warning["total"]) == ("Release", 1, 1)

        await project(graph, "releases", record("releases", "7", "h-changed-again"))
        assert unversioned_skip_counts() == {"Release": 2}

    @pytest.mark.asyncio
    async def test_unversioned_copies_of_unversioned_nodes_are_not_counted(self) -> None:
        graph = FakeGraph({"7": ("h-a", None)})

        await project(graph, "artists", record("artists", "7", "h-b"))

        assert [row["sha256"] for row in graph.tx.rows(NODE_WRITES["artists"], "artists")] == ["h-b"]
        assert unversioned_skip_counts() == {}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data_type", ["artists", "labels", "masters", "releases"])
    async def test_the_single_record_path_counts_and_warns(self, data_type: str) -> None:
        tx = SingleRecordTx(("h-new", NEW))

        with capture_logs() as logs:
            assert await SINGLE[data_type](tx, record(data_type, "7", "h-changed")) is False

        assert len(projection_calls(tx.calls)) == 1, "only the gate read"
        label = data_type[:-1].capitalize()
        assert unversioned_skip_counts() == {label: 1}
        [warning] = [entry for entry in logs if entry["log_level"] == "warning"]
        assert (warning["label"], warning["record_id"], warning["total"]) == (label, "7", 1)

    def test_health_reports_the_counts(self) -> None:
        import graphinator.graphinator as service
        from graphinator.record_version import count_unversioned_skips

        assert service.get_health_data()["unversioned_changes_skipped"] == {}
        count_unversioned_skips("Master", 3)
        assert service.get_health_data()["unversioned_changes_skipped"] == {"Master": 3}


def test_the_gate_compares_with_the_newest_dump_that_confirmed_the_node() -> None:
    """F2: the stored version the gate reads is the later of dump_version and last_seen_dump."""
    assert "n.last_seen_dump" in STORED_STATE_COLUMNS
    assert STORED_STATE_COLUMNS.count(" AS version") == 1


class TestTwoCopiesInOneBatch:
    """E4: two versions of release 9 in one batch."""

    @staticmethod
    def release(sha256: str, version: str | None, artist: str, genre: str) -> dict[str, Any]:
        return record("releases", "9", sha256, version, artists=[{"id": artist}], genres=[genre], formats=[])

    @pytest.mark.asyncio
    @pytest.mark.parametrize("newest_last", [True, False])
    async def test_only_the_newest_copy_is_written(self, newest_last: bool) -> None:
        old, new = self.release("h1", OLD, "1", "Rock"), self.release("h2", NEW, "2", "Jazz")
        graph = FakeGraph()

        settlements = await project(graph, "releases", *([old, new] if newest_last else [new, old]))

        assert settlements == [Settlement.ACK, Settlement.ACK]
        assert [(row["sha256"], row["dump_version"]) for row in graph.tx.rows(NODE_WRITES["releases"], "releases")] == [("h2", NEW)]
        assert graph.tx.rows("MERGE (r)-[:BY]->(a)", "artists") == [{"release_id": "9", "artist_id": "2", "artist_name": None}]
        assert graph.tx.rows("MERGE (r)-[:IS]->(g)", "genres") == [{"release_id": "9", "genre": "Jazz"}]
        [keep] = graph.tx.rows("MATCH (:Release {id: record.key})-[rel:BY|ON|DERIVED_FROM|IS]->(t)", "records")
        assert (keep["artists"], keep["genres"]) == (["2"], ["Jazz"])

    @pytest.mark.asyncio
    async def test_without_versions_the_last_delivered_copy_wins(self) -> None:
        graph = FakeGraph()

        await project(graph, "releases", self.release("h1", None, "1", "Rock"), self.release("h2", None, "2", "Jazz"))

        assert [row["sha256"] for row in graph.tx.rows(NODE_WRITES["releases"], "releases")] == ["h2"]
        assert graph.tx.rows("MERGE (r)-[:IS]->(g)", "genres") == [{"release_id": "9", "genre": "Jazz"}]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data_type", ["artists", "labels", "masters"])
    async def test_every_entity_keeps_one_copy_per_id(self, data_type: str) -> None:
        graph = FakeGraph()

        await project(graph, data_type, record(data_type, "9", "h2", NEW), record(data_type, "9", "h1", OLD), record(data_type, "10", "h3", OLD))

        assert [(row["id"], row["sha256"]) for row in graph.tx.rows(NODE_WRITES[data_type], NODE_ROWS[data_type])] == [("9", "h2"), ("10", "h3")]


class TestMalformedVersion:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("data_type", ["artists", "labels", "masters", "releases"])
    async def test_a_malformed_version_is_rejected_and_the_rest_written(self, data_type: str) -> None:
        graph = FakeGraph()

        settlements = await project(graph, data_type, record(data_type, "1", "h", "2026-12-01"), record(data_type, "2", "h", NEW))

        assert settlements == [Settlement.REJECT, Settlement.ACK]
        assert [row["id"] for row in graph.tx.rows(NODE_WRITES[data_type], NODE_ROWS[data_type])] == ["2"]

    @pytest.mark.asyncio
    async def test_intake_dead_letters_a_malformed_version(self) -> None:
        processor = Neo4jBatchProcessor(FakeGraph())
        nack = AsyncMock()

        accepted = await processor.add_message("releases", {"id": "1", "sha256": "h", "dump_version": "latest"}, AsyncMock(), nack)

        assert accepted is False
        nack.assert_awaited_once()


class _SingleResult:
    def __init__(self, row: dict[str, Any] | None) -> None:
        self.row = row

    async def single(self) -> dict[str, Any] | None:
        return self.row


class SingleRecordTx(RecordingTx):
    """A transaction whose first statement, the hash read, returns the stored node."""

    def __init__(self, stored: Stored | None) -> None:
        super().__init__()
        self.stored = stored

    async def run(self, query: str, **parameters: Any) -> Any:  # type: ignore[override]
        self.calls.append((query, parameters))
        if "sha256 AS hash" in query:
            assert "projection_version AS projection" in query
            return _SingleResult(None if self.stored is None else stored_row(self.stored))
        return _SingleResult(None)


SINGLE = {"artists": process_artist, "labels": process_label, "masters": process_master, "releases": process_release}


def projection_calls(calls: list[Any]) -> list[Any]:
    """The calls that are not the last_seen_dump stamp every delivered record also gets."""
    return [call for call in calls if "SET n.last_seen_dump" not in call[0]]


class TestSingleRecordPath:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("data_type", ["artists", "labels", "masters", "releases"])
    async def test_an_older_copy_writes_nothing(self, data_type: str) -> None:
        tx = SingleRecordTx(("h-new", NEW))

        assert await SINGLE[data_type](tx, record(data_type, "7", "h-old", OLD, genres=["Rock"])) is False
        assert len(projection_calls(tx.calls)) == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data_type", ["artists", "labels", "masters", "releases"])
    async def test_a_newer_copy_writes_its_version(self, data_type: str) -> None:
        tx = SingleRecordTx(("h-old", OLD))

        assert await SINGLE[data_type](tx, record(data_type, "7", "h-new", NEW)) is True
        node_write = tx.calls[1]
        assert f"dump_version = {data_type[:-1]}.dump_version" in node_write[0]
        (row,) = node_write[1][data_type]
        assert row["dump_version"] == NEW

    @pytest.mark.asyncio
    async def test_an_unchanged_legacy_node_is_stamped(self) -> None:
        tx = SingleRecordTx(("h", None))

        assert await process_label(tx, record("labels", "7", "h", NEW)) is False
        [_, (query, parameters), _seen] = tx.calls
        assert "SET n.dump_version = row.dump_version" in query
        assert parameters == {"rows": [{"id": "7", "dump_version": NEW}]}

    @pytest.mark.asyncio
    async def test_a_missing_node_is_written(self) -> None:
        tx = SingleRecordTx(None)

        assert await process_artist(tx, record("artists", "7", "h", NEW)) is True


class TestDecide:
    @pytest.mark.parametrize(
        ("stored", "incoming", "expected"),
        [
            ((None, None), ("h", None), Decision.WRITE),
            ((None, None), ("h", NEW), Decision.WRITE),
            (("h-new", NEW), ("h-old", OLD), Decision.SKIP),
            (("h-new", NEW), ("h-old", None), Decision.UNVERSIONED),
            (("h", NEW), ("h", None), Decision.SKIP),
            (("h-old", OLD), ("h-new", NEW), Decision.WRITE),
            (("h", OLD), ("h", NEW), Decision.SKIP),
            (("h-a", NEW), ("h-b", NEW), Decision.WRITE),
            (("h", NEW), ("h", NEW), Decision.SKIP),
            (("h-a", None), ("h-b", None), Decision.WRITE),
            (("h", None), ("h", None), Decision.SKIP),
            (("h-a", None), ("h-b", NEW), Decision.WRITE),
            (("h", None), ("h", NEW), Decision.STAMP),
        ],
    )
    def test_decision(self, stored: tuple[str | None, str | None], incoming: tuple[str, str | None], expected: Decision) -> None:
        assert decide(*stored, *incoming, stored_projection=PROJECTION_VERSION) is expected


class TestProjectionVersion:
    """F9: a projection fix must reach records whose content did not change.

    The hash covers the content only, so a node written by an older projection (before
    a fix to the edges or properties it writes) matched every later copy of the same
    record and was never written again. The stored projection version is part of the
    gate: a node an older projection wrote counts as changed.
    """

    OLDER = PROJECTION_VERSION - 1

    @pytest.mark.parametrize(
        ("stored", "incoming", "expected"),
        [
            # Written before the field existed, or by an older projection: re-project.
            (("h", NEW, None), ("h", NEW), Decision.WRITE),
            (("h", NEW, OLDER), ("h", NEW), Decision.WRITE),
            (("h", OLD, None), ("h", NEW), Decision.WRITE),
            (("h", None, None), ("h", None), Decision.WRITE),
            # A legacy node is re-projected (which stamps its version), not only stamped.
            (("h", None, None), ("h", NEW), Decision.WRITE),
            # Written by this projection, or a newer one after a rollback: unchanged.
            (("h", NEW, PROJECTION_VERSION), ("h", NEW), Decision.SKIP),
            (("h", NEW, PROJECTION_VERSION + 1), ("h", NEW), Decision.SKIP),
            (("h", None, PROJECTION_VERSION), ("h", NEW), Decision.STAMP),
            # A projection version that is not a number is not a current one.
            (("h", NEW, "1"), ("h", NEW), Decision.WRITE),
            (("h", NEW, True), ("h", NEW), Decision.WRITE),
            # The dump-version rules come first: an older or unversioned copy still
            # cannot rewrite a node a newer versioned copy wrote.
            (("h", NEW, None), ("h", OLD), Decision.SKIP),
            (("h", NEW, None), ("h", None), Decision.SKIP),
            # A stub carries no hash and is always written.
            ((None, None, None), ("h", NEW), Decision.WRITE),
        ],
    )
    def test_decision(self, stored: tuple[str | None, str | None, Any], incoming: tuple[str, str | None], expected: Decision) -> None:
        stored_hash, stored_version, stored_projection = stored
        assert decide(stored_hash, stored_version, *incoming, stored_projection=stored_projection) is expected

    @pytest.mark.asyncio
    @pytest.mark.parametrize("stored_projection", [None, OLDER])
    @pytest.mark.parametrize("data_type", ["artists", "labels", "masters", "releases"])
    async def test_the_batch_path_reprojects_an_unchanged_record_an_older_projection_wrote(self, data_type: str, stored_projection: Any) -> None:
        graph = FakeGraph({"7": ("h", NEW, stored_projection)})

        # An artist or label is pruned only for the lists its record carries.
        lists = {"artists": {"members": []}, "labels": {"sublabels": []}}.get(data_type, {})

        assert await project(graph, data_type, record(data_type, "7", "h", NEW, genres=["Jazz"], **lists)) == [Settlement.ACK]

        [written] = graph.tx.rows(NODE_WRITES[data_type], NODE_ROWS[data_type])
        assert (written["id"], written["sha256"]) == ("7", "h")
        [(query, parameters)] = [(q, p) for q, p in graph.tx.calls if NODE_WRITES[data_type] in q]
        assert "projection_version = $projection_version" in query
        assert parameters["projection_version"] == PROJECTION_VERSION
        # The whole projection runs again, prunes included, so a fix to the edges reaches it.
        assert any("DELETE rel" in q for q, _ in graph.tx.calls)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data_type", ["artists", "labels", "masters", "releases"])
    async def test_the_batch_path_skips_an_unchanged_record_this_projection_wrote(self, data_type: str) -> None:
        graph = FakeGraph({"7": ("h", NEW, PROJECTION_VERSION)})

        assert await project(graph, data_type, record(data_type, "7", "h", NEW)) == [Settlement.ACK]
        assert projection_calls(graph.tx.calls) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data_type", ["artists", "labels", "masters", "releases"])
    async def test_every_batch_node_write_records_the_projection_version(self, data_type: str) -> None:
        graph = FakeGraph()

        await project(graph, data_type, record(data_type, "7", "h", NEW))

        [(query, parameters)] = [(q, p) for q, p in graph.tx.calls if NODE_WRITES[data_type] in q]
        assert "projection_version = $projection_version" in query
        assert parameters["projection_version"] == PROJECTION_VERSION

    @pytest.mark.asyncio
    @pytest.mark.parametrize("stored_projection", [None, OLDER])
    @pytest.mark.parametrize("data_type", ["artists", "labels", "masters", "releases"])
    async def test_the_single_record_path_reprojects_an_unchanged_record_an_older_projection_wrote(
        self, data_type: str, stored_projection: Any
    ) -> None:
        tx = SingleRecordTx(("h", NEW, stored_projection))

        assert await SINGLE[data_type](tx, record(data_type, "7", "h", NEW)) is True
        query, parameters = tx.calls[1]
        assert NODE_WRITES[data_type] in query
        assert "projection_version = $projection_version" in query
        assert parameters["projection_version"] == PROJECTION_VERSION
        [written] = parameters[NODE_ROWS[data_type]]
        assert (written["id"], written["sha256"]) == ("7", "h")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data_type", ["artists", "labels", "masters", "releases"])
    async def test_the_single_record_path_skips_an_unchanged_record_this_projection_wrote(self, data_type: str) -> None:
        tx = SingleRecordTx(("h", NEW, PROJECTION_VERSION))

        assert await SINGLE[data_type](tx, record(data_type, "7", "h", NEW)) is False
        assert len(projection_calls(tx.calls)) == 1


class TestRecordDumpVersion:
    def test_absent(self) -> None:
        assert record_dump_version({"id": "1"}) is None
        assert has_invalid_dump_version({"id": "1"}) is False

    @pytest.mark.parametrize("value", [NEW, int(NEW)])
    def test_valid(self, value: Any) -> None:
        assert record_dump_version({"dump_version": value}) == NEW

    @pytest.mark.parametrize("value", ["2026-12-01", "", "latest", "202612011", True, 2026, 20261201.0, ["20261201"]])
    def test_malformed(self, value: Any) -> None:
        with pytest.raises(InvalidDumpVersionError):
            record_dump_version({"dump_version": value})
        assert has_invalid_dump_version({"dump_version": value}) is True


def test_latest_per_id_keeps_the_newest_then_the_last_delivered() -> None:
    copies = [
        {"id": "a", "dump_version": NEW, "n": 1},
        {"id": "a", "dump_version": OLD, "n": 2},
        {"id": 5, "n": 3},
        {"id": "5", "n": 4},
        {"id": "b", "n": 5},
        {"id": "b", "dump_version": OLD, "n": 6},
        {"id": "b", "n": 7},
    ]

    kept, superseded = latest_per_id(copies, lambda copy: copy)

    assert [copy["n"] for copy in kept] == [1, 4, 6]
    assert [copy["n"] for copy in superseded] == [2, 3, 5, 7]
