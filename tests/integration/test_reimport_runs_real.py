"""A second import of one dump version runs post-import maintenance once, after its own four markers.

Real Neo4j, the real latch, and the real ``check_file_completion``. Only the maintenance sweep is a
recorder, because what is timed is which marker triggers it and for which run. Covers a stamped and
an unstamped first import, a restart in the middle of a run, a late marker of an older run, and
latch data written by the release that had no run key.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from aio_pika.abc import AbstractIncomingMessage
from neo4j import AsyncDriver, AsyncGraphDatabase

from graphinator import graphinator
from graphinator.extraction_latch import ExtractionLatch
from graphinator.maintenance_paging import MaintenanceStopped


if TYPE_CHECKING:
    from collections.abc import AsyncIterator


pytestmark = pytest.mark.integration

# Preserved before the default suite fixture replaces them with in-memory stand-ins.
_REAL_IS_MAINTAINED = graphinator._is_extraction_maintained
_REAL_STAMP = graphinator._stamp_maintenance_success
_REAL_STORE_RANK_OF = graphinator._store_label_longevity_rank_of
_REAL_RECORD_FAILURE = graphinator._record_maintenance_failure

VERSION = "20261201"
TYPES = graphinator.DATA_TYPES
NOW = datetime.now(UTC)
RUN1 = (NOW - timedelta(days=20)).isoformat()
RUN2 = (NOW - timedelta(days=2)).isoformat()


@pytest_asyncio.fixture
async def stack(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[SimpleStack]:
    driver = AsyncGraphDatabase.driver(
        os.environ["NEO4J_URI"],
        auth=(os.environ.get("NEO4J_INTEGRATION_USER", "neo4j"), os.environ["NEO4J_INTEGRATION_PASSWORD"]),
    )
    await driver.verify_connectivity()
    start = MagicMock()
    monkeypatch.setattr(graphinator, "graph", driver)
    monkeypatch.setattr(graphinator, "batch_processor", None)
    monkeypatch.setattr(graphinator, "_is_extraction_maintained", _REAL_IS_MAINTAINED)
    monkeypatch.setattr(graphinator, "_stamp_maintenance_success", _REAL_STAMP)
    monkeypatch.setattr(graphinator, "start_post_import_maintenance", start)
    try:
        yield SimpleStack(driver, start, monkeypatch)
    finally:
        async with driver.session(database="neo4j") as session:
            await session.run("MATCH (node) DETACH DELETE node")
        await driver.close()


class SimpleStack:
    def __init__(self, driver: AsyncDriver, start: MagicMock, monkeypatch: pytest.MonkeyPatch) -> None:
        self.driver = driver
        self.start = start
        self.monkeypatch = monkeypatch
        self.restart()

    def restart(self) -> None:
        """A new process: an empty cache over the same durable nodes."""
        self.monkeypatch.setattr(graphinator, "latch", ExtractionLatch(lambda: self.driver))

    @property
    def triggered_runs(self) -> list[str]:
        return [call.kwargs["run"] for call in self.start.call_args_list]

    async def deliver(self, data_type: str, run: str | None) -> AsyncMock:
        message = AsyncMock(spec=AbstractIncomingMessage)
        data: dict[str, Any] = {"type": "extraction_complete", "version": VERSION}
        if run is not None:
            data["started_at"] = run
        assert await graphinator.check_file_completion(data, data_type, message) is True
        message.ack.assert_awaited_once()
        return message

    async def import_run(self, run: str, *, stamp: bool) -> None:
        for data_type in TYPES:
            await self.deliver(data_type, run)
        if stamp:
            await _REAL_STAMP(VERSION, run)
            await _REAL_STORE_RANK_OF(VERSION, 7, run)

    async def rows(self, query: str, **parameters: Any) -> list[dict[str, Any]]:
        async with self.driver.session(database="neo4j") as session:
            result = await session.run(query, **parameters)
            return [dict(row) async for row in result]

    async def legacy_node(self, signals: list[str], *, created_at: datetime, stamped: bool = False) -> None:
        await self.rows(
            "CREATE (:ExtractionCompletion {version: $version, signals: $signals, created_at: datetime($created_at), "
            "maintained_at: CASE WHEN $stamped THEN datetime() END})",
            version=VERSION,
            signals=signals,
            created_at=created_at.isoformat(),
            stamped=stamped,
        )

    async def node(self) -> dict[str, Any]:
        """The version's only node. More than one is the bug catalog-api cannot read around."""
        rows = await self.rows(
            "MATCH (m:ExtractionCompletion {version: $v}) "
            "RETURN m.run AS run, m.signals AS signals, m.maintained_at IS NOT NULL AS maintained, m.stats_version AS stats_version, "
            "m.label_longevity_rank_of AS rank_of, m.maintenance_status AS status",
            v=VERSION,
        )
        assert len(rows) == 1, rows
        return rows[0]

    async def catalog_api_reads(self) -> dict[str, Any]:
        """The state catalog-api's queries read: the newest node by version, and the node of the version."""
        newest = await self.rows(LABEL_STORED_NEWEST)
        series = await self.rows(SERIES_STORED_NEWEST)
        import_cache = await self.rows(IMPORT_CACHE_LATCH, version=VERSION)
        assert len(newest) == len(series) == len(import_cache) == 1
        return {"label": newest[0], "series": series[0], "import_cache": import_cache[0]}


# catalog-api api/queries/neo4j_queries.py (_LABEL_STORED_CYPHER, _STORED_SERIES) and api/import_cache.py (_GRAPH_LATCH).
# They take the node with the highest version, or the node of one version, as ONE row.
LABEL_STORED_NEWEST = """
CALL {
  OPTIONAL MATCH (m:ExtractionCompletion)
  WITH m ORDER BY m.version DESC LIMIT 1
  RETURN m.maintained_at IS NOT NULL AS maintained, m.stats_version AS stats_version,
         m.label_longevity_rank_of AS longevity_rank_of
}
RETURN maintained, stats_version, longevity_rank_of
"""
SERIES_STORED_NEWEST = """
CALL {
    OPTIONAL MATCH (m:ExtractionCompletion)
    WITH m ORDER BY m.version DESC LIMIT 1
    RETURN m.maintained_at IS NOT NULL AS maintained, m.stats_version AS stats_version
}
RETURN maintained, stats_version
"""
IMPORT_CACHE_LATCH = """
MATCH (m:ExtractionCompletion {version: $version})
RETURN coalesce(m.signals, []) AS signals, m.maintained_at IS NOT NULL AS maintained, m.stats_version AS stats_version
"""


@pytest.mark.asyncio
async def test_a_second_import_of_a_stamped_version_runs_maintenance_once_after_its_last_marker(stack: SimpleStack) -> None:
    await stack.import_run(RUN1, stamp=True)
    assert stack.triggered_runs == [RUN1]
    assert (await stack.catalog_api_reads())["label"] == {"maintained": True, "stats_version": graphinator.STATS_VERSION, "longevity_rank_of": 7}

    await stack.deliver(TYPES[0], RUN2)
    # One node, now describing run 2: no stamp, so catalog-api computes live until run 2 is stamped.
    node = await stack.node()
    assert (node["run"], node["signals"], node["maintained"], node["stats_version"], node["rank_of"]) == (RUN2, [TYPES[0]], False, None, None)
    reads = await stack.catalog_api_reads()
    assert reads["label"] == {"maintained": False, "stats_version": None, "longevity_rank_of": None}
    assert reads["series"] == {"maintained": False, "stats_version": None}
    assert reads["import_cache"] == {"signals": [TYPES[0]], "maintained": False, "stats_version": None}

    for data_type in TYPES[1:-1]:
        await stack.deliver(data_type, RUN2)
        assert stack.triggered_runs == [RUN1]
    await stack.deliver(TYPES[-1], RUN2)
    assert stack.triggered_runs == [RUN1, RUN2]

    await _REAL_STAMP(VERSION, RUN2)
    reads = await stack.catalog_api_reads()
    assert reads["series"] == {"maintained": True, "stats_version": graphinator.STATS_VERSION}
    assert sorted(reads["import_cache"]["signals"]) == sorted(TYPES)
    for data_type in TYPES:  # duplicates of the run's markers
        await stack.deliver(data_type, RUN2)
    assert stack.triggered_runs == [RUN1, RUN2]
    assert (await stack.node())["run"] == RUN2


@pytest.mark.asyncio
async def test_a_second_import_after_an_unstamped_first_one_does_not_fire_on_its_first_marker(stack: SimpleStack) -> None:
    await stack.import_run(RUN1, stamp=False)
    stack.start.reset_mock()

    for data_type in TYPES[:-1]:
        await stack.deliver(data_type, RUN2)
    assert stack.triggered_runs == []
    await stack.deliver(TYPES[-1], RUN2)
    assert stack.triggered_runs == [RUN2]
    assert (await stack.node())["run"] == RUN2


@pytest.mark.asyncio
async def test_a_restart_in_the_middle_of_a_run_keeps_its_markers(stack: SimpleStack) -> None:
    await stack.import_run(RUN1, stamp=True)
    await stack.deliver("artists", RUN2)
    await stack.deliver("labels", RUN2)
    stack.restart()
    await stack.deliver("masters", RUN2)
    assert stack.triggered_runs == [RUN1]
    await stack.deliver("releases", RUN2)
    assert stack.triggered_runs == [RUN1, RUN2]
    assert sorted((await stack.node())["signals"]) == sorted(TYPES)


@pytest.mark.asyncio
async def test_a_restart_after_the_last_marker_resumes_the_newest_run_only(stack: SimpleStack) -> None:
    await stack.import_run(RUN1, stamp=True)
    await stack.import_run(RUN2, stamp=False)
    stack.start.reset_mock()
    stack.restart()
    assert await graphinator.resume_pending_maintenance() is True
    assert stack.start.call_args.args == (VERSION,)
    assert stack.start.call_args.kwargs == {"run": RUN2}


@pytest.mark.asyncio
async def test_a_late_marker_of_an_older_run_changes_nothing(stack: SimpleStack) -> None:
    await stack.import_run(RUN1, stamp=True)
    await stack.deliver("artists", RUN2)
    before = await stack.node()
    stack.start.reset_mock()

    await stack.deliver("releases", RUN1)
    stack.restart()
    await stack.deliver("labels", RUN1)
    await stack.deliver("labels", None)  # no started_at is older than any run

    assert await stack.node() == before
    assert before["run"] == RUN2
    assert stack.triggered_runs == []


@pytest.mark.asyncio
async def test_a_stamp_of_an_older_run_cannot_land_on_the_newer_one(stack: SimpleStack) -> None:
    await stack.import_run(RUN1, stamp=False)
    await stack.deliver("artists", RUN2)

    with pytest.raises(MaintenanceStopped):
        await _REAL_STAMP(VERSION, RUN1)
    with pytest.raises(MaintenanceStopped):
        await _REAL_STORE_RANK_OF(VERSION, 9, RUN1)
    await _REAL_RECORD_FAILURE(VERSION, "late failure of run 1", RUN1)

    node = await stack.node()
    assert (node["run"], node["maintained"], node["rank_of"], node["status"]) == (RUN2, False, None, None)


@pytest.mark.asyncio
async def test_legacy_latch_data_stamped_by_the_released_version_does_not_block_the_next_import(stack: SimpleStack) -> None:
    await stack.legacy_node(list(TYPES), created_at=NOW - timedelta(days=20), stamped=True)

    for data_type in TYPES[:-1]:
        await stack.deliver(data_type, RUN2)
    assert stack.triggered_runs == []
    await stack.deliver(TYPES[-1], RUN2)
    assert stack.triggered_runs == [RUN2]
    node = await stack.node()
    assert (node["run"], node["maintained"]) == (RUN2, False)


@pytest.mark.asyncio
async def test_unfinished_legacy_data_is_inherited_by_the_run_that_was_in_progress(stack: SimpleStack) -> None:
    """The upgrade restarted the service in the middle of a run: its first three markers are in the old node."""
    await stack.legacy_node(["artists", "labels", "masters"], created_at=NOW - timedelta(hours=1))
    run = (NOW - timedelta(hours=5)).isoformat()

    await stack.deliver("releases", run)
    assert stack.triggered_runs == [run]
    node = await stack.node()
    assert (node["run"], sorted(node["signals"])) == (run, sorted(TYPES))


@pytest.mark.asyncio
async def test_unfinished_legacy_data_is_not_inherited_by_a_run_that_started_after_it(stack: SimpleStack) -> None:
    """An abandoned run left three signals; a re-import started later must not complete on its first marker."""
    await stack.legacy_node(["artists", "labels", "masters"], created_at=NOW - timedelta(days=20))

    await stack.deliver("artists", RUN2)
    assert stack.triggered_runs == []
    node = await stack.node()
    assert (node["run"], node["signals"]) == (RUN2, ["artists"])


@pytest.mark.asyncio
async def test_a_run_inside_the_clock_margin_of_the_legacy_node_is_not_inherited(stack: SimpleStack) -> None:
    """Err toward waiting: a start 1 minute before the node's first marker is inside the 5 minute margin."""
    created = NOW - timedelta(minutes=30)
    await stack.legacy_node(["artists", "labels", "masters"], created_at=created)

    await stack.deliver("releases", (created - timedelta(minutes=1)).isoformat())
    assert stack.triggered_runs == []
    assert (await stack.node())["signals"] == ["releases"]


@pytest.mark.asyncio
async def test_duplicate_legacy_nodes_are_inherited_together_or_not_at_all(stack: SimpleStack) -> None:
    await stack.legacy_node(["artists", "labels"], created_at=NOW - timedelta(hours=2))
    await stack.legacy_node(["masters"], created_at=NOW - timedelta(hours=1))
    run = (NOW - timedelta(hours=5)).isoformat()

    await stack.deliver("releases", run)
    assert stack.triggered_runs == [run]
    assert sorted((await stack.node())["signals"]) == sorted(TYPES)  # one node left, with all four

    # One of two duplicates stamped: that import finished, nothing is inherited, and no stamp is left behind.
    await stack.rows("MATCH (m:ExtractionCompletion) DETACH DELETE m")
    stack.start.reset_mock()
    stack.restart()
    await stack.legacy_node(["artists", "labels"], created_at=NOW - timedelta(hours=2))
    await stack.legacy_node(list(TYPES), created_at=NOW - timedelta(hours=1), stamped=True)
    await stack.deliver("releases", run)
    assert stack.triggered_runs == []
    node = await stack.node()
    assert (node["run"], node["signals"], node["maintained"]) == (run, ["releases"], False)


@pytest.mark.asyncio
async def test_duplicate_nodes_of_one_run_are_folded_into_one_and_the_stamp_is_kept(stack: SimpleStack) -> None:
    await stack.import_run(RUN1, stamp=True)
    await stack.rows(
        "MATCH (m:ExtractionCompletion {version: $v}) CREATE (:ExtractionCompletion {version: $v, run: $run, signals: ['artists']})",
        v=VERSION,
        run=RUN1,
    )
    stack.restart()

    await stack.deliver("artists", RUN1)  # same run: only a restart-proof fold, no reset

    node = await stack.node()
    assert (node["run"], node["maintained"]) == (RUN1, True)
