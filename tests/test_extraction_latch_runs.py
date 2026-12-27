"""The extraction_complete latch describes ONE run of a version: the marker's started_at.

A same-version re-import (DISCOGS_RELOAD_VERSION, a repair, a PROJECTION_VERSION re-import of the
current dump) is a new run: its maintenance runs once, after its own four markers, whether or not
the first import was stamped. A marker of an older run never touches a newer one. There is one
node per version, because readers (catalog-api) take the newest node by version.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from aio_pika.abc import AbstractIncomingMessage

import graphinator.graphinator as g
from graphinator import maintenance_paging
from graphinator.extraction_latch import LatchNode, plan_run, run_is_older


# Preserved before the suite-wide fixture replaces it with a mock.
_REAL_STAMP = g._stamp_maintenance_success

RUN1 = "2026-12-01T10:00:00Z"
RUN2 = "2026-12-20T09:30:00Z"
V = "20261201"
NOW = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)


def node(run: str = "", signals: set[str] | None = None, *, stamped: bool = False, created: datetime | None = NOW, ident: str = "n1") -> LatchNode:
    return LatchNode(ident, run, stamped, frozenset(signals or set()), created)


def test_run_ordering() -> None:
    assert run_is_older(RUN1, RUN2)
    assert not run_is_older(RUN2, RUN1)
    assert not run_is_older(RUN1, RUN1)
    assert not run_is_older("2026-12-01T11:00:00+01:00", RUN1)
    assert run_is_older("2026-12-01T10:00:00.123456789Z", "2026-12-01T10:00:01Z")
    assert run_is_older("", RUN1)
    assert not run_is_older(RUN1, "")


class TestPlanRun:
    def test_no_node_needs_nothing(self) -> None:
        assert plan_run([], RUN1).action == "keep"

    def test_same_run_keeps_and_folds_duplicates_into_the_stamped_node(self) -> None:
        plan = plan_run([node(RUN1, {"artists"}, ident="a"), node(RUN1, {"labels"}, stamped=True, ident="b")], RUN1)
        assert (plan.action, plan.primary, plan.others, plan.signals) == ("keep", "b", ("a",), {"artists", "labels"})

    def test_an_older_run_is_stale(self) -> None:
        assert plan_run([node(RUN2, {"artists"})], RUN1).action == "stale"

    def test_a_marker_without_started_at_is_stale_once_a_run_exists(self) -> None:
        assert plan_run([node(RUN1)], "").action == "stale"

    def test_a_newer_run_resets_the_node_and_deletes_duplicates(self) -> None:
        plan = plan_run([node(RUN1, stamped=True, ident="a"), node(RUN1, ident="b")], RUN2)
        assert (plan.action, plan.primary, plan.others) == ("reset", "a", ("b",))

    def test_a_stamped_legacy_node_is_history(self) -> None:
        plan = plan_run([node("", set(g.DATA_TYPES), stamped=True, created=NOW - timedelta(days=20))], RUN2)
        assert (plan.action, plan.reason) == ("reset", "")

    def test_an_unfinished_legacy_node_is_inherited_by_a_run_that_started_before_it(self) -> None:
        plan = plan_run([node("", {"artists", "labels", "masters"}, created=NOW)], (NOW - timedelta(hours=5)).isoformat())
        assert (plan.action, plan.signals) == ("adopt", {"artists", "labels", "masters"})

    def test_an_unfinished_legacy_node_is_not_inherited_by_a_run_that_started_after_it(self) -> None:
        plan = plan_run([node("", {"artists", "labels", "masters"}, created=NOW - timedelta(days=20))], RUN2)
        assert plan.action == "reset"
        assert plan.reason

    def test_a_run_inside_the_clock_margin_is_not_inherited(self) -> None:
        plan = plan_run([node("", {"artists"}, created=NOW)], (NOW - timedelta(minutes=1)).isoformat())
        assert (plan.action, bool(plan.reason)) == ("reset", True)

    def test_an_unparsable_run_is_not_inherited(self) -> None:
        assert plan_run([node("", {"artists"})], "not-a-time").action == "reset"

    def test_a_complete_unstamped_legacy_node_is_left_to_its_own_pass(self) -> None:
        plan = plan_run([node("", set(g.DATA_TYPES), created=NOW)], (NOW - timedelta(hours=5)).isoformat())
        assert (plan.action, plan.reason) == ("reset", "")

    def test_duplicate_legacy_nodes_are_inherited_together_or_not_at_all(self) -> None:
        run = (NOW - timedelta(hours=5)).isoformat()
        both = [node("", {"artists"}, created=NOW, ident="a"), node("", {"labels"}, created=NOW, ident="b")]
        plan = plan_run(both, run)
        assert (plan.action, plan.others, plan.signals) == ("adopt", ("b",), {"artists", "labels"})
        one_late = [both[0], node("", {"labels"}, created=NOW - timedelta(days=30), ident="b")]
        assert plan_run(one_late, run).action == "reset"
        stamped_twin = [both[0], node("", set(g.DATA_TYPES), stamped=True, ident="b")]
        assert plan_run(stamped_twin, run).action == "reset"


class RunStore:
    """In-memory stand-in for the version's :ExtractionCompletion node, with the real plan."""

    def __init__(self) -> None:
        self.nodes: dict[str, dict[str, Any]] = {}

    async def begin_run(self, version: str, run: str) -> bool:
        current = self.nodes.get(version)
        nodes = [] if current is None else [LatchNode("n", current["run"], current["stamped"], frozenset(current["signals"]), NOW)]
        plan = plan_run(nodes, run)
        if plan.action == "stale":
            return False
        if plan.action == "reset" and current is not None:
            current.update(run=run, signals=set(), stamped=False)
        elif plan.action == "adopt" and current is not None:
            current["run"] = run
        return True

    async def load(self, version: str, run: str = "") -> set[str]:
        current = self.nodes.get(version)
        return set(current["signals"]) if current is not None and current["run"] == run else set()

    async def persist(self, version: str, signals: set[str], run: str = "") -> None:
        current = self.nodes.setdefault(version, {"run": run, "signals": set(), "stamped": False})
        current["signals"] |= signals

    async def newest_run(self, version: str) -> str | None:
        return self.nodes[version]["run"] if version in self.nodes else None

    async def is_maintained(self, version: str, run: str = "") -> bool:
        current = self.nodes.get(version)
        return current is not None and current["run"] == run and current["stamped"]

    def stamp(self, version: str = V) -> None:
        self.nodes[version]["stamped"] = True


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> RunStore:
    fake = RunStore()
    for name in ("load", "persist", "newest_run", "begin_run"):
        monkeypatch.setattr(g.latch, name, getattr(fake, name))
    monkeypatch.setattr(g, "_is_extraction_maintained", fake.is_maintained)
    monkeypatch.setattr(g.latch, "signals", set())
    monkeypatch.setattr(g.latch, "version", None)
    monkeypatch.setattr(g.latch, "run", "")
    monkeypatch.setattr(g, "batch_processor", None)
    monkeypatch.setattr(g, "post_import_maintenance_task", None)
    monkeypatch.setattr(g, "pending_maintenance", None)
    monkeypatch.setattr(g, "running_maintenance", None)
    return fake


async def deliver(data_type: str, run: str | None, version: str = V) -> AsyncMock:
    message = AsyncMock(spec=AbstractIncomingMessage)
    data: dict[str, Any] = {"type": "extraction_complete", "version": version}
    if run is not None:
        data["started_at"] = run
    assert await g.check_file_completion(data, data_type, message) is True
    message.ack.assert_awaited_once()
    return message


async def import_run(store: RunStore, run: str, *, stamp: bool) -> None:
    for data_type in g.DATA_TYPES:
        await deliver(data_type, run)
    if stamp:
        store.stamp()


def runs(start: MagicMock) -> list[str]:
    return [call.kwargs["run"] for call in start.call_args_list]


@pytest.mark.asyncio
async def test_a_stamped_first_import_does_not_stop_the_second_from_running_maintenance(store: RunStore, monkeypatch: pytest.MonkeyPatch) -> None:
    start = MagicMock()
    monkeypatch.setattr(g, "start_post_import_maintenance", start)
    await import_run(store, RUN1, stamp=True)
    await import_run(store, RUN2, stamp=True)
    assert runs(start) == [RUN1, RUN2]


@pytest.mark.asyncio
async def test_the_first_marker_of_a_reimport_never_fires_maintenance_even_when_the_first_pass_never_stamped(
    store: RunStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    start = MagicMock()
    monkeypatch.setattr(g, "start_post_import_maintenance", start)
    await import_run(store, RUN1, stamp=False)
    start.reset_mock()
    for data_type in g.DATA_TYPES[:-1]:
        await deliver(data_type, RUN2)
        start.assert_not_called()
    await deliver(g.DATA_TYPES[-1], RUN2)
    assert runs(start) == [RUN2]


@pytest.mark.asyncio
async def test_a_new_run_clears_the_stamp_so_readers_compute_live(store: RunStore, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(g, "start_post_import_maintenance", MagicMock())
    await import_run(store, RUN1, stamp=True)
    await deliver("artists", RUN2)
    assert store.nodes[V] == {"run": RUN2, "signals": {"artists"}, "stamped": False}


@pytest.mark.asyncio
async def test_duplicate_markers_of_one_run_run_maintenance_once(store: RunStore, monkeypatch: pytest.MonkeyPatch) -> None:
    start = MagicMock()
    monkeypatch.setattr(g, "start_post_import_maintenance", start)
    await import_run(store, RUN2, stamp=True)
    for data_type in g.DATA_TYPES:
        await deliver(data_type, RUN2)
    assert start.call_count == 1


@pytest.mark.asyncio
async def test_a_marker_of_an_older_run_does_not_touch_the_newer_run(store: RunStore, monkeypatch: pytest.MonkeyPatch) -> None:
    start = MagicMock()
    monkeypatch.setattr(g, "start_post_import_maintenance", start)
    await deliver("artists", RUN2)
    await deliver("labels", RUN2)

    await deliver("masters", RUN1)

    assert store.nodes[V] == {"run": RUN2, "signals": {"artists", "labels"}, "stamped": False}
    assert (g.latch.run, g.latch.signals) == (RUN2, {"artists", "labels"})
    start.assert_not_called()
    await deliver("masters", RUN2)
    await deliver("releases", RUN2)
    assert runs(start) == [RUN2]


@pytest.mark.asyncio
async def test_a_marker_without_started_at_after_a_run_is_older_and_ignored(store: RunStore, monkeypatch: pytest.MonkeyPatch) -> None:
    start = MagicMock()
    monkeypatch.setattr(g, "start_post_import_maintenance", start)
    await deliver("artists", RUN1)
    await deliver("labels", None)
    assert store.nodes[V]["signals"] == {"artists"}
    assert store.nodes[V]["run"] == RUN1


@pytest.mark.asyncio
async def test_a_redelivered_final_marker_of_an_older_run_does_not_stamp_or_trigger_anything(
    store: RunStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    start = MagicMock()
    monkeypatch.setattr(g, "start_post_import_maintenance", start)
    await import_run(store, RUN1, stamp=True)
    await deliver("artists", RUN2)
    start.reset_mock()
    await deliver("releases", RUN1)
    start.assert_not_called()
    assert store.nodes[V]["stamped"] is False


@pytest.mark.asyncio
async def test_a_restart_in_the_middle_of_a_run_keeps_that_runs_signals(store: RunStore, monkeypatch: pytest.MonkeyPatch) -> None:
    start = MagicMock()
    monkeypatch.setattr(g, "start_post_import_maintenance", start)
    await deliver("artists", RUN2)
    await deliver("labels", RUN2)
    g.latch.signals, g.latch.version, g.latch.run = set(), None, ""
    await deliver("masters", RUN2)
    start.assert_not_called()
    await deliver("releases", RUN2)
    assert runs(start) == [RUN2]
    assert store.nodes[V]["signals"] == set(g.DATA_TYPES)


@pytest.mark.asyncio
async def test_a_marker_without_started_at_uses_the_legacy_run(store: RunStore, monkeypatch: pytest.MonkeyPatch) -> None:
    start = MagicMock()
    monkeypatch.setattr(g, "start_post_import_maintenance", start)
    for data_type in g.DATA_TYPES:
        await deliver(data_type, None)
    assert start.call_args_list == [((V,), {"run": ""})]
    assert store.nodes[V]["run"] == ""


@pytest.mark.asyncio
async def test_record_returns_none_for_a_stale_run_and_writes_nothing() -> None:
    from graphinator.extraction_latch import ExtractionLatch

    latch = ExtractionLatch(lambda: object())
    latch.begin_run = AsyncMock(return_value=False)  # type: ignore[method-assign]
    latch.load = AsyncMock()  # type: ignore[method-assign]
    latch.persist = AsyncMock()  # type: ignore[method-assign]

    assert await latch.record("v", "artists", RUN1) is None
    latch.persist.assert_not_awaited()
    assert latch.run == ""


# --- the trigger of a second run while the first run's pass is still going -------------------


@pytest.fixture
def idle_slots(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(g, "post_import_maintenance_task", None)
    monkeypatch.setattr(g, "stats_refresh_task", None)
    monkeypatch.setattr(g, "pending_maintenance", None)
    monkeypatch.setattr(g, "running_maintenance", None)
    monkeypatch.setattr(g.latch, "version", None)
    monkeypatch.setattr(g.latch, "run", "")


@pytest.mark.asyncio
async def test_the_trigger_of_a_second_run_is_started_when_the_running_pass_ends(idle_slots: None, monkeypatch: pytest.MonkeyPatch) -> None:  # noqa: ARG001
    release = asyncio.Event()
    started: list[tuple[str | None, str]] = []

    async def fake_pass(version: str | None = None, run: str = "") -> bool:
        started.append((version, run))
        if run == RUN1:
            await release.wait()
        return True

    monkeypatch.setattr(g, "run_post_import_maintenance", fake_pass)
    g.start_post_import_maintenance(V, RUN1)
    await asyncio.sleep(0)
    g.start_post_import_maintenance(V, RUN1)  # a duplicate of the running run is dropped
    g.start_post_import_maintenance(V, RUN2)  # the other run's trigger is remembered, not lost
    await asyncio.sleep(0)
    assert started == [(V, RUN1)]
    assert g.pending_maintenance == (V, RUN2)

    release.set()
    for _ in range(5):
        await asyncio.sleep(0)
    assert started == [(V, RUN1), (V, RUN2)]
    assert g.pending_maintenance is None
    await g.post_import_maintenance_task


@pytest.mark.asyncio
async def test_only_the_newest_pending_trigger_is_kept(idle_slots: None, monkeypatch: pytest.MonkeyPatch) -> None:  # noqa: ARG001
    release = asyncio.Event()
    started: list[tuple[str | None, str]] = []

    async def fake_pass(version: str | None = None, run: str = "") -> bool:
        started.append((version, run))
        await release.wait()
        return True

    monkeypatch.setattr(g, "run_post_import_maintenance", fake_pass)
    g.start_post_import_maintenance(V, RUN1)
    await asyncio.sleep(0)
    g.start_post_import_maintenance(V, "2026-12-21T00:00:00Z")
    g.start_post_import_maintenance(V, "2026-12-22T00:00:00Z")
    release.set()
    for _ in range(8):
        await asyncio.sleep(0)
    assert started == [(V, RUN1), (V, "2026-12-22T00:00:00Z")]
    await g.post_import_maintenance_task


@pytest.mark.asyncio
async def test_a_pass_whose_run_was_replaced_stops_without_retrying_or_recording_a_failure(idle_slots: None, monkeypatch: pytest.MonkeyPatch) -> None:  # noqa: ARG001
    failure = AsyncMock()
    stamp = AsyncMock()
    sweep = AsyncMock(return_value=True)
    monkeypatch.setattr(g, "_record_maintenance_failure", failure)
    monkeypatch.setattr(g, "_stamp_maintenance_success", stamp)
    monkeypatch.setattr(g, "batch_processor", None)
    monkeypatch.setattr(g, "graph", AsyncMock())
    monkeypatch.setattr(g, "cleanup_all_stub_nodes", sweep)
    monkeypatch.setattr(g, "pending_maintenance", (V, RUN2))

    assert await g.run_post_import_maintenance(V, RUN1) is False

    sweep.assert_not_awaited()
    stamp.assert_not_awaited()
    failure.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_pass_stops_when_the_latch_moves_to_a_newer_run_mid_sweep(idle_slots: None, monkeypatch: pytest.MonkeyPatch) -> None:  # noqa: ARG001
    failure = AsyncMock()
    stamp = AsyncMock()
    monkeypatch.setattr(g, "_record_maintenance_failure", failure)
    monkeypatch.setattr(g, "_stamp_maintenance_success", stamp)
    monkeypatch.setattr(g, "batch_processor", None)
    monkeypatch.setattr(g, "graph", AsyncMock())
    monkeypatch.setattr(g, "POST_IMPORT_MAINTENANCE_RETRY_DELAY_SECONDS", 0.0)

    async def sweep() -> bool:
        # The re-import's first marker lands while this pass sweeps, and the next page check sees it.
        monkeypatch.setattr(g.latch, "version", V)
        monkeypatch.setattr(g.latch, "run", RUN2)
        await g._maintenance_before_page.get()()
        return True

    monkeypatch.setattr(g, "cleanup_all_stub_nodes", sweep)
    with patch.object(g.logger, "warning"):
        assert await g.run_post_import_maintenance(V, RUN1) is False
    stamp.assert_not_awaited()
    failure.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_stamp_that_finds_another_run_stops_the_pass_as_superseded(monkeypatch: pytest.MonkeyPatch) -> None:
    session = MagicMock()
    session.__aenter__ = AsyncMock(return_value=session)
    session.__aexit__ = AsyncMock(return_value=None)
    results = [{"stamped": 0}, {"nodes": 1}]

    async def run(_cypher: str, **_kw: Any) -> MagicMock:
        result = MagicMock()
        result.single = AsyncMock(return_value=results.pop(0))
        result.consume = AsyncMock()
        return result

    session.run = run
    graph = MagicMock()
    graph.session.return_value = session
    monkeypatch.setattr(g, "graph", graph)
    with pytest.raises(maintenance_paging.MaintenanceStopped):
        await _REAL_STAMP(V, RUN1)
