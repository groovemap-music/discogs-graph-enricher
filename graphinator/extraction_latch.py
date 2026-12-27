"""The durable extraction_complete latch and the in-process cache of it.

Stub cleanup and aggregate stats are deferred until EVERY data type has signalled, so
cross-type stub creation (release batches MERGE Artist/Label/Master stubs) has fully
stopped before we DETACH DELETE.

``ExtractionLatch.signals`` is only a CACHE of the durable latch stored in Neo4j (see
``ExtractionLatch.load``). Acking a signal destroys the only other copy, the queued message,
so a restart between the first and last signal used to lose them all: the final signal then
found 1-of-4, deferred forever, and post-import maintenance silently never ran. The latch is
also keyed by extraction VERSION, so a long-lived process cannot carry a completed run's
signals into the next dump and fire maintenance while other queues are still importing.

A version can be imported again (``DISCOGS_RELOAD_VERSION``, a repair, a ``PROJECTION_VERSION``
re-import of the current dump). There is still ONE node per version, which readers (catalog-api)
rely on, and the node carries the RUN it describes: the marker's ``started_at``, taken from the
producer's persisted processing phase. A resumed run keeps it and a forced re-import starts a new
one. When a newer run's first marker arrives the node is reset in place (``plan_run``): the run
changes, the signals start over, ``created_at`` becomes that marker's arrival (so the newest dump
is still the node created last) and every stamp is cleared, so readers compute live until the new
run is stamped. A node written before runs existed has no ``run`` and counts as run ``""``.
"""

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import structlog


if TYPE_CHECKING:
    from collections.abc import Callable


logger = structlog.get_logger(__name__)

EXTRACTION_LATCH_UNKNOWN_VERSION = "unknown"

# The run of a latch node written before runs existed, or of a marker with no started_at.
LEGACY_RUN = ""

# The producer stamps ``started_at`` and this service stamps ``created_at`` on different hosts.
# A legacy node is adopted only when the run started this long BEFORE the node's first marker.
# The error goes one way: a run inside the margin is not adopted, its maintenance waits for the
# next import and a warning says so. Adopting wrongly would run maintenance over a part-loaded graph.
CLOCK_SKEW_MARGIN = timedelta(minutes=5)
LEGACY_TYPES = ("artists", "labels", "masters", "releases")

# Properties of the node that describe a finished or failed pass over the run. A new run clears them all.
STAMP_PROPERTIES = (
    "maintained_at",
    "stats_version",
    "maintenance_status",
    "maintenance_error",
    "maintenance_failed_at",
    "label_longevity_rank_of",
)


def _instant(run: str) -> datetime | None:
    try:
        return datetime.fromisoformat(run)
    except ValueError:
        return None


def run_is_older(run: str, than: str) -> bool:
    """Return True when ``run`` started before ``than``. The legacy run is older than any other."""
    if run == than:
        return False
    if run == LEGACY_RUN:
        return True
    if than == LEGACY_RUN:
        return False
    left, right = _instant(run), _instant(than)
    if left is not None and right is not None and (left.tzinfo is None) == (right.tzinfo is None):
        return left < right
    return run < than


@dataclass(frozen=True)
class LatchNode:
    """What the plan needs of one ExtractionCompletion node."""

    id: str
    run: str
    stamped: bool
    signals: frozenset[str]
    created_at: datetime | None


@dataclass(frozen=True)
class RunPlan:
    """What to do with the version's node(s) before a marker of ``run`` is recorded.

    ``action`` is ``stale`` (the marker is older than the node's run: ignore it), ``keep`` (same
    run), ``adopt`` (latch data from before runs belongs to this run) or ``reset`` (a newer run).
    ``primary`` is the node that survives; every other node of the version is deleted, after
    ``adopt`` and ``keep`` fold their signals into the primary.
    """

    action: str
    primary: str | None = None
    others: tuple[str, ...] = ()
    signals: frozenset[str] = frozenset()
    reason: str = ""


def plan_run(nodes: list[LatchNode], run: str, types: tuple[str, ...] = LEGACY_TYPES) -> RunPlan:
    """Decide how a marker of ``run`` meets the existing node(s) of its version. Pure."""
    if not nodes:
        return RunPlan("keep")
    newest = nodes[0].run
    for node in nodes[1:]:
        if run_is_older(newest, node.run):
            newest = node.run
    current = [n for n in nodes if n.run == newest]
    # A stamped node survives a merge of duplicates, so its stamp is never left behind.
    primary = next((n for n in current if n.stamped), current[0])
    others = tuple(n.id for n in nodes if n.id != primary.id)
    folded = frozenset().union(*(n.signals for n in current))
    if run == newest:
        return RunPlan("keep", primary.id, others, folded)
    if run_is_older(run, newest):
        return RunPlan("stale", reason=f"newer run {newest!r}")
    # The marker's run is newer than everything the version's node(s) describe.
    if newest != LEGACY_RUN:
        return RunPlan("reset", primary.id, others)
    started = _instant(run)
    # A stamped node is a finished import, and a complete unstamped one is resumed by its own pass:
    # neither is the run's to inherit, and neither needs a warning. Only the clock rule does.
    if any(n.stamped for n in nodes) or folded >= frozenset(types):
        return RunPlan("reset", primary.id, others)
    if started is not None and all(n.created_at is not None and n.created_at > _utc(started) + CLOCK_SKEW_MARGIN for n in nodes):
        return RunPlan("adopt", primary.id, others, folded)
    reason = "its first marker is not later than the run's start plus the clock margin"
    return RunPlan("reset", primary.id, others, reason=reason)


def _utc(moment: datetime) -> datetime:
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=UTC)


class ExtractionLatch:
    """One state object for the latch: the cache, the run it belongs to, and the lock.

    ``graph_provider`` returns the current Neo4j driver (or None before startup), so the latch
    follows the service's driver without holding a reference to it.
    """

    def __init__(self, graph_provider: Callable[[], Any]) -> None:
        self._graph_provider = graph_provider
        self.signals: set[str] = set()
        self.version: str | None = None
        self.run: str = LEGACY_RUN
        # Four consumers share this singleton cache. Serialize the entire read/commit/
        # publish operation, including version switches, not just the database write.
        self.lock = asyncio.Lock()

    async def load(self, version: str, run: str = LEGACY_RUN) -> set[str]:
        """Read the durable extraction_complete latch for this version and run from Neo4j.

        Returns the set of data types that have already signalled. Raises if Neo4j
        cannot answer: the caller must requeue rather than assume "none signalled",
        which would re-run maintenance state from scratch.
        """
        graph = self._graph_provider()
        if graph is None:
            return set()

        async with graph.session(database="neo4j") as session:
            result = await session.run(
                """
                MATCH (m:ExtractionCompletion {version: $version})
                WHERE coalesce(m.run, '') = $run
                UNWIND coalesce(m.signals, []) AS signal
                RETURN collect(DISTINCT signal) AS signals
                """,
                version=version,
                run=run,
            )
            record = await result.single()

        # Older concurrent first writes could create duplicate version nodes before
        # the process lock existed. Recover every committed signal without deleting
        # historical nodes or requiring a runtime uniqueness migration.
        if record is None or record["signals"] is None:
            return set()
        return {str(signal) for signal in record["signals"]}

    async def persist(self, version: str, signals: set[str], run: str = LEGACY_RUN) -> None:
        """Write the extraction_complete latch for this version to Neo4j.

        Union with the stored property rather than replace it with a cache snapshot.
        Reading the property in its own SET expression lets Neo4j acquire its write
        lock before that read, preserving overlapping updates to an existing node.
        First creation is serialized by ``lock`` in the supported single-service
        process; this does not require runtime schema changes. ``run`` only labels a node
        this call creates: ``begin_run`` has already settled the run of an existing one.
        """
        graph = self._graph_provider()
        if graph is None:
            raise RuntimeError("Neo4j driver is not initialized")

        async with graph.session(database="neo4j") as session:
            result = await session.run(
                """
                MERGE (m:ExtractionCompletion {version: $version})
                ON CREATE SET m.created_at = datetime(), m.run = CASE WHEN $run = '' THEN null ELSE $run END
                SET m.signals = reduce(recorded = coalesce(m.signals, []), signal IN $signals |
                    CASE WHEN signal IN recorded THEN recorded ELSE recorded + [signal] END),
                    m.updated_at = datetime()
                """,
                version=version,
                run=run,
                signals=sorted(signals),
            )
            # Auto-commit queries are lazy: consume the result and surface commit
            # failures before publishing cache state or destroying the AMQP delivery.
            await result.consume()

    async def newest_run(self, version: str) -> str | None:
        """Return the run the version's node describes ("" before runs existed), or None without a node."""
        nodes = await self._read_nodes(version)
        if not nodes:
            return None
        return max((n.run for n in nodes), key=_RunKey)

    async def _read_nodes(self, version: str) -> list[LatchNode]:
        graph = self._graph_provider()
        if graph is None:
            return []
        async with graph.session(database="neo4j") as session:
            nodes: list[LatchNode] = await session.execute_read(_read_nodes, version)
            return nodes

    async def begin_run(self, version: str, run: str) -> bool:
        """Settle the version's node for a marker of ``run``. Returns False for a stale marker.

        One transaction: a newer run resets the node in place (run, signals, created_at; every
        stamp cleared), latch data from before runs is inherited when it can belong to the run
        (see ``plan_run``), and duplicate nodes of the version are folded into one or deleted,
        so no node is left behind with an older run's stamp. An older run changes nothing.
        """
        graph = self._graph_provider()
        if graph is None:
            return True
        async with graph.session(database="neo4j") as session:
            plan = await session.execute_write(_apply_plan, version, run)
        if plan.action == "stale":
            logger.warning("⏭️ Ignoring a marker of an older run of this version", version=version, run=run, detail=plan.reason)
            return False
        if plan.action == "adopt":
            logger.info("📥 Inherited latch data written before runs existed", version=version, run=run, signals=sorted(plan.signals))
        elif plan.action == "reset":
            if plan.reason:
                logger.warning(
                    "⚠️ Not inheriting the version's earlier latch data — this run's post-import maintenance waits for its own four markers",
                    version=version,
                    run=run,
                    why=plan.reason,
                )
            logger.info("🔄 New run of this version — the completion latch and its stamps start over", version=version, run=run)
        return True

    async def record(self, version: str, data_type: str, run: str = LEGACY_RUN) -> set[str] | None:
        """Commit one signal, then publish and return this run's cache snapshot.

        Returns None, writing nothing, for a marker of a run older than the version's node: it
        must not complete, reset or stamp the newer one.

        Keep the candidate private until persistence succeeds. A failed duplicate
        must not discard a previously committed signal, and a failed first delivery
        must not let another consumer see completion that was never committed.
        """
        async with self.lock:
            changed = (self.version, self.run) != (version, run)
            if changed:
                if not await self.begin_run(version, run):
                    return None
                persisted = await self.load(version, run)
            else:
                persisted = self.signals
            candidate = persisted | {data_type}
            await self.persist(version, candidate, run)
            if changed:
                if self.version is not None:
                    logger.info(
                        "🔄 New extraction run — resetting the completion latch",
                        previous_version=self.version,
                        version=version,
                        run=run,
                    )
                if persisted:
                    logger.info("📥 Restored extraction_complete signals", version=version, received=sorted(persisted))
            self.signals = candidate
            self.version = version
            self.run = run
            return set(candidate)


class _RunKey(str):
    """A run that sorts by start time, the legacy run first."""

    def __lt__(self, other: object) -> bool:
        return isinstance(other, str) and run_is_older(str(self), other)


async def _read_nodes(tx: Any, version: str) -> list[LatchNode]:
    result = await tx.run(
        """
        MATCH (m:ExtractionCompletion {version: $version})
        RETURN elementId(m) AS id, coalesce(m.run, '') AS run, m.maintained_at IS NOT NULL AS stamped,
               coalesce(m.signals, []) AS signals, m.created_at.epochMillis AS created
        ORDER BY m.created_at, id
        """,
        version=version,
    )
    nodes = []
    async for row in result:
        created = None if row["created"] is None else datetime.fromtimestamp(row["created"] / 1000, UTC)
        nodes.append(LatchNode(str(row["id"]), str(row["run"]), bool(row["stamped"]), frozenset(str(s) for s in row["signals"]), created))
    return nodes


async def _apply_plan(tx: Any, version: str, run: str) -> RunPlan:
    plan = plan_run(await _read_nodes(tx, version), run)
    if plan.action == "stale" or plan.primary is None:
        return plan
    clear = ", ".join(f"m.{name}" for name in STAMP_PROPERTIES)
    if plan.action == "reset":
        statement = f"""
            MATCH (m) WHERE elementId(m) = $primary
            SET m.run = CASE WHEN $run = '' THEN null ELSE $run END, m.signals = [], m.created_at = datetime()
            REMOVE {clear}
            """
    else:  # keep and adopt fold the version's duplicates into the primary
        statement = """
            MATCH (m) WHERE elementId(m) = $primary
            SET m.run = CASE WHEN $run = '' THEN null ELSE $run END, m.signals = $signals
            """
    await (await tx.run(statement, primary=plan.primary, run=run, signals=sorted(plan.signals))).consume()
    if plan.others:
        await (await tx.run("MATCH (m) WHERE elementId(m) IN $others DETACH DELETE m", others=list(plan.others))).consume()
    return plan
