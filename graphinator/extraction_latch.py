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
"""

import asyncio
from typing import TYPE_CHECKING, Any

import structlog


if TYPE_CHECKING:
    from collections.abc import Callable


logger = structlog.get_logger(__name__)

EXTRACTION_LATCH_UNKNOWN_VERSION = "unknown"


class ExtractionLatch:
    """One state object for the latch: the cache, the version it belongs to, and the lock.

    ``graph_provider`` returns the current Neo4j driver (or None before startup), so the latch
    follows the service's driver without holding a reference to it.
    """

    def __init__(self, graph_provider: Callable[[], Any]) -> None:
        self._graph_provider = graph_provider
        self.signals: set[str] = set()
        self.version: str | None = None
        # Four consumers share this singleton cache. Serialize the entire read/commit/
        # publish operation, including version switches, not just the database write.
        self.lock = asyncio.Lock()

    async def load(self, version: str) -> set[str]:
        """Read the durable extraction_complete latch for this version from Neo4j.

        Returns the set of data types that have already signalled. Raises if Neo4j
        cannot answer — the caller must requeue rather than assume "none signalled",
        which would re-run maintenance state from scratch.
        """
        graph = self._graph_provider()
        if graph is None:
            return set()

        async with graph.session(database="neo4j") as session:
            result = await session.run(
                """
                MATCH (m:ExtractionCompletion {version: $version})
                UNWIND coalesce(m.signals, []) AS signal
                RETURN collect(DISTINCT signal) AS signals
                """,
                version=version,
            )
            record = await result.single()

        # Older concurrent first writes could create duplicate version nodes before
        # the process lock existed. Recover every committed signal without deleting
        # historical nodes or requiring a runtime uniqueness migration.
        if record is None or record["signals"] is None:
            return set()
        return {str(signal) for signal in record["signals"]}

    async def persist(self, version: str, signals: set[str]) -> None:
        """Write the extraction_complete latch for this version to Neo4j.

        Union with the stored property rather than replace it with a cache snapshot.
        Reading the property in its own SET expression lets Neo4j acquire its write
        lock before that read, preserving overlapping updates to an existing node.
        First creation is serialized by ``lock`` in the supported single-service
        process; this does not require runtime schema changes.
        """
        graph = self._graph_provider()
        if graph is None:
            raise RuntimeError("Neo4j driver is not initialized")

        async with graph.session(database="neo4j") as session:
            result = await session.run(
                """
                MERGE (m:ExtractionCompletion {version: $version})
                ON CREATE SET m.created_at = datetime()
                SET m.signals = reduce(recorded = coalesce(m.signals, []), signal IN $signals |
                    CASE WHEN signal IN recorded THEN recorded ELSE recorded + [signal] END),
                    m.updated_at = datetime()
                """,
                version=version,
                signals=sorted(signals),
            )
            # Auto-commit queries are lazy: consume the result and surface commit
            # failures before publishing cache state or destroying the AMQP delivery.
            await result.consume()

    async def record(self, version: str, data_type: str) -> set[str]:
        """Commit one signal, then publish and return this version's cache snapshot.

        Keep the candidate private until persistence succeeds. A failed duplicate
        must not discard a previously committed signal, and a failed first delivery
        must not let another consumer see completion that was never committed.
        """
        async with self.lock:
            changed_version = self.version != version
            persisted = await self.load(version) if changed_version else self.signals
            candidate = persisted | {data_type}
            await self.persist(version, candidate)
            if changed_version:
                if self.version is not None:
                    logger.info(
                        "🔄 New extraction version — resetting the completion latch",
                        previous_version=self.version,
                        version=version,
                    )
                if persisted:
                    logger.info("📥 Restored extraction_complete signals", version=version, received=sorted(persisted))
            self.signals = candidate
            self.version = version
            return set(candidate)
