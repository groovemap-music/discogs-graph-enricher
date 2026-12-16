"""Discogs-to-Neo4j policy adapters for the shared batch runtime.

The transport-neutral queue, concurrency, retry, drain, cancellation, and
settlement lifecycle lives in :mod:`common.batch`. This module deliberately
keeps the owner-specific policy here: Discogs normalization, Neo4j projection
and exception classification, telemetry, and the service-facing facade.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import time
from contextlib import nullcontext
from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from time import perf_counter
from typing import TYPE_CHECKING, Any

import structlog
from common import normalize_record
from common.batch import DEFAULT_MAX_WRITE_S, WRITE_CANCEL_GRACE_S, AsyncBatchEngine, BatchItemResult, BatchPolicy
from common.db_resilience import DatabaseUnavailableError
from common.delivery import DEFAULT_MAX_REQUEUES as ENGINE_DEFAULT_MAX_REQUEUES
from common.delivery import DeliveryResult, FailureKind, Settlement
from common.tracing import flush_span
from neo4j.exceptions import ServiceUnavailable, SessionExpired, TransientError

from graphinator import telemetry as gm_telemetry
from graphinator.batch_projection import Neo4jBatchProjector
from graphinator.record_version import has_invalid_dump_version, has_missing_hash


if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping, Sequence
    from types import TracebackType


logger = structlog.get_logger(__name__)
DATA_TYPES = ("artists", "labels", "masters", "releases")
_CURRENT_FLUSH: ContextVar[_FlushObservation | None] = ContextVar("discogs_graph_flush", default=None)
# RabbitMQ consumer_timeout on lux (30 minutes). A held delivery must be returned before it, or the
# broker cancels the consumer and the delivery comes back without being counted.
BROKER_CONSUMER_TIMEOUT_S = 1800.0
DEFAULT_MAX_HOLD_S = 1500.0
# Requeues a held delivery may use before it is dead-lettered. RabbitMQ does not spend
# x-delivery-limit on nack(requeue=True), so the engine counts x-acquired-count instead.
DEFAULT_MAX_REQUEUES = ENGINE_DEFAULT_MAX_REQUEUES
DEFAULT_MAX_PENDING = 1000
# max_pending must hold this many consumer prefetches (see BatchConfig.prefetch_count).
PENDING_PER_PREFETCH = 4


def poison_isolation_retries(batch_size: int) -> int:
    """Return the consecutive deterministic failures it takes to reach a batch of one.

    The engine halves the batch after every failed write and dead-letters the whole batch it
    holds once the poison budget is spent. Each failing write is a prefix of the one before, so
    the batch that fails ``batch_size.bit_length()`` times in a row has been halved to the one
    record at its head: 100, 50, 25, 12, 6, 3, 1 is seven writes. A smaller budget dead-letters
    healthy records together with the failing one.
    """
    return batch_size.bit_length()


@dataclass
class BatchConfig:
    """Owner configuration translated one-for-one to ``BatchPolicy``."""

    batch_size: int = 100
    flush_interval: float = 5.0
    max_pending: int = DEFAULT_MAX_PENDING
    max_concurrent_flushes: int = 2
    backoff_initial: float = 1.0
    backoff_max: float = 30.0
    backoff_multiplier: float = 2.0
    max_flush_retries: int = 5
    # Consecutive deterministic failures before the batch being written is dead-lettered. The batch halves
    # down to one record on each failure, so the budget must reach a batch of one or healthy records are
    # dead-lettered with the failing one. None derives it from batch_size (see poison_budget).
    max_poison_retries: int | None = None
    # Longest a delivery may be held in transient backoff before it is returned to RabbitMQ with
    # requeue=True. None disables the bound. __post_init__ checks it against the broker deadline.
    max_hold_s: float | None = DEFAULT_MAX_HOLD_S
    # Times a held delivery may go back to RabbitMQ before it is dead-lettered. None is unbounded.
    max_requeues: int | None = DEFAULT_MAX_REQUEUES
    # Longest one Neo4j write may run before the engine cancels it and counts it as a transient failure. A store
    # that stops answering raises nothing, so without this a drain waits forever and the hold never acts. None
    # keeps the write unbounded.
    max_write_s: float | None = DEFAULT_MAX_WRITE_S
    # The consumer prefetch of every channel feeding this engine. When known, max_pending has to cover four times
    # it, or deliveries spend their requeue budget waiting for capacity instead of for Neo4j.
    prefetch_count: int | None = None

    def __post_init__(self) -> None:
        self.poison_budget()
        if self.prefetch_count is not None and self.max_pending < self.prefetch_count * PENDING_PER_PREFETCH:
            raise ValueError(
                f"max_pending={self.max_pending} is below {PENDING_PER_PREFETCH} x the consumer prefetch "
                f"({self.prefetch_count}); a delivery would wait for capacity until it is returned to the broker"
            )
        if self.max_hold_s is None:
            return
        # Holds are checked at each flush entry, and the periodic flush runs every flush_interval, so
        # budget for that gap and for the longest backoff sleep: the bound must act before the
        # broker's consumer_timeout can. A write that started just inside the hold, and another key's write it
        # waited behind for a flush slot, each run for at most max_write_s plus the time a cancelled write is
        # given to stop, which adds twice that (the engine documents the same sum).
        write_s = 0.0 if self.max_write_s is None else 2 * (self.max_write_s + WRITE_CANCEL_GRACE_S)
        worst_case_s = self.max_hold_s + self.flush_interval + self.backoff_max + write_s
        if worst_case_s >= BROKER_CONSUMER_TIMEOUT_S:
            raise ValueError(
                f"max_hold_s={self.max_hold_s:g} plus flush_interval={self.flush_interval:g}, "
                f"backoff_max={self.backoff_max:g} and 2 x (max_write_s={self.max_write_s} + {WRITE_CANCEL_GRACE_S:g} s cancel grace) "
                f"can reach {worst_case_s:g} s, which is not below the {BROKER_CONSUMER_TIMEOUT_S:g} s consumer_timeout"
            )

    def poison_budget(self) -> int:
        """Return the poison budget, which always reaches a batch of one record.

        The derived budget isolates the failing record and then tries it once more on its own
        before it is dead-lettered: 8 for the default batch of 100. An explicit budget that cannot
        reach a batch of one is refused, also after ``NEO4J_BATCH_SIZE`` raises the batch size.
        """
        needed = poison_isolation_retries(self.batch_size)
        if self.max_poison_retries is None:
            return needed + 1
        if self.max_poison_retries < needed:
            raise ValueError(
                f"max_poison_retries={self.max_poison_retries} cannot isolate a failing record in a batch of "
                f"{self.batch_size}: halving it to one record takes {needed} failed writes, so healthy records "
                "would be dead-lettered with it"
            )
        return self.max_poison_retries

    def runtime_policy(self) -> BatchPolicy:
        """Return the dependency-light runtime policy for this service."""
        return BatchPolicy(
            batch_size=self.batch_size,
            flush_interval_s=self.flush_interval,
            max_pending=self.max_pending,
            max_concurrent_flushes=self.max_concurrent_flushes,
            # The batch must be able to shrink to the single failing record, so there is no floor above one.
            min_batch_size=1,
            backoff_initial_s=self.backoff_initial,
            backoff_max_s=self.backoff_max,
            backoff_multiplier=self.backoff_multiplier,
            max_drain_retries=self.max_flush_retries,
            max_poison_retries=self.poison_budget(),
            max_hold_s=self.max_hold_s,
            max_requeues=self.max_requeues,
            max_write_s=self.max_write_s,
        )


@dataclass
class PendingMessage:
    """Normalized owner payload plus the broker settlement callbacks."""

    data_type: str
    data: dict[str, Any]
    ack_callback: Callable[[], Awaitable[None]]
    nack_callback: Callable[[], Awaitable[None]]
    received_at: float = field(default_factory=time.time)
    span_context: Any = None
    # Only set for deliveries the engine may return to the broker once held past max_hold_s.
    requeue_callback: Callable[[], Awaitable[None]] | None = None
    # The broker's headers, which is where the engine reads how often the message came back.
    headers: Mapping[str, Any] | None = None

    async def ack(self) -> None:
        await self.ack_callback()

    async def nack(self, *, requeue: bool) -> None:
        if requeue:
            if self.requeue_callback is None:
                raise ValueError("batch deliveries are retried in-process, not broker-requeued")
            await self.requeue_callback()
            return
        await self.nack_callback()


class Neo4jFailureClassifier:
    """Map concrete Neo4j/wrapper outages without leaking them into the runtime."""

    _transient = (ServiceUnavailable, SessionExpired, TransientError, DatabaseUnavailableError)

    def __call__(self, error: BaseException) -> FailureKind:
        observation = _CURRENT_FLUSH.get()
        if observation is not None:
            observation.mark_failed(error)
        if isinstance(error, self._transient):
            return FailureKind.TRANSIENT
        return FailureKind.DETERMINISTIC


class _FlushObservation:
    """One owner-side metric/span around a shared-engine flush attempt."""

    def __init__(self, observer: Neo4jBatchObserver, key: str, size: int, links: Sequence[object]) -> None:
        self._observer = observer
        self.key = key
        self.size = size
        self._started = perf_counter()
        self._context = flush_span(gm_telemetry.STORE, gm_telemetry.entity_for(key), links=links)
        self.span: Any = None
        self.failed = False
        self.error: BaseException | None = None
        self._token: Token[_FlushObservation | None] | None = None

    def __enter__(self) -> _FlushObservation:
        self.span = self._context.__enter__()
        self._token = _CURRENT_FLUSH.set(self)
        return self

    def mark_failed(self, error: BaseException | None = None) -> None:
        self.failed = True
        if error is not None:
            self.error = error

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool:
        if self._token is not None:
            _CURRENT_FLUSH.reset(self._token)
        if exc is not None:
            self.mark_failed(exc)
        outcome = "failed" if self.failed else "processed"
        with contextlib.suppress(Exception):
            gm_telemetry.mark_flush_outcome(self.span, outcome, self.error)
        with contextlib.suppress(Exception):
            gm_telemetry.record_batch_flush(
                gm_telemetry.entity_for(self.key),
                outcome,
                self.size,
                perf_counter() - self._started,
            )
        if not self.failed:
            self._observer.batch_counts[self.key] += 1
            self._observer.last_flush[self.key] = time.time()
        return bool(self._context.__exit__(exc_type, exc, traceback))


class Neo4jBatchObserver:
    """Preserve GrooveMap metrics and flush spans behind runtime protocols."""

    def __init__(self) -> None:
        self.processed_counts = dict.fromkeys(DATA_TYPES, 0)
        self.batch_counts = dict.fromkeys(DATA_TYPES, 0)
        self.last_flush = dict.fromkeys(DATA_TYPES, time.time())

    def consume(self, _destination: str, _headers: object | None) -> Any:
        """Batch delivery spans are opened by the owner-hive handler."""
        return nullcontext()

    def flush(self, key: str, size: int, links: Sequence[object]) -> _FlushObservation:
        return _FlushObservation(self, key, size, links)

    def retry(
        self,
        *,
        key: str,
        kind: FailureKind,
        attempt: int,
        delay_s: float,
        span: Any,
    ) -> None:
        error = None
        if isinstance(span, _FlushObservation):
            span.mark_failed()
            error = span.error
        # The type only: a Neo4j error message can quote record values.
        logger.warning(
            "Batch write retained for retry",
            data_type=key,
            failure_kind=kind.value,
            error_type=type(error).__name__ if error is not None else None,
            attempt=attempt,
            delay_seconds=round(delay_s, 3),
        )

    def settled(
        self,
        *,
        entity: str,
        result: DeliveryResult,
        duration_s: float,
        span: Any,
    ) -> None:
        del duration_s
        if result.settlement is Settlement.ACK:
            self.processed_counts[entity] += 1
        elif result.outcome == "poison" and isinstance(span, _FlushObservation):
            span.mark_failed()


class Neo4jBatchProcessor:
    """Service facade over ``AsyncBatchEngine`` with Neo4j-owned adapters."""

    def __init__(self, driver: Any, config: BatchConfig | None = None) -> None:
        self.driver = driver
        self.config = config or BatchConfig()
        self._apply_batch_size_override()
        self._projector = Neo4jBatchProjector(driver)
        self._classifier = Neo4jFailureClassifier()
        self._observer = Neo4jBatchObserver()
        self._engine: AsyncBatchEngine[str, PendingMessage] = AsyncBatchEngine(
            DATA_TYPES,
            policy=self.config.runtime_policy(),
            sink=self,
            classifier=self._classifier,
            observer=self._observer,
        )

        # Health/progress reporting reads these counters; lifecycle state stays
        # private to the shared engine.
        self.processed_counts = self._observer.processed_counts
        self.batch_counts = self._observer.batch_counts
        self.last_flush = self._observer.last_flush
        # Writes in flight per type. The engine takes a batch off its queue for the write, so its
        # pending count reads 0 while a retry waits on an unreachable Neo4j.
        self._writing = dict.fromkeys(DATA_TYPES, 0)

    def _apply_batch_size_override(self) -> None:
        value = os.environ.get("NEO4J_BATCH_SIZE")
        if value is None:
            return
        try:
            size = int(value)
            if size <= 0:
                raise ValueError
        except ValueError:
            logger.warning("Invalid NEO4J_BATCH_SIZE, using default", value=value, default=self.config.batch_size)
            return
        self.config.batch_size = size
        logger.info("Using batch size from environment", batch_size=size)

    async def add_message(
        self,
        data_type: str,
        data: dict[str, Any],
        ack_callback: Callable[[], Awaitable[None]],
        nack_callback: Callable[[], Awaitable[None]],
        span_context: Any = None,
        requeue_callback: Callable[[], Awaitable[None]] | None = None,
        headers: Mapping[str, Any] | None = None,
    ) -> bool:
        """Normalize and submit one delivery; invalid input is rejected locally.

        ``requeue_callback`` returns a delivery held past ``max_hold_s`` to the broker. ``headers``
        are the broker's, which the requeue budget reads.
        """
        if data_type not in DATA_TYPES:
            logger.error("Unknown data type", data_type=data_type)
            await nack_callback()
            return False
        if not data.get("id"):
            logger.error("Message missing 'id' field", data_type=data_type)
            await nack_callback()
            return False
        if has_invalid_dump_version(data):
            logger.error("Message carries a malformed dump_version", data_type=data_type)
            await nack_callback()
            return False
        if has_missing_hash(data):
            # The hash gate would read a missing hash as equal to a missing node's, and
            # acknowledge the record without writing it.
            logger.error("Message missing 'sha256' field", data_type=data_type)
            await nack_callback()
            return False
        try:
            normalized = normalize_record(data_type, data)
        except Exception as error:
            logger.error("Failed to normalize data", data_type=data_type, error=str(error))
            await nack_callback()
            return False

        pending = PendingMessage(
            data_type, normalized, ack_callback, nack_callback, span_context=span_context, requeue_callback=requeue_callback, headers=headers
        )
        await self._engine.submit(data_type, pending, pending, span_context=span_context)
        snapshot = self._engine.snapshot()
        pending_count = snapshot["pending"][data_type]  # type: ignore[index]
        batch_size = snapshot["batch_sizes"][data_type]  # type: ignore[index]
        if pending_count >= batch_size or time.time() - self.last_flush[data_type] >= self.config.flush_interval:
            await self._engine.flush(data_type)
        return True

    async def flush_queue(self, data_type: str) -> bool:
        """Drain one entity, waiting out transient backoff instead of giving up at once.

        The engine returns ``False`` immediately while a key is in backoff, so a single flush
        cannot outlast even a short Neo4j failure. ``False`` here means records are still pending
        after every attempt, and they stay queued for the periodic flush.
        """
        for attempt in range(1, self.config.max_flush_retries + 1):
            if await self._engine.flush(data_type):
                return True
            if attempt < self.config.max_flush_retries:
                await asyncio.sleep(min(self.config.backoff_max, self.config.backoff_initial * self.config.backoff_multiplier ** (attempt - 1)))
        logger.error("❌ Flush retry limit reached, records kept for retry", data_type=data_type, max_retries=self.config.max_flush_retries)
        return False

    async def write(self, key: str, payloads: Sequence[PendingMessage]) -> Sequence[BatchItemResult]:
        """Implement BatchSink by delegating to the local Neo4j projector."""
        messages = list(payloads)
        processors = {
            "artists": self._process_artists_batch,
            "labels": self._process_labels_batch,
            "masters": self._process_masters_batch,
            "releases": self._process_releases_batch,
        }
        try:
            processor = processors[key]
        except KeyError:
            raise ValueError(f"unsupported Discogs graph batch key: {key}") from None
        self._writing[key] += 1
        try:
            rejected = await processor(messages)
        finally:
            self._writing[key] -= 1
        return [
            BatchItemResult(Settlement.REJECT, "failed") if index in rejected else BatchItemResult(Settlement.ACK, "processed")
            for index in range(len(messages))
        ]

    async def flush_all(self) -> bool:
        return await self._engine.flush_all()

    async def periodic_flush(self) -> None:
        await self._engine.run_periodic()

    def shutdown(self) -> None:
        self._engine.shutdown()

    def types_in_transient_backoff(self) -> list[str]:
        """Entity types whose last Neo4j write failed transiently and that still hold work to write.

        The engine clears a key's transient count only on its next successful write, so a key
        whose held records all left (dead-lettered, or returned and not yet back) keeps its count
        with nothing left to retry. Holding work is the condition, so an outage that has passed
        cannot leave health red with nothing waiting on Neo4j. A retry write in flight holds work
        too: the engine has taken its batch off the queue, and the write can wait out a whole
        reconnect cycle against a Neo4j that is still down.
        """
        snapshot = self._engine.snapshot()
        attempts = snapshot["transient_attempts"]  # type: ignore[index]
        pending = snapshot["pending"]  # type: ignore[index]
        return [key for key in DATA_TYPES if attempts[key] > 0 and (pending[key] > 0 or self._writing[key] > 0)]

    def get_stats(self) -> dict[str, Any]:
        snapshot = self._engine.snapshot()
        return {
            "processed": self.processed_counts.copy(),
            "batches": self.batch_counts.copy(),
            "pending": snapshot["pending"],  # type: ignore[index]
            "effective_batch_size": snapshot["batch_sizes"],  # type: ignore[index]
            "configured_batch_size": self.config.batch_size,
            "consecutive_failures": snapshot["poison_attempts"],  # type: ignore[index]
            "transient_failures": snapshot["transient_attempts"],  # type: ignore[index]
        }

    # Projection compatibility for focused owner tests. Queueing and settlement
    # do not pass through these methods; the shared engine invokes sink.write.
    async def _process_artists_batch(self, messages: list[PendingMessage]) -> set[int]:
        self._projector.logger = logger
        return await self._projector._process_artists_batch(messages)

    async def _process_labels_batch(self, messages: list[PendingMessage]) -> set[int]:
        self._projector.logger = logger
        return await self._projector._process_labels_batch(messages)

    async def _process_masters_batch(self, messages: list[PendingMessage]) -> set[int]:
        self._projector.logger = logger
        return await self._projector._process_masters_batch(messages)

    async def _process_releases_batch(self, messages: list[PendingMessage]) -> set[int]:
        self._projector.logger = logger
        return await self._projector._process_releases_batch(messages)

    @staticmethod
    async def _prune_stale_edges(
        tx: Any,
        label: str,
        records: list[dict[str, Any]],
        *,
        rel_type: str,
        target_label: str,
        target_key: str,
        desired: Callable[[dict[str, Any]], list[Any]],
        outgoing: bool = True,
    ) -> None:
        await Neo4jBatchProjector._prune_stale_edges(
            tx,
            label,
            records,
            rel_type=rel_type,
            target_label=target_label,
            target_key=target_key,
            desired=desired,
            outgoing=outgoing,
        )
