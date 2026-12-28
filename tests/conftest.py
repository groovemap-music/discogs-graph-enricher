"""Pytest configuration for graphinator tests.

The telemetry suites assert on what an in-memory OpenTelemetry provider recorded, so they must
not inherit the ambient OpenTelemetry configuration. `OTEL_SDK_DISABLED=true` in particular
turns every SDK meter into a no-op, which would make those assertions fail silently. CI runners
set these variables to keep their own instrumentation quiet, so an unisolated suite would pass
on a developer's machine and fail there.

The same applies to the tracing half. The library's bootstrap *writes* `OTEL_TRACES_SAMPLER`
and `OTEL_TRACES_SAMPLER_ARG` when they are unset, and an inherited `OTEL_TRACES_SAMPLER_ARG=0`
would drop every span a test expects, so those and `OTEL_PROPAGATORS` are scrubbed too. `spans`
installs an in-memory TracerProvider so the `process` and `flush` spans can be read back
without a collector.
"""

import asyncio
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from aio_pika.abc import AbstractChannel, AbstractConnection, AbstractQueue
from common import telemetry
from neo4j import AsyncDriver, AsyncManagedTransaction, AsyncResult, AsyncSession
from opentelemetry.sdk.metrics import MeterProvider as SdkMeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider as SdkTracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from graphinator import telemetry as gm_telemetry


if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from opentelemetry.sdk.metrics.export import Metric
    from opentelemetry.sdk.trace import ReadableSpan


# Every standard OpenTelemetry variable that changes what the SDK records or exports.
OTEL_ENVIRONMENT = (
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    "OTEL_METRICS_EXEMPLAR_FILTER",
    "OTEL_METRICS_EXPORTER",
    "OTEL_METRIC_EXPORT_INTERVAL",
    "OTEL_PROPAGATORS",
    "OTEL_RESOURCE_ATTRIBUTES",
    "OTEL_SDK_DISABLED",
    "OTEL_SERVICE_NAME",
    "OTEL_TRACES_EXPORTER",
    "OTEL_TRACES_SAMPLER",
    "OTEL_TRACES_SAMPLER_ARG",
)


@pytest.fixture(autouse=True)
def isolated_otel_environment(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Run every test against a known-empty OpenTelemetry configuration."""
    for name in OTEL_ENVIRONMENT:
        monkeypatch.delenv(name, raising=False)
    yield


class Collector:
    """An in-memory OpenTelemetry provider plus helpers for reading what was recorded."""

    def __init__(self) -> None:
        self.reader = InMemoryMetricReader()
        self.provider = SdkMeterProvider(metric_readers=[self.reader])

    def metrics(self) -> dict[str, Metric]:
        """Collect once and return every recorded metric by name."""
        data = self.reader.get_metrics_data()
        if data is None:
            return {}
        return {
            metric.name: metric
            for resource_metrics in data.resource_metrics
            for scope_metrics in resource_metrics.scope_metrics
            for metric in scope_metrics.metrics
        }

    def points(self, name: str) -> list[Any]:
        """Return the data points recorded for one metric name."""
        metric = self.metrics().get(name)
        return [] if metric is None else list(metric.data.data_points)

    def attributes(self, name: str) -> list[dict[str, Any]]:
        """Return the attribute dicts recorded for one metric name."""
        return [dict(point.attributes) for point in self.points(name)]


@pytest.fixture
def collector(monkeypatch: pytest.MonkeyPatch) -> Iterator[Collector]:
    """Install an in-memory provider and make gm_telemetry build instruments against it.

    Every graphinator instrument is built lazily from the currently installed
    ``common.telemetry`` provider (mirrors ``common.runtime_metrics``), so this both installs
    the provider and bumps its generation counter to invalidate any cache built earlier.
    """
    active = Collector()
    monkeypatch.setattr(telemetry, "_provider", active.provider)
    monkeypatch.setattr(telemetry, "_generation", telemetry.provider_generation() + 1)
    gm_telemetry.reset_instruments()
    yield active
    monkeypatch.setattr(telemetry, "_provider", None)
    gm_telemetry.reset_instruments()


class SpanCollector:
    """An in-memory TracerProvider whose finished spans can be read back by name."""

    def __init__(self) -> None:
        self.exporter = InMemorySpanExporter()
        self.provider = SdkTracerProvider()
        self.provider.add_span_processor(SimpleSpanProcessor(self.exporter))

    def spans(self) -> tuple[ReadableSpan, ...]:
        """Return every span that has finished so far, in completion order."""
        return self.exporter.get_finished_spans()

    def names(self) -> list[str]:
        """Return the finished span names, in completion order."""
        return [span.name for span in self.spans()]

    def named(self, name: str) -> list[ReadableSpan]:
        """Return every finished span carrying one name."""
        return [span for span in self.spans() if span.name == name]

    def only(self, name: str) -> ReadableSpan:
        """Return the one span carrying ``name``, asserting there is exactly one."""
        matching = self.named(name)
        assert len(matching) == 1, f"expected exactly one {name!r} span, saw {self.names()}"
        return matching[0]


@pytest.fixture
def spans(monkeypatch: pytest.MonkeyPatch) -> Iterator[SpanCollector]:
    """Make the span helpers record into an in-memory provider, not the global one.

    ``common.tracing.get_tracer`` reads the installed provider at call time, so replacing it
    here is enough for both the graphinator helpers and the wrappers' own spans.
    """
    collector = SpanCollector()
    monkeypatch.setattr(telemetry, "_tracer_provider", collector.provider)
    assert telemetry.tracer_provider() is collector.provider
    yield collector
    monkeypatch.setattr(telemetry, "_tracer_provider", None)


@pytest.fixture
def mock_amqp_connection() -> AsyncMock:
    """Return a connection with asynchronous channel and queue boundaries."""
    connection = AsyncMock(spec=AbstractConnection)
    channel = AsyncMock(spec=AbstractChannel)
    queue = AsyncMock(spec=AbstractQueue)
    connection.channel.return_value = channel
    channel.declare_queue.return_value = queue
    channel.declare_exchange.return_value = AsyncMock()
    return connection


@pytest.fixture
def mock_neo4j_driver() -> MagicMock:
    """Return a spec-bound driver with the real async session/transaction shape."""
    driver = MagicMock(spec=AsyncDriver)
    session = MagicMock(spec=AsyncSession)
    transaction = MagicMock(spec=AsyncManagedTransaction)
    result = MagicMock(spec=AsyncResult)

    driver.session.return_value = session
    session.__aenter__.return_value = session
    session.__aexit__.return_value = None
    session.run.return_value = result
    result.__aiter__.return_value = iter(())
    result.single.return_value = None
    transaction.run.return_value = result

    async def execute_write(transaction_function: Any, *args: Any, **kwargs: Any) -> Any:
        return await transaction_function(transaction, *args, **kwargs)

    session.execute_write.side_effect = execute_write
    return driver


@pytest.fixture
def temp_dir(tmp_path: Path) -> Path:
    """Return an isolated filesystem location."""
    return tmp_path


@pytest.fixture
def sample_artist_data() -> dict[str, Any]:
    """Return representative Discogs artist data."""
    return {
        "id": "123456",
        "name": "Test Artist",
        "sha256": "abc123def456",
        "members": [{"id": "234567", "name": "Member 1"}, {"id": "345678", "name": "Member 2"}],
        "aliases": [{"id": "456789", "name": "Alias 1"}],
    }


@pytest.fixture
def sample_label_data() -> dict[str, Any]:
    """Return representative Discogs label data."""
    return {
        "id": "987654",
        "name": "Test Label",
        "sha256": "fed321cba654",
        "parentLabel": {"id": "876543"},
        "sublabels": [{"id": "765432"}],
    }


@pytest.fixture
def sample_release_data() -> dict[str, Any]:
    """Return representative Discogs release data."""
    return {
        "id": "112233",
        "title": "Test Release",
        "sha256": "112233445566",
        "artists": [{"id": "123456", "name": "Test Artist"}],
        "labels": [{"id": "987654", "name": "Test Label"}],
        "genres": ["Rock", "Pop"],
        "styles": ["Alternative Rock", "Indie Pop"],
        "master_id": "998877",
    }


@pytest.fixture
def sample_master_data() -> dict[str, Any]:
    """Return representative Discogs master data."""
    return {
        "id": "998877",
        "title": "Test Master",
        "year": 2023,
        "sha256": "998877665544",
        "artists": [{"id": "123456", "name": "Test Artist"}],
        "genres": ["Rock"],
        "styles": ["Alternative Rock"],
    }


@pytest.fixture(autouse=True)
def installed_key_constraints(monkeypatch: pytest.MonkeyPatch) -> None:
    """Let main() drive tests against mocked drivers: the startup constraint check needs a real Neo4j.

    ``tests/test_schema_check.py`` exercises the real check, and the integration tier runs it
    against a real database.
    """
    monkeypatch.setattr("graphinator.graphinator.verify_key_constraints", AsyncMock())


@pytest.fixture(autouse=True)
def setup_test_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Provide non-secret local defaults for configuration tests."""
    values = {
        "RABBITMQ_USERNAME": "test",
        "RABBITMQ_PASSWORD": "test",
        "RABBITMQ_HOST": "localhost",
        "RABBITMQ_PORT": "5672",
        "DISCOGS_ROOT": str(tmp_path / "test-discogs"),
        "NEO4J_HOST": "localhost",
        "NEO4J_USERNAME": "test",
        "NEO4J_PASSWORD": "test",
    }
    for key, value in values.items():
        monkeypatch.setenv(key, value)


@pytest.fixture(autouse=True)
def reset_global_state() -> Iterator[None]:
    """Prevent mutable service state from leaking between tests."""
    import graphinator.graphinator as g

    def reset() -> None:
        g.shutdown_requested = False
        g.graph = None
        g.neo4j_verified = False
        g.rabbitmq_verified = False
        g.outage_backoff.reset()
        g.marker_backoff.reset()
        g.config = None
        g.message_counts = {"artists": 0, "labels": 0, "masters": 0, "releases": 0}
        g.last_message_time = {"artists": 0.0, "labels": 0.0, "masters": 0.0, "releases": 0.0}
        g.progress_interval = 100
        g.current_task = None
        g.current_progress = 0.0
        g.consumer_tags = {}
        g.consumer_cancel_tasks = {}
        g.consumer_recovery_requested = False
        g.active_connection = None
        g.active_channel = None
        g.completed_files = set()
        g.extraction_signalled = set()
        g.queues = {}
        g.idle_mode = False

    reset()
    yield
    reset()


@pytest.fixture(autouse=True)
def disable_batch_mode() -> Iterator[None]:
    """Disable batch mode for all graphinator tests.

    The tests mock the old per-message processing flow, so we need to
    disable batch mode to use that code path.
    """
    with patch("graphinator.graphinator.BATCH_MODE", False), patch("graphinator.graphinator.batch_processor", None):
        yield


@pytest.fixture(autouse=True)
def reset_extraction_complete_signals() -> Iterator[None]:
    """Reset the extraction_complete signal latch between tests.

    check_file_completion defers stub cleanup until every data type has
    signalled extraction_complete, tracked in a module-level set. Leaking that
    set across tests would let one test's partial signals trigger (or suppress)
    cleanup in another.
    """
    import graphinator.graphinator as g

    saved = set(g.latch.signals)
    g.latch.signals = set()
    yield
    g.latch.signals = saved


@pytest.fixture(autouse=True)
def instant_maintenance_delays() -> Iterator[None]:
    """Collapse post-import maintenance wall-clock delays to zero.

    Maintenance staggers heavy queries (MAINTENANCE_SETTLE_SECONDS) and backs
    off on Neo4j transaction-memory pressure (MAINTENANCE_RETRY_BASE_DELAY_SECONDS).
    Those are production pacing values; tests assert the control flow, not the
    clock, so waiting on them would only make the suite slow.
    """
    with (
        patch("graphinator.graphinator.MAINTENANCE_SETTLE_SECONDS", 0.0),
        patch("graphinator.graphinator.MAINTENANCE_RETRY_BASE_DELAY_SECONDS", 0.0),
        patch("graphinator.graphinator.POST_IMPORT_MAINTENANCE_RETRY_DELAY_SECONDS", 0.0),
    ):
        yield


@pytest.fixture(autouse=True)
def reset_post_import_maintenance_task() -> Iterator[None]:
    """Clear the detached post-import maintenance and stats refresh tasks between tests.

    Post-import maintenance runs in its own task so the extraction_complete
    delivery can be acked immediately, and a stats refresh has its own slot. Both
    handles are module-level and single-flight, so a leaked handle from one test
    would make the next test's trigger a no-op — or have it await the wrong task.
    """
    import graphinator.graphinator as g

    g.post_import_maintenance_task = None
    g.stats_refresh_task = None
    g.maintenance_tasks = set()
    yield
    for task in (g.post_import_maintenance_task, g.stats_refresh_task, *g.maintenance_tasks):
        if task is not None and not task.done():
            task.cancel()
    g.post_import_maintenance_task = None
    g.stats_refresh_task = None
    g.maintenance_tasks = set()


@pytest.fixture(autouse=True)
def fast_outage_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    """Preserve backoff accounting without adding wall-clock delay."""
    from common.outage_backoff import OutageBackoff

    async def wait(backoff: OutageBackoff) -> float:
        return backoff.next_delay()

    monkeypatch.setattr(OutageBackoff, "wait", wait)


@pytest.fixture(autouse=True)
def in_memory_extraction_latch(monkeypatch: pytest.MonkeyPatch) -> None:
    """Use an in-memory latch except in tests that explicitly replace it."""
    import graphinator.graphinator as g

    async def load(_version: str, _run: str = "") -> set[str]:
        return set(g.latch.signals)

    async def persist(_version: str, _signals: set[str], _run: str = "") -> None:
        return None

    async def newest_run(_version: str) -> str | None:
        return None

    async def begin_run(_version: str, _run: str) -> bool:
        return True

    monkeypatch.setattr(g.latch, "load", load)
    monkeypatch.setattr(g.latch, "persist", persist)
    monkeypatch.setattr(g.latch, "newest_run", newest_run)
    monkeypatch.setattr(g.latch, "begin_run", begin_run)
    monkeypatch.setattr(g, "_is_extraction_maintained", AsyncMock(return_value=False))
    monkeypatch.setattr(g, "_stamp_maintenance_success", AsyncMock(return_value=None))
    monkeypatch.setattr(g, "_record_maintenance_failure", AsyncMock(return_value=None))
    monkeypatch.setattr(g.latch, "version", None)
    monkeypatch.setattr(g.latch, "run", "")
    monkeypatch.setattr(g.latch, "lock", asyncio.Lock(), raising=False)
