"""Health must follow the backends, not the code path (gm-discogs-graph-enricher-o3my).

The service used to answer HTTP 200 "healthy" while Neo4j was unreachable: ``graph`` was assigned
before connectivity was checked, so "starting" lasted a few lines, and ``graph`` was never set back
to None, so the "connection lost" branch could not fire. Health now reports "starting" until main()
has verified Neo4j and then RabbitMQ, and "unhealthy" while Neo4j writes are in transient backoff or
the broker connection is down.
"""

import asyncio
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from neo4j.exceptions import ServiceUnavailable

import graphinator.graphinator as g
from graphinator.batch_processor import BatchConfig, Neo4jBatchProcessor


def _verified() -> None:
    g.neo4j_verified = True
    g.rabbitmq_verified = True
    g.graph = MagicMock()
    g.consumer_tags = dict.fromkeys(g.DATA_TYPES, "tag")


def _connection(*, connected: bool) -> MagicMock:
    """A connection shaped like aio-pika's: ``is_closed`` stays False while a robust connection reconnects."""
    connection = MagicMock()
    connection.is_closed = False
    connection.connected = asyncio.Event()
    if connected:
        connection.connected.set()
    return connection


class TestStartupReadiness:
    def test_an_assigned_but_unverified_driver_is_starting_not_healthy(self) -> None:
        # The evidence: main() had built the driver, and its connectivity check was still failing.
        g.graph = MagicMock()

        health = g.get_health_data()

        assert health["status"] == "starting"
        assert health["current_task"] == "Verifying Neo4j connection"
        assert health["dependencies"] == {"neo4j": "unverified", "rabbitmq": "unverified"}

    def test_verified_neo4j_waits_for_rabbitmq(self) -> None:
        g.graph = MagicMock()
        g.neo4j_verified = True

        health = g.get_health_data()

        assert health["status"] == "starting"
        assert health["current_task"] == "Connecting to RabbitMQ"
        assert health["dependencies"]["neo4j"] == "ok"

    def test_both_verified_and_connected_is_healthy(self) -> None:
        _verified()
        g.active_connection = _connection(connected=True)

        health = g.get_health_data()

        assert health["status"] == "healthy"
        assert health["dependencies"] == {"neo4j": "ok", "rabbitmq": "connected"}
        assert health["neo4j_backoff"] == []


@pytest.mark.asyncio
class TestMainVerifiesBeforeHealthy:
    """Drive main() itself, so the flags are proven to be set where the backend answers."""

    @staticmethod
    def _neo4j(run: Any) -> MagicMock:
        driver = MagicMock()
        session = AsyncMock()
        session.run = run
        context = AsyncMock()
        context.__aenter__ = AsyncMock(return_value=session)
        context.__aexit__ = AsyncMock(return_value=None)
        driver.session = MagicMock(return_value=context)
        driver.close = AsyncMock()
        return driver

    async def test_health_is_starting_while_neo4j_is_unreachable(self) -> None:
        seen: list[dict[str, Any]] = []

        async def unreachable(*_args: Any, **_kwargs: Any) -> None:
            seen.append(g.get_health_data())
            raise ServiceUnavailable("Couldn't connect to 127.0.0.1:17687")

        with (
            patch.dict("os.environ", {"STARTUP_DELAY": "0"}),
            patch("graphinator.graphinator.setup_logging"),
            # The real setup would claim the process-wide meter provider before the telemetry suite runs.
            patch("graphinator.graphinator.setup_telemetry"),
            patch("graphinator.graphinator.start_event_loop_monitor"),
            patch("graphinator.graphinator.HealthServer"),
            patch("graphinator.graphinator.AsyncResilientNeo4jDriver", return_value=self._neo4j(unreachable)),
            pytest.raises(g.StartupError),
        ):
            await g.main()

        assert [health["status"] for health in seen] == ["starting"]
        assert g.get_health_data()["status"] == "starting"
        assert g.neo4j_verified is False

    async def test_health_is_starting_while_rabbitmq_is_unreachable(self) -> None:
        seen: list[dict[str, Any]] = []
        result = AsyncMock()
        result.single = AsyncMock(return_value={"test": 1})

        def broker(*_args: Any, **_kwargs: Any) -> None:
            seen.append(g.get_health_data())
            raise ConnectionError("broker refused")

        with (
            patch.dict("os.environ", {"STARTUP_DELAY": "0"}),
            patch("graphinator.graphinator.setup_logging"),
            # The real setup would claim the process-wide meter provider before the telemetry suite runs.
            patch("graphinator.graphinator.setup_telemetry"),
            patch("graphinator.graphinator.start_event_loop_monitor"),
            patch("graphinator.graphinator.HealthServer"),
            patch("graphinator.graphinator.AsyncResilientNeo4jDriver", return_value=self._neo4j(AsyncMock(return_value=result))),
            patch("graphinator.graphinator.AsyncResilientRabbitMQ", side_effect=broker),
            pytest.raises(ConnectionError),
        ):
            await g.main()

        assert [(health["status"], health["dependencies"]["neo4j"]) for health in seen] == [("starting", "ok")]
        assert g.neo4j_verified is True
        assert g.rabbitmq_verified is False


class TestBrokerConnection:
    def test_a_dropped_connection_that_is_reconnecting_is_unhealthy(self) -> None:
        _verified()
        g.active_connection = _connection(connected=False)

        health = g.get_health_data()

        assert health["status"] == "unhealthy"
        assert health["dependencies"]["rabbitmq"] == "down"

    def test_a_closed_connection_object_is_unhealthy(self) -> None:
        _verified()
        connection = _connection(connected=True)
        connection.is_closed = True
        g.active_connection = connection

        assert g.get_health_data()["status"] == "unhealthy"

    def test_a_deliberately_closed_idle_connection_stays_healthy(self) -> None:
        # Every type done, its consumer cancelled and the connection closed on purpose.
        _verified()
        g.consumer_tags = {}
        g.completed_files = set(g.DATA_TYPES)
        g.message_counts = dict.fromkeys(g.DATA_TYPES, 10)
        g.active_connection = None

        health = g.get_health_data()

        assert health["status"] == "healthy"
        assert health["dependencies"]["rabbitmq"] == "closed"

    def test_health_follows_the_connection_back_up(self) -> None:
        _verified()
        connection = _connection(connected=False)
        g.active_connection = connection
        assert g.get_health_data()["status"] == "unhealthy"

        connection.connected.set()

        assert g.get_health_data()["status"] == "healthy"


@pytest.mark.asyncio
class TestNeo4jBackoff:
    @staticmethod
    def _failing_processor() -> tuple[Neo4jBatchProcessor, AsyncMock]:
        processor = Neo4jBatchProcessor(MagicMock(), BatchConfig(batch_size=1))
        write = AsyncMock(side_effect=ServiceUnavailable("Couldn't connect"))
        processor._process_artists_batch = write  # type: ignore[method-assign]
        return processor, write

    async def test_batch_engine_in_transient_backoff_is_unhealthy(self) -> None:
        _verified()
        g.active_connection = _connection(connected=True)
        processor, _ = self._failing_processor()
        g.batch_processor = processor

        await processor.add_message("artists", {"id": "1", "sha256": "h1"}, AsyncMock(), AsyncMock())

        health = g.get_health_data()
        assert health["status"] == "unhealthy"
        assert health["dependencies"]["neo4j"] == "backoff"
        assert health["neo4j_backoff"] == ["artists"]

    async def test_a_successful_retry_clears_the_backoff(self) -> None:
        _verified()
        g.active_connection = _connection(connected=True)
        processor, write = self._failing_processor()
        g.batch_processor = processor
        await processor.add_message("artists", {"id": "1", "sha256": "h1"}, AsyncMock(), AsyncMock())
        assert g.get_health_data()["status"] == "unhealthy"

        write.side_effect = None
        write.return_value = set()
        processor._engine._retry_at["artists"] = 0.0  # the backoff delay has passed
        assert await processor.flush_queue("artists")

        health = g.get_health_data()
        assert health["status"] == "healthy"
        assert health["neo4j_backoff"] == []

    async def test_a_retry_write_in_flight_stays_unhealthy(self) -> None:
        # Seen live: the retry's write waited out an 18 s reconnect cycle against a stopped Neo4j.
        # The engine had taken the batch off its queue, so pending read 0 and health went green.
        _verified()
        g.active_connection = _connection(connected=True)
        processor, write = self._failing_processor()
        g.batch_processor = processor
        await processor.add_message("artists", {"id": "1", "sha256": "h1"}, AsyncMock(), AsyncMock())

        entered, release = asyncio.Event(), asyncio.Event()

        async def reconnecting(_messages: list[Any]) -> set[int]:
            entered.set()
            await release.wait()
            raise ServiceUnavailable("Couldn't connect")

        write.side_effect = reconnecting
        processor._engine._retry_at["artists"] = 0.0
        retry = asyncio.create_task(processor._engine.flush("artists"))
        await entered.wait()

        assert processor._engine.snapshot()["pending"]["artists"] == 0  # type: ignore[index]
        health = g.get_health_data()
        assert health["status"] == "unhealthy"
        assert health["neo4j_backoff"] == ["artists"]

        release.set()
        assert await retry is False
        assert g.get_health_data()["status"] == "unhealthy"

    async def test_backoff_with_nothing_held_does_not_keep_health_red(self) -> None:
        # The engine resets its count only on a successful write. A key whose held work all left
        # (here, released) has nothing waiting on Neo4j, so it must not pin health to unhealthy.
        _verified()
        g.active_connection = _connection(connected=True)
        processor, _ = self._failing_processor()
        g.batch_processor = processor
        await processor.add_message("artists", {"id": "1", "sha256": "h1"}, AsyncMock(), AsyncMock())
        processor._engine._queues["artists"].clear()

        assert processor._engine.snapshot()["transient_attempts"]["artists"] == 1  # type: ignore[index]
        assert g.get_health_data()["status"] == "healthy"

    async def test_per_message_outage_backoff_is_unhealthy_until_a_write_succeeds(self) -> None:
        _verified()
        g.active_connection = _connection(connected=True)
        message = MagicMock()
        message.headers = {}
        message.nack = AsyncMock()

        await g.requeue_record(message)

        assert g.get_health_data()["status"] == "unhealthy"
        assert g.get_health_data()["dependencies"]["neo4j"] == "backoff"

        g.outage_backoff.reset()

        assert g.get_health_data()["status"] == "healthy"
