"""A long Neo4j outage must not break the shared backoff, so no message is ever left unsettled.

groovemap-runtime doubles the retry delay per consecutive transient failure. Before v0.3.3 the
power overflowed a float at the 1025th failure in a row: ``run_delivery`` then left its message
unsettled and ``AsyncBatchEngine`` dropped the batch it had taken. Both tests drive this
service's own delivery path past that point with the sleep stubbed, and fail on the old pin.
"""

import json
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import common.batch as common_batch
import pytest
from aio_pika.abc import AbstractIncomingMessage
from common.db_resilience import DatabaseUnavailableError
from common.outage_backoff import OutageBackoff
from neo4j.exceptions import ServiceUnavailable

from graphinator.batch_processor import BatchConfig, Neo4jBatchProcessor
from graphinator.graphinator import on_artist_message


# Past the 1025th failure in a row, where the unbounded power overflows a float.
FAILURES = 1100

# The autouse fixture in conftest replaces ``wait`` to skip the sleep; these tests want the real one.
_REAL_WAIT = OutageBackoff.wait


@pytest.mark.asyncio
@patch("graphinator.graphinator.shutdown_requested", False)
async def test_per_message_path_requeues_every_delivery_through_a_long_outage(
    monkeypatch: pytest.MonkeyPatch, sample_artist_data: dict[str, Any]
) -> None:
    monkeypatch.setattr(OutageBackoff, "wait", _REAL_WAIT)
    delays: list[float] = []

    async def fake_sleep(delay: float) -> None:
        delays.append(delay)

    monkeypatch.setattr("common.outage_backoff.asyncio.sleep", fake_sleep)
    backoff = OutageBackoff("test")
    messages = []

    with (
        patch("graphinator.graphinator.graph") as mock_graph,
        patch("graphinator.graphinator.outage_backoff", backoff),
    ):
        mock_graph.session.side_effect = ServiceUnavailable("Connection lost")
        for _ in range(FAILURES):
            message = AsyncMock(spec=AbstractIncomingMessage)
            message.body = json.dumps(sample_artist_data).encode()
            await on_artist_message(message)
            messages.append(message)

    assert backoff.consecutive_failures == FAILURES
    assert len(delays) == FAILURES
    assert max(delays) == backoff.max_delay
    assert delays[-1] == backoff.max_delay
    for message in messages:
        message.nack.assert_awaited_once_with(requeue=True)
        message.ack.assert_not_awaited()


@pytest.mark.asyncio
async def test_batch_engine_keeps_its_records_through_a_long_outage(monkeypatch: pytest.MonkeyPatch) -> None:
    # The hold bound would return the record to RabbitMQ long before 1,100 failures; switch it off to reach them.
    config = BatchConfig(batch_size=1, backoff_initial=1.0, backoff_max=30.0, max_hold_s=None, max_requeues=None)
    processor = Neo4jBatchProcessor(MagicMock(), config)
    processor._process_artists_batch = AsyncMock(side_effect=DatabaseUnavailableError("neo4j down"))  # type: ignore[method-assign]
    ack, nack = AsyncMock(), AsyncMock()

    # The engine holds a failing key off on a monotonic clock; a fake one steps past each hold.
    clock = 1_000.0
    monkeypatch.setattr(common_batch, "monotonic", lambda: clock)

    assert await processor.add_message("artists", {"id": "1", "sha256": "h1"}, ack, nack)
    for _ in range(FAILURES):
        clock += config.backoff_max + 1
        assert await processor._engine.flush("artists") is False

    snapshot = processor._engine.snapshot()
    assert snapshot["pending"]["artists"] == 1  # type: ignore[index]
    assert processor._process_artists_batch.await_count >= FAILURES  # type: ignore[attr-defined]
    ack.assert_not_awaited()
    nack.assert_not_awaited()

    # The outage ends: the same record is written and acknowledged, not lost.
    processor._process_artists_batch = AsyncMock(return_value=set())  # type: ignore[method-assign]
    clock += config.backoff_max + 1
    assert await processor._engine.flush("artists") is True
    ack.assert_awaited_once()
    assert processor._engine.snapshot()["pending"]["artists"] == 0  # type: ignore[index]


class _StopAfterDriver(Exception):
    """Raised by the stand-in driver so main() stops right after the driver is built."""


async def _run_main_to_driver(monkeypatch: pytest.MonkeyPatch, **env: str) -> dict[str, Any]:
    """Run the service's own start-up as far as its Neo4j driver and return the driver's keyword arguments."""
    from graphinator.graphinator import main

    for name, value in env.items():
        monkeypatch.setenv(name, value)
    captured: dict[str, Any] = {}

    def driver(**kwargs: Any) -> None:
        captured.update(kwargs)
        raise _StopAfterDriver

    with (
        patch("graphinator.graphinator.setup_logging"),
        patch("graphinator.graphinator.setup_telemetry"),
        patch("graphinator.graphinator.start_event_loop_monitor"),
        patch("graphinator.graphinator.HealthServer"),
        patch("graphinator.graphinator.AsyncResilientNeo4jDriver", side_effect=driver),
        pytest.raises(_StopAfterDriver),
    ):
        await main()
    return captured


@pytest.mark.asyncio
async def test_neo4j_tls_on_gives_an_encrypted_driver(monkeypatch: pytest.MonkeyPatch) -> None:
    # Runtime 0.1.0 ignored "on" and left Bolt in plaintext; it is an accepted true value now.
    kwargs = await _run_main_to_driver(monkeypatch, NEO4J_TLS_ENABLED="on")

    assert kwargs["encrypted"] is True
    assert "trusted_certificates" in kwargs


@pytest.mark.asyncio
async def test_neo4j_tls_unset_keeps_bolt_plaintext(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("NEO4J_TLS_ENABLED", raising=False)
    kwargs = await _run_main_to_driver(monkeypatch)

    assert "encrypted" not in kwargs


@pytest.mark.asyncio
@pytest.mark.parametrize("variable", ["NEO4J_TLS_ENABLED", "NEO4J_TLS_VERIFY"])
async def test_neo4j_tls_typo_stops_start_up_and_names_the_variable(monkeypatch: pytest.MonkeyPatch, variable: str) -> None:
    from graphinator.graphinator import main

    monkeypatch.setenv("NEO4J_TLS_ENABLED", "true")
    monkeypatch.setenv(variable, "enable")

    with (
        patch("graphinator.graphinator.setup_logging"),
        patch("graphinator.graphinator.setup_telemetry"),
        patch("graphinator.graphinator.start_event_loop_monitor"),
        patch("graphinator.graphinator.HealthServer"),
        patch("graphinator.graphinator.AsyncResilientNeo4jDriver") as driver,
        pytest.raises(ValueError, match=variable),
    ):
        await main()
    driver.assert_not_called()
