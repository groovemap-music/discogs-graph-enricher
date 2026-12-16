"""Numeric settings: a malformed number stops startup with one line naming it, never a traceback or a Neo4j blame."""

import importlib

import pytest

from graphinator import graphinator as gm
from graphinator.config import GraphinatorConfig


@pytest.fixture(autouse=True)
def _required_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("NEO4J_HOST", "localhost")
    monkeypatch.setenv("NEO4J_USERNAME", "neo4j")
    monkeypatch.setenv("NEO4J_PASSWORD", "password")
    monkeypatch.setenv("RABBITMQ_USERNAME", "guest")
    monkeypatch.setenv("RABBITMQ_PASSWORD", "guest")


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("NEO4J_BATCH_SIZE", "abc"),
        ("NEO4J_BATCH_SIZE", "0"),
        ("CONSUMER_CANCEL_DELAY", "5m"),
        ("CONSUMER_CANCEL_DELAY", "-1"),
        ("QUEUE_CHECK_INTERVAL", "1.5"),
        ("MARKER_CHECK_INTERVAL", "x"),
        ("STUCK_CHECK_INTERVAL", "x"),
        ("STARTUP_IDLE_TIMEOUT", "x"),
        ("IDLE_LOG_INTERVAL", "x"),
        ("STARTUP_DELAY", "soon"),
        ("NEO4J_BATCH_MAX_REQUEUES", "many"),
        ("NEO4J_BATCH_FLUSH_INTERVAL", "fast"),
        ("NEO4J_BATCH_MAX_HOLD_S", "nan"),
        ("NEO4J_BATCH_MAX_WRITE_S", "-3"),
    ],
)
def test_bad_number_is_rejected_naming_the_setting(monkeypatch: pytest.MonkeyPatch, name: str, value: str) -> None:
    monkeypatch.setenv(name, value)
    with pytest.raises(ValueError, match=f"Invalid {name} {value!r}"):
        GraphinatorConfig.from_env()


def test_defaults_and_good_values_pass(monkeypatch: pytest.MonkeyPatch) -> None:
    GraphinatorConfig.from_env()
    monkeypatch.setenv("NEO4J_BATCH_SIZE", " 250 ")
    monkeypatch.setenv("NEO4J_BATCH_MAX_HOLD_S", "12.5")
    GraphinatorConfig.from_env()


def test_importing_the_service_with_a_bad_number_does_not_crash(monkeypatch: pytest.MonkeyPatch) -> None:
    """The old module-level int() raised ValueError at import, before any log line."""
    monkeypatch.setenv("NEO4J_BATCH_SIZE", "abc")
    monkeypatch.setenv("CONSUMER_CANCEL_DELAY", "5m")
    try:
        reloaded = importlib.reload(gm)
        assert reloaded.BATCH_SIZE == 100
        assert reloaded.CONSUMER_CANCEL_DELAY == 300
    finally:
        monkeypatch.undo()
        importlib.reload(gm)


@pytest.mark.asyncio
async def test_main_reports_a_bad_number_as_configuration_error(monkeypatch: pytest.MonkeyPatch) -> None:
    from unittest.mock import patch

    monkeypatch.setenv("CONSUMER_CANCEL_DELAY", "5m")
    with (
        patch.object(gm.signal, "signal"),
        patch.object(gm, "setup_logging"),
        patch.object(gm, "setup_telemetry"),
        patch.object(gm, "start_event_loop_monitor"),
        patch.object(gm, "AsyncResilientNeo4jDriver") as driver,
        patch.object(gm.logger, "error") as log_error,
        pytest.raises(gm.StartupError, match="configuration error"),
    ):
        await gm.main()
    driver.assert_not_called()
    assert "CONSUMER_CANCEL_DELAY" in log_error.call_args.kwargs["error"]


@pytest.mark.asyncio
async def test_rejected_batch_bound_is_not_blamed_on_neo4j(monkeypatch: pytest.MonkeyPatch) -> None:
    from unittest.mock import patch

    monkeypatch.setenv("STARTUP_DELAY", "0")
    with (
        patch.object(gm.signal, "signal"),
        patch.object(gm, "setup_logging"),
        patch.object(gm, "setup_telemetry"),
        patch.object(gm, "start_event_loop_monitor"),
        patch.object(gm, "HealthServer"),
        patch.object(gm, "BATCH_MAX_HOLD_S", 10_000_000.0),
        patch.object(gm, "AsyncResilientNeo4jDriver") as driver,
        patch.object(gm.logger, "error") as log_error,
        pytest.raises(gm.StartupError, match="configuration error"),
    ):
        await gm.main()
    driver.assert_not_called()
    assert log_error.call_args.args[0] == "❌ Configuration error"
