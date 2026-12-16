"""NEO4J_BATCH_MODE parsing: the shared boolean tokens pick a write path, anything else stops startup.

Before gm-discogs-graph-enricher-uobd only the exact text ``true`` enabled batch mode, so the
``1`` and ``yes`` the shared config treats as true silently selected the per-message path.
"""

from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import graphinator.graphinator as gm
from graphinator.config import GraphinatorConfig, batch_mode_from_env


@pytest.fixture(autouse=True)
def _required_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("NEO4J_HOST", "neo4j")
    monkeypatch.setenv("NEO4J_USERNAME", "user")
    monkeypatch.setenv("NEO4J_PASSWORD", "pass")
    monkeypatch.delenv("NEO4J_BATCH_MODE", raising=False)


def test_batch_mode_is_the_default() -> None:
    assert batch_mode_from_env() is True
    assert GraphinatorConfig.from_env().batch_mode is True


@pytest.mark.parametrize("value", ["true", "1", "yes", "on", "TRUE", "Yes", " on ", ""])
def test_shared_true_tokens_enable_batch_mode(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv("NEO4J_BATCH_MODE", value)
    assert GraphinatorConfig.from_env().batch_mode is True


@pytest.mark.parametrize("value", ["false", "0", "no", "off", "FALSE", " Off "])
def test_shared_false_tokens_disable_batch_mode(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv("NEO4J_BATCH_MODE", value)
    assert GraphinatorConfig.from_env().batch_mode is False


@pytest.mark.parametrize("value", ["maybe", "ture", "2", "enabled", "batch"])
def test_anything_else_is_rejected_not_defaulted(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv("NEO4J_BATCH_MODE", value)
    with pytest.raises(ValueError, match="Invalid NEO4J_BATCH_MODE"):
        GraphinatorConfig.from_env()


@pytest.mark.parametrize(("value", "expected"), [("1", True), ("yes", True), ("on", True), ("0", False), ("off", False)])
@pytest.mark.asyncio
async def test_main_takes_the_write_path_the_setting_names(monkeypatch: pytest.MonkeyPatch, value: str, expected: bool) -> None:
    """main() builds the batch processor exactly when NEO4J_BATCH_MODE says so."""
    monkeypatch.setenv("NEO4J_BATCH_MODE", value)
    monkeypatch.setenv("STARTUP_DELAY", "0")
    session = AsyncMock()
    session.run = AsyncMock(return_value=MagicMock(single=AsyncMock(return_value={"test": 1})))
    context = AsyncMock()
    context.__aenter__.return_value = session
    driver = MagicMock()
    driver.session = MagicMock(return_value=context)
    driver.close = AsyncMock()
    rabbit = AsyncMock()
    rabbit.connect = AsyncMock(return_value=None)
    processor = MagicMock()
    patches: list[Any] = [
        patch.object(gm.signal, "signal"),
        patch.object(gm, "setup_logging"),
        patch.object(gm, "setup_telemetry"),
        patch.object(gm, "start_event_loop_monitor"),
        patch.object(gm, "HealthServer"),
        patch.object(gm, "AsyncResilientNeo4jDriver", return_value=driver),
        patch.object(gm, "AsyncResilientRabbitMQ", return_value=rabbit),
        patch.object(gm, "Neo4jBatchProcessor", return_value=processor),
        # Stop right after the write path is chosen: a signal before the broker connects is a clean return.
        patch.object(gm, "shutdown_requested", True),
    ]
    for item in patches:
        item.start()
    try:
        await gm.main()
        assert gm.BATCH_MODE is expected
        assert (gm.batch_processor is processor) is expected
    finally:
        for item in reversed(patches):
            item.stop()
