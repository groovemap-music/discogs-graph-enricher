"""The dead-letter depth read: a count the broker does not report is unknown, never an empty queue.

Removed-record marking runs only for a type whose DLQ is empty, so reading a missing count as 0
would let it mark records whose new copy was dead-lettered. The real broker read is
``tests/integration/test_dead_letter_depth_real.py``.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from graphinator import graphinator


def broker_reporting(count: Any) -> MagicMock:
    """An AsyncResilientRabbitMQ class whose passive declare reports ``count`` messages."""
    declared = SimpleNamespace(declaration_result=SimpleNamespace(message_count=count))
    channel = MagicMock()
    channel.declare_queue = AsyncMock(return_value=declared)
    connection = MagicMock()
    connection.channel = AsyncMock(return_value=channel)
    connection.close = AsyncMock()
    manager = MagicMock()
    manager.connect = AsyncMock(return_value=connection)
    return MagicMock(return_value=manager)


@pytest.fixture(autouse=True)
def configured(monkeypatch: pytest.MonkeyPatch) -> None:
    """A config to build the broker URL from; the broker itself is the stand-in above."""
    monkeypatch.setattr(graphinator, "config", SimpleNamespace(amqp_connection="amqp://unused"))


@pytest.mark.asyncio
@pytest.mark.parametrize("count", [None, "3", 2.0, True], ids=["missing", "text", "float", "bool"])
async def test_a_count_the_broker_does_not_report_is_unknown(monkeypatch: pytest.MonkeyPatch, count: Any) -> None:
    monkeypatch.setattr(graphinator, "AsyncResilientRabbitMQ", broker_reporting(count))

    assert await graphinator.dead_letter_depth("artists") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("count", [0, 4])
async def test_a_reported_count_is_returned(monkeypatch: pytest.MonkeyPatch, count: int) -> None:
    monkeypatch.setattr(graphinator, "AsyncResilientRabbitMQ", broker_reporting(count))

    assert await graphinator.dead_letter_depth("artists") == count


@pytest.mark.asyncio
async def test_an_unknown_depth_fails_the_marking_step_so_it_is_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    """mark_removed_records retries on None instead of marking: the caller side of the same rule."""
    monkeypatch.setattr(graphinator, "graph", MagicMock())
    monkeypatch.setattr(graphinator, "dead_letter_depth", AsyncMock(return_value=None))
    token = graphinator._maintenance_version.set("20261201")
    try:
        assert await graphinator.mark_removed_records() is False
    finally:
        graphinator._maintenance_version.reset(token)
    graphinator.graph.session.assert_not_called()
