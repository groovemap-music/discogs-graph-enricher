"""ExtractionLatch owns its own state: nothing is shared between instances or with the module."""

from unittest.mock import AsyncMock, MagicMock

import pytest

from graphinator.extraction_latch import EXTRACTION_LATCH_UNKNOWN_VERSION, ExtractionLatch


def _latch(graph: object = None) -> ExtractionLatch:
    return ExtractionLatch(lambda: graph)


def test_new_latch_starts_empty() -> None:
    latch = _latch()
    assert latch.signals == set()
    assert latch.version is None
    assert EXTRACTION_LATCH_UNKNOWN_VERSION == "unknown"


def test_instances_do_not_share_state() -> None:
    first, second = _latch(), _latch()
    first.signals.add("artists")
    first.version = "20260101"
    assert second.signals == set()
    assert second.version is None
    assert first.lock is not second.lock


@pytest.mark.asyncio
async def test_load_without_a_driver_reports_nothing_signalled() -> None:
    assert await _latch(None).load("20260101") == set()


@pytest.mark.asyncio
async def test_persist_without_a_driver_raises() -> None:
    with pytest.raises(RuntimeError, match="Neo4j driver is not initialized"):
        await _latch(None).persist("20260101", {"artists"})


@pytest.mark.asyncio
async def test_the_driver_is_read_at_call_time() -> None:
    """A driver installed after construction (service startup) is the one the latch uses."""
    holder: dict[str, object] = {"graph": None}
    latch = ExtractionLatch(lambda: holder["graph"])
    assert await latch.load("v") == set()

    result = MagicMock()
    result.single = AsyncMock(return_value={"signals": ["labels", "artists"]})
    session = MagicMock()
    session.run = AsyncMock(return_value=result)
    graph = MagicMock()
    graph.session.return_value.__aenter__ = AsyncMock(return_value=session)
    graph.session.return_value.__aexit__ = AsyncMock(return_value=False)
    holder["graph"] = graph

    assert await latch.load("v") == {"artists", "labels"}


@pytest.mark.asyncio
async def test_record_publishes_only_after_persist_and_switches_version() -> None:
    latch = _latch()
    latch.load = AsyncMock(return_value={"artists"})  # type: ignore[method-assign]
    latch.persist = AsyncMock()  # type: ignore[method-assign]

    assert await latch.record("v1", "labels") == {"artists", "labels"}
    assert latch.version == "v1"
    assert latch.signals == {"artists", "labels"}

    latch.persist = AsyncMock(side_effect=RuntimeError("write failed"))  # type: ignore[method-assign]
    with pytest.raises(RuntimeError):
        await latch.record("v1", "masters")
    assert latch.signals == {"artists", "labels"}
