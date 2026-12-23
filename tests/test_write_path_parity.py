"""The single-record path and the batch path run the same statements for the same record.

gm-discogs-graph-enricher-uobd: the per-message path (``NEO4J_BATCH_MODE=false``) kept its own
copy of every row builder and Cypher statement, and the copies had drifted. It dropped the
release's catalog number, MERGEd a blank Genre and Style, wrote "Unknown Artist" style
placeholder names, and wrote the Discogs "0" master sentinel as a real Master. It now calls
the batch path's ``write_*`` functions with a one-record batch. These tests hold that in place
without a database: for every record in the shared corpus, the statements and parameters the
two paths send are identical. ``tests/integration/test_write_path_parity_real.py`` compares
the resulting graphs on a real Neo4j.
"""

from __future__ import annotations

import json
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from aio_pika.abc import AbstractIncomingMessage
from common import normalize_record
from common.delivery import Settlement

from graphinator.batch_processor import PendingMessage
from graphinator.batch_projection import Neo4jBatchProjector
from graphinator.entity_projection import process_artist, process_label, process_master, process_release
from tests.write_path_corpus import DATA_TYPE_ORDER, rounds


SINGLE = {"artists": process_artist, "labels": process_label, "masters": process_master, "releases": process_release}
Call = tuple[str, dict[str, Any]]


class RecordingTx:
    """A transaction that records every statement; no node exists yet, so every record writes."""

    def __init__(self) -> None:
        self.calls: list[Call] = []

    async def run(self, cypher: str, **params: Any) -> Any:
        self.calls.append((cypher, params))
        result = MagicMock()
        result.single = AsyncMock(return_value=None)
        return result


class _NoRows:
    def __aiter__(self) -> _NoRows:
        return self

    async def __anext__(self) -> Any:
        raise StopAsyncIteration


async def single_writes(data_type: str, record: dict[str, Any]) -> list[Call]:
    """The statements the single-record path sends after its version-gate read."""
    tx = RecordingTx()
    assert await SINGLE[data_type](tx, normalize_record(data_type, record)) is True
    gate_read, *writes = tx.calls
    assert "RETURN n.sha256 AS hash" in gate_read[0]
    return writes


async def batch_writes(data_type: str, record: dict[str, Any]) -> list[Call]:
    """The statements the batch path sends inside its write transaction for a one-record batch."""
    tx = RecordingTx()
    session = AsyncMock()
    session.run = AsyncMock(return_value=_NoRows())

    async def execute_write(fn: Any) -> Any:
        return await fn(tx)

    session.execute_write = AsyncMock(side_effect=execute_write)
    context = AsyncMock()
    context.__aenter__.return_value = session
    context.__aexit__.return_value = None
    driver = MagicMock()
    driver.session = MagicMock(return_value=context)
    message = PendingMessage(data_type, normalize_record(data_type, record), AsyncMock(), AsyncMock())
    (result,) = await Neo4jBatchProjector(driver).write(data_type, [message])
    assert result.settlement is Settlement.ACK
    return tx.calls


def corpus() -> list[Any]:
    return [
        pytest.param(data_type, record, id=f"round{index + 1}-{data_type}-{record['id']}")
        for index, records in enumerate(rounds())
        for data_type in DATA_TYPE_ORDER
        for record in records[data_type]
    ]


@pytest.mark.parametrize(("data_type", "record"), corpus())
@pytest.mark.asyncio
async def test_both_paths_send_the_same_statements(data_type: str, record: dict[str, Any]) -> None:
    single = await single_writes(data_type, json.loads(json.dumps(record)))
    batch = await batch_writes(data_type, json.loads(json.dumps(record)))

    assert single
    assert single == batch


def _release(release_id: str) -> dict[str, Any]:
    (record,) = [release for release in rounds()[0]["releases"] if release["id"] == release_id]
    return record


def _rows(calls: list[Call], key: str) -> list[dict[str, Any]]:
    return [row for _, params in calls for row in params.get(key, [])]


@pytest.mark.asyncio
async def test_single_path_writes_the_catalog_number() -> None:
    """The release's first label's catno reaches Release.catalog_number on the single path too."""
    calls = await single_writes("releases", _release("8"))

    (release,) = _rows(calls, "releases")
    assert release["metadata"] == {"catalog_number": "CAT-001"}
    (node_write,) = [cypher for cypher, params in calls if "releases" in params]
    assert "r += release.metadata" in node_write


@pytest.mark.parametrize("data_type", ["masters", "releases"])
@pytest.mark.asyncio
async def test_single_path_merges_no_blank_genre_or_style(data_type: str) -> None:
    """A blank genre or style in the record creates no Genre or Style node and no edge."""
    record = rounds()[0][data_type][0]
    assert "" in record["genres"]
    assert "" in record["styles"]

    calls = await single_writes(data_type, record)

    merged_names = [name for cypher, params in calls if "MERGE (:Genre" in cypher or "MERGE (:Style" in cypher for name in params["names"]]
    assert merged_names
    assert "" not in merged_names
    assert all(row["genre"] for row in _rows(calls, "genres"))
    assert all(row["style"] for row in _rows(calls, "styles"))
    assert all(pair["genre"] and pair["style"] for pair in _rows(calls, "pairs"))


@pytest.mark.parametrize(
    ("data_type", "record_id", "rows_key", "name_key"),
    [("artists", "A5", "artists", "name"), ("labels", "L4", "labels", "name"), ("masters", "M2", "masters", "title")],
)
@pytest.mark.asyncio
async def test_single_path_invents_no_placeholder_name(data_type: str, record_id: str, rows_key: str, name_key: str) -> None:
    """A record without a name or title leaves the property unset, as the batch path does."""
    (record,) = [item for item in rounds()[0][data_type] if item["id"] == record_id]
    assert name_key not in record

    calls = await single_writes(data_type, record)

    (row,) = _rows(calls, rows_key)
    assert row.get(name_key) is None
    assert "Unknown" not in json.dumps([params for _, params in calls])


@pytest.mark.asyncio
async def test_single_path_writes_no_sentinel_master_for_a_masterless_release() -> None:
    calls = await single_writes("releases", _release("9"))

    assert _rows(calls, "masters") == []
    assert not [cypher for cypher, _ in calls if "MERGE (m:Master" in cypher]


@pytest.mark.parametrize("master_id", ["0", 0, "", " 0 "])
@pytest.mark.asyncio
async def test_single_handler_dead_letters_a_sentinel_master_id_as_the_batch_path_does(master_id: Any, mock_neo4j_driver: MagicMock) -> None:
    """The master stream's "no master" id is rejected on both paths instead of becoming one shared fake Master."""
    from graphinator.graphinator import on_master_message

    message = AsyncMock(spec=AbstractIncomingMessage)
    message.body = json.dumps({"id": master_id, "title": "M", "sha256": "h"}).encode()
    message.headers = None

    with patch("graphinator.graphinator.graph", mock_neo4j_driver):
        await on_master_message(message)

    message.nack.assert_awaited_once_with(requeue=False)
    message.ack.assert_not_awaited()
    mock_neo4j_driver.session.assert_not_called()


@pytest.mark.asyncio
async def test_batch_gate_read_is_outside_the_write_transaction() -> None:
    """The batch gate reads in the session, not the write transaction, and the comments say so.

    gm-discogs-graph-enricher-jflg: the comments claimed one session made the check and write
    atomic. They are separate transactions; only the engine's per-key lock (one process)
    serialises batches.
    """
    from pathlib import Path

    import graphinator.batch_projection as module

    events: list[str] = []
    tx = RecordingTx()
    session = AsyncMock()

    async def run(*_args: Any, **_kwargs: Any) -> _NoRows:
        events.append("gate-read")
        return _NoRows()

    async def execute_write(fn: Any) -> Any:
        events.append("write-transaction")
        return await fn(tx)

    session.run = AsyncMock(side_effect=run)
    session.execute_write = AsyncMock(side_effect=execute_write)
    context = AsyncMock()
    context.__aenter__.return_value = session
    context.__aexit__.return_value = None
    driver = MagicMock()
    driver.session = MagicMock(return_value=context)
    record = {"id": "1", "name": "A", "sha256": "h"}
    message = PendingMessage("artists", record, AsyncMock(), AsyncMock())
    await Neo4jBatchProjector(driver).write("artists", [message])

    assert events == ["gate-read", "write-transaction"]
    assert all("gate-read" not in call[0] for call in tx.calls)
    source = Path(module.__file__).read_text()
    assert "avoid TOCTOU race" not in source
    assert "ensure atomicity" not in source
