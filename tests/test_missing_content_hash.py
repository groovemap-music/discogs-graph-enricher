"""A record without a sha256 is dead-lettered, never acknowledged unwritten (judge finding F4).

E1: the record ``{"id": "42", "name": "No Hash"}``, whose node is not in the graph, went
through batch mode with ``ack calls=1 nack calls=0 write transactions=0 statements=0``.
The missing stored hash and the missing incoming hash were both ``None``, so the hash
gate read the record as already up to date. The single-record path raised
``KeyError: 'sha256'`` for the same record and requeued it. The catalog-events v1 event
schema requires ``sha256`` on every data event, so the record is invalid input.
"""

from __future__ import annotations

import hashlib
import json
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from aio_pika.abc import AbstractIncomingMessage
from common.delivery import Settlement
from meteorjson import dumps

from graphinator import telemetry as gm_telemetry
from graphinator.batch_processor import BatchConfig, Neo4jBatchProcessor
from graphinator.entity_projection import process_artist
from graphinator.graphinator import HANDLERS
from graphinator.record_version import MissingContentHashError, has_missing_hash, record_hash
from tests.test_record_version import NODE_ROWS, NODE_WRITES, RecordingTx, SingleRecordTx, _Rows, message, project, record


if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable


ROOT = Path(__file__).resolve().parents[1]
CONTRACT_DIR = ROOT / "contracts/catalog-events/v1"
DATA_TYPES = ["artists", "labels", "masters", "releases"]
NO_HASH = pytest.mark.parametrize(
    "hashless",
    [
        pytest.param({}, id="absent"),
        pytest.param({"sha256": None}, id="null"),
        pytest.param({"sha256": 42}, id="not-a-string"),
    ],
)


class CountingGraph:
    """A driver for a graph holding none of the records: counts every read, write and statement."""

    def __init__(self) -> None:
        self.sessions = 0
        self.reads = 0
        self.write_transactions = 0
        self.tx = RecordingTx()

    @asynccontextmanager
    async def session(self, database: str) -> AsyncIterator[CountingGraph]:
        assert database == "neo4j"
        self.sessions += 1
        yield self

    async def run(self, query: str, **parameters: Any) -> _Rows:
        assert "sha256 AS hash" in query
        self.reads += 1
        return _Rows([{"id": i, "hash": None, "version": None} for i in parameters["ids"]])

    async def execute_write(self, work: Callable[[RecordingTx], Awaitable[Any]]) -> Any:
        self.write_transactions += 1
        return await work(self.tx)


def hashless_record(data_type: str, hashless: dict[str, Any]) -> dict[str, Any]:
    data: dict[str, Any] = {"id": "42", **hashless}
    data["title" if data_type in {"masters", "releases"} else "name"] = "No Hash"
    return data


class TestBatchIntake:
    """E1, re-run: batch mode at batch size 1, so the old code flushed (and acked) at once."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data_type", DATA_TYPES)
    @NO_HASH
    async def test_a_record_without_a_hash_is_dead_lettered_before_any_graph_work(self, data_type: str, hashless: dict[str, Any]) -> None:
        graph = CountingGraph()
        processor = Neo4jBatchProcessor(graph, BatchConfig(batch_size=1))
        ack, nack = AsyncMock(), AsyncMock()

        accepted = await processor.add_message(data_type, hashless_record(data_type, hashless), ack, nack)

        assert accepted is False
        assert (ack.await_count, nack.await_count) == (0, 1)
        assert (graph.sessions, graph.reads, graph.write_transactions, graph.tx.calls) == (0, 0, 0, [])
        assert processor._engine.snapshot()["pending"][data_type] == 0  # type: ignore[index]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data_type", DATA_TYPES)
    async def test_the_same_record_with_a_hash_is_written(self, data_type: str) -> None:
        graph = CountingGraph()
        processor = Neo4jBatchProcessor(graph, BatchConfig(batch_size=1))
        ack, nack = AsyncMock(), AsyncMock()

        accepted = await processor.add_message(data_type, hashless_record(data_type, {"sha256": "a" * 64}), ack, nack)

        assert accepted is True
        assert (ack.await_count, nack.await_count) == (1, 0)
        assert graph.write_transactions == 1
        [written] = graph.tx.rows(NODE_WRITES[data_type], NODE_ROWS[data_type])
        assert (written["id"], written["sha256"]) == ("42", "a" * 64)


class TestProjector:
    """The projector rejects a hashless record on its own, so no path can ack it unwritten."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data_type", DATA_TYPES)
    @NO_HASH
    async def test_a_hashless_record_is_rejected_and_the_rest_of_its_batch_written(self, data_type: str, hashless: dict[str, Any]) -> None:
        graph = CountingGraph()

        settlements = await project(graph, data_type, hashless_record(data_type, hashless), record(data_type, "7", "h"))  # type: ignore[arg-type]

        assert settlements == [Settlement.REJECT, Settlement.ACK]
        assert [row["id"] for row in graph.tx.rows(NODE_WRITES[data_type], NODE_ROWS[data_type])] == ["7"]

    @pytest.mark.asyncio
    async def test_a_batch_of_only_hashless_records_opens_no_session(self) -> None:
        graph = CountingGraph()
        processor = Neo4jBatchProcessor(graph)

        with patch("graphinator.batch_processor.logger"):
            rejected = await processor._process_artists_batch([message("artists", hashless_record("artists", {}))])

        assert rejected == {0}
        assert graph.sessions == 0


class TestSingleRecordPath:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("data_type", DATA_TYPES)
    @patch("graphinator.graphinator.shutdown_requested", False)
    async def test_a_record_without_a_hash_is_dead_lettered_before_any_write(self, data_type: str, collector: Any) -> None:
        incoming = AsyncMock(spec=AbstractIncomingMessage)
        incoming.body = dumps(hashless_record(data_type, {}))
        driver = MagicMock()

        with patch("graphinator.graphinator.graph", driver):
            await HANDLERS[data_type](incoming)

        # Dead-lettered, not requeued: no retry can add the missing hash.
        incoming.nack.assert_awaited_once_with(requeue=False)
        incoming.ack.assert_not_called()
        driver.session.assert_not_called()
        [consumed_attrs] = collector.attributes(gm_telemetry.MESSAGING_CONSUMED_MESSAGES)
        assert consumed_attrs["error.type"] == "MissingContentHashError"
        [attrs] = collector.attributes(gm_telemetry.PIPELINE_MESSAGES)
        assert attrs["outcome"] == "failed"

    @pytest.mark.asyncio
    async def test_the_projection_names_the_missing_hash(self) -> None:
        with pytest.raises(MissingContentHashError):
            await process_artist(SingleRecordTx(None), {"id": "42", "name": "No Hash"})


class TestRecordHash:
    def test_a_string_hash_is_returned(self) -> None:
        assert record_hash({"sha256": "abc"}) == "abc"
        assert has_missing_hash({"sha256": "abc"}) is False

    @pytest.mark.parametrize("value", [None, 42, b"abc", ["abc"]])
    def test_anything_else_is_missing(self, value: Any) -> None:
        with pytest.raises(MissingContentHashError):
            record_hash({"sha256": value})
        assert has_missing_hash({"sha256": value}) is True

    def test_an_absent_hash_is_missing(self) -> None:
        assert has_missing_hash({"id": "42"}) is True


class TestEventSchemaContract:
    """The promoted event schema pins the fields the consumer depends on."""

    @staticmethod
    def contract() -> dict[str, Any]:
        loaded: dict[str, Any] = json.loads((CONTRACT_DIR / "contract.json").read_text())
        return loaded

    @classmethod
    def schema(cls) -> dict[str, Any]:
        loaded: dict[str, Any] = json.loads((CONTRACT_DIR / cls.contract()["event_schema"]).read_text())
        return loaded

    @classmethod
    def data_event(cls, data_type: str) -> dict[str, Any]:
        """A data event built from the contract's fixture payload, with the fields the schema requires."""
        payload = cls.contract()["fixture_payloads"]["discogs"][data_type]
        return {**payload, "type": "data", "id": f"contract-discogs-{data_type}", "sha256": "a" * 64}

    def test_the_schema_the_contract_names_is_promoted_unchanged(self) -> None:
        contract = self.contract()
        schema_file = CONTRACT_DIR / contract["event_schema"]

        assert schema_file.is_file()
        assert hashlib.sha256(schema_file.read_bytes()).hexdigest() == contract["event_schema_sha256"]

    def test_the_schema_requires_a_string_id_and_sha256_on_data_events(self) -> None:
        data = self.schema()["$defs"]["data"]

        assert {"id", "sha256"} <= set(data["required"])
        assert data["properties"]["id"]["type"] == "string"
        assert data["properties"]["sha256"]["type"] == "string"

    @staticmethod
    def consumer_required() -> list[str]:
        # `type` routes markers apart from data events upstream of add_message; the record
        # fields the consumer depends on are every other field the schema requires.
        return [field for field in TestEventSchemaContract.schema()["$defs"]["data"]["required"] if field != "type"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data_type", DATA_TYPES)
    async def test_a_fixture_event_is_accepted(self, data_type: str) -> None:
        processor = Neo4jBatchProcessor(CountingGraph(), BatchConfig(batch_size=1))
        ack, nack = AsyncMock(), AsyncMock()

        assert await processor.add_message(data_type, self.data_event(data_type), ack, nack) is True
        nack.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data_type", DATA_TYPES)
    async def test_a_fixture_event_missing_any_required_field_is_dead_lettered(self, data_type: str) -> None:
        required = self.consumer_required()
        assert required, "the event schema requires no record fields"
        for field in required:
            graph = CountingGraph()
            processor = Neo4jBatchProcessor(graph, BatchConfig(batch_size=1))
            ack, nack = AsyncMock(), AsyncMock()
            event = {key: value for key, value in self.data_event(data_type).items() if key != field}

            assert await processor.add_message(data_type, event, ack, nack) is False, field
            assert (ack.await_count, nack.await_count, graph.write_transactions) == (0, 1, 0), field
