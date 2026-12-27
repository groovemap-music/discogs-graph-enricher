"""End-to-end demo: start the service, publish the contract's fixture events, print the graph.

Run through ``just demo`` (``scripts/demo.sh`` starts the throwaway Neo4j and RabbitMQ and passes
their loopback endpoints in ``DEMO_*``). The events are the promoted ``groovemap.catalog-events``
contract's own ``fixture_payloads`` (one per entity type) in the envelope the producer sends,
``dump_version`` included, each followed by the ``file_complete`` marker that makes the service
flush its batch.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aio_pika
from meteorjson import dumps
from neo4j import GraphDatabase


ROOT = Path(__file__).resolve().parents[1]
CONTRACT = json.loads((ROOT / "contracts/catalog-events/v1/contract.json").read_text())
SCHEMA = json.loads((ROOT / "contracts/neo4j-schema/v1/constraints.json").read_text())
SOURCE = "discogs"
ENTITIES: list[str] = CONTRACT["sources"][SOURCE]["entities"]
EXCHANGE_PREFIX: str = CONTRACT["sources"][SOURCE]["default_exchange_prefix"]
TIMEOUT_SECONDS = 90
DUMP_VERSION = "20000101"
"""The demo's dump version: discogs-ingestion v0.6.0 and later stamp every data event with the
YYYYMMDD version of the dump it came from, which the contract declares as ``dump_version``."""


def build_events() -> list[tuple[str, dict[str, Any]]]:
    """(entity, event) pairs: a data event per entity from the contract fixtures, then its file_complete."""
    now = datetime.now(UTC).isoformat()
    events: list[tuple[str, dict[str, Any]]] = []
    for entity in ENTITIES:
        payload = CONTRACT["fixture_payloads"][SOURCE][entity]
        events.append((entity, {**payload, "type": "data", "id": f"contract-discogs-{entity}", "sha256": "a" * 64, "dump_version": DUMP_VERSION}))
    for entity in ENTITIES:
        events.append((entity, {"type": "file_complete", "data_type": entity, "timestamp": now, "total_processed": 1, "file": f"demo-{entity}.xml"}))
    return events


def apply_schema(driver: Any) -> None:
    """The service does not create schema; apply the pinned constraints, as database-schema would."""
    with driver.session(database="neo4j") as session:
        for constraint in SCHEMA["constraints"]:
            session.run(constraint["statement"]).consume()


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
        return port


def graph_counts(driver: Any) -> dict[str, int]:
    with driver.session(database="neo4j") as session:
        rows = session.run("MATCH (n) UNWIND labels(n) AS label RETURN label, count(*) AS n ORDER BY label").data()
    return {row["label"]: row["n"] for row in rows}


async def publish(amqp_port: str, service: subprocess.Popen[bytes]) -> None:
    deadline = time.monotonic() + TIMEOUT_SECONDS
    connection = None
    while connection is None:
        if service.poll() is not None:
            raise SystemExit(f"the service exited early with status {service.returncode}")
        try:
            connection = await aio_pika.connect(f"amqp://groovemap:groovemap@127.0.0.1:{amqp_port}/")
        except Exception:
            if time.monotonic() > deadline:
                raise
            await asyncio.sleep(1)
    async with connection:
        channel = await connection.channel()
        # The service declares the exchanges and queues; wait until its queues exist so nothing is dropped.
        for entity in ENTITIES:
            while True:
                if service.poll() is not None:
                    raise SystemExit(f"the service exited early with status {service.returncode}")
                try:
                    probe = await connection.channel()
                    await probe.declare_queue(f"{EXCHANGE_PREFIX}-graphinator-{entity}", passive=True)
                    await probe.close()
                    break
                except Exception:
                    if time.monotonic() > deadline:
                        raise
                    await asyncio.sleep(1)
        for entity, event in build_events():
            exchange = await channel.get_exchange(f"{EXCHANGE_PREFIX}-{entity}")
            await exchange.publish(aio_pika.Message(dumps(event), delivery_mode=aio_pika.DeliveryMode.PERSISTENT), routing_key="")


def main() -> int:
    uri, user, password = os.environ["DEMO_NEO4J_URI"], os.environ["DEMO_NEO4J_USER"], os.environ["DEMO_NEO4J_PASSWORD"]
    amqp_port = os.environ["DEMO_AMQP_PORT"]
    driver = GraphDatabase.driver(uri, auth=(user, password))
    apply_schema(driver)
    env = {
        **os.environ,
        "NEO4J_HOST": uri.removeprefix("bolt://").split(":")[0],
        "NEO4J_PORT": uri.rsplit(":", 1)[1],
        "NEO4J_USERNAME": user,
        "NEO4J_PASSWORD": password,
        "RABBITMQ_HOST": "127.0.0.1",
        "RABBITMQ_PORT": amqp_port,
        "RABBITMQ_USERNAME": "groovemap",
        "RABBITMQ_PASSWORD": "groovemap",
        "HEALTH_PORT": str(free_port()),
    }
    print("starting discogs-graph-enricher against the throwaway Neo4j and RabbitMQ ...", flush=True)
    log = tempfile.NamedTemporaryFile(prefix="discogs-graph-enricher-demo-", suffix=".log", delete=False)  # noqa: SIM115
    service = subprocess.Popen(["uv", "run", "discogs-graph-enricher"], cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)  # noqa: S607
    print(f"service log: {log.name}", flush=True)
    try:
        asyncio.run(publish(amqp_port, service))
        print(f"published {len(build_events())} contract fixture events; waiting for the graph ...", flush=True)
        deadline = time.monotonic() + TIMEOUT_SECONDS
        counts: dict[str, int] = {}
        while time.monotonic() < deadline:
            counts = graph_counts(driver)
            if all(counts.get(label, 0) for label in ("Artist", "Label", "Master", "Release")):
                break
            time.sleep(1)
        else:
            print(f"timed out waiting for the graph; saw {counts}", file=sys.stderr)
            return 1
        print("\nnodes by label:")
        for label, count in counts.items():
            print(f"  {label}: {count}")
        with driver.session(database="neo4j") as session:
            rows = session.run(
                "MATCH (r:Release)-[rel]->(x) RETURN r.title AS release, type(rel) AS rel, labels(x)[0] AS kind, "
                "toString(coalesce(x.name, x.title, x.id)) AS name ORDER BY rel, name LIMIT 10"
            ).data()
        print("\nthe fixture release and what it links to:")
        for row in rows:
            print(f"  ({row['release']}) -[{row['rel']}]-> {row['kind']} {row['name']}")
        Path(log.name).unlink(missing_ok=True)
        return 0
    finally:
        service.terminate()
        try:
            service.wait(timeout=30)
        except subprocess.TimeoutExpired:
            service.kill()
        driver.close()


if __name__ == "__main__":
    sys.exit(main())
