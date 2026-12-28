"""Real-engine checks for the Cypher write paths mocks cannot validate."""

from __future__ import annotations

import asyncio
import os
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio
from common.credit_roles import ALL_CATEGORIES
from neo4j import AsyncDriver, AsyncGraphDatabase
from neo4j.exceptions import ServiceUnavailable

import graphinator.graphinator as graphinator
from graphinator import label_longevity_rank
from graphinator.batch_processor import BatchConfig, Neo4jBatchProcessor, PendingMessage
from graphinator.entity_projection import process_artist, process_label, process_release
from graphinator.person_credits import CREDIT_COUNT_PROPERTIES, build_credit_count_page_cypher


pytestmark = pytest.mark.integration

# Preserve real helpers before the default suite fixture substitutes an in-memory latch.
_LOAD_EXTRACTION_SIGNALS = graphinator.latch.load
_PERSIST_EXTRACTION_SIGNALS = graphinator.latch.persist


def pending(data_type: str, data: dict[str, Any]) -> PendingMessage:
    """Build one batch message; settlement belongs to the queue-level tests."""
    return PendingMessage(data_type, data, AsyncMock(), AsyncMock())


async def enqueue(processor: Neo4jBatchProcessor, message: PendingMessage) -> None:
    await processor._engine.submit(message.data_type, message, message)


@pytest_asyncio.fixture
async def neo4j_driver() -> AsyncDriver:
    """Connect to the disposable Neo4j started by ``just test-integration``."""
    driver = AsyncGraphDatabase.driver(
        os.environ["NEO4J_URI"],
        auth=(os.environ.get("NEO4J_INTEGRATION_USER", "neo4j"), os.environ["NEO4J_INTEGRATION_PASSWORD"]),
    )
    await driver.verify_connectivity()
    try:
        yield driver
    finally:
        async with driver.session(database="neo4j") as session:
            await session.run("MATCH (node) DETACH DELETE node")
        await driver.close()


async def one(driver: AsyncDriver, query: str, **parameters: Any) -> dict[str, Any]:
    """Run a read assertion and return its one record as a plain mapping."""
    async with driver.session(database="neo4j") as session:
        result = await session.run(query, **parameters)
        record = await result.single(strict=True)
        return dict(record)


@pytest.mark.asyncio
async def test_concurrent_first_signals_are_durable_at_ack(neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    """Use real load/commit awaits through the four consumer completion handlers."""
    monkeypatch.setattr(graphinator, "graph", neo4j_driver)
    monkeypatch.setattr(graphinator, "batch_processor", None)
    monkeypatch.setattr(graphinator.latch, "load", _LOAD_EXTRACTION_SIGNALS)
    monkeypatch.setattr(graphinator.latch, "persist", _PERSIST_EXTRACTION_SIGNALS)
    acknowledged: set[str] = set()
    ack_lock = asyncio.Lock()
    messages = []
    for data_type in graphinator.DATA_TYPES:
        message = AsyncMock()

        async def ack(data_type: str = data_type) -> None:
            async with ack_lock:
                acknowledged.add(data_type)
                stored = await _LOAD_EXTRACTION_SIGNALS("concurrent-first")
                assert stored.issuperset(acknowledged)

        message.ack.side_effect = ack
        messages.append((data_type, message))

    with patch.object(graphinator, "start_post_import_maintenance") as start:
        await asyncio.gather(
            *(
                graphinator.check_file_completion({"type": "extraction_complete", "version": "concurrent-first"}, data_type, message)
                for data_type, message in messages
            )
        )
    assert await _LOAD_EXTRACTION_SIGNALS("concurrent-first") == set(graphinator.DATA_TYPES)
    assert all(message.ack.await_count == 1 and message.nack.await_count == 0 for _, message in messages)
    start.assert_called_once()


@pytest.mark.asyncio
async def test_overlapping_latch_writes_union_existing_signals(neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    """Bypass the process lock: overlapping stale snapshots must remain monotonic in Neo4j."""
    monkeypatch.setattr(graphinator, "graph", neo4j_driver)
    await _PERSIST_EXTRACTION_SIGNALS("overlapping-writes", {"already-committed"})
    # Each write intentionally knows only its own type, never the committed seed
    # or other writers' signals. Repetition also checks duplicate idempotency.
    await asyncio.gather(*(_PERSIST_EXTRACTION_SIGNALS("overlapping-writes", {data_type}) for _ in range(8) for data_type in graphinator.DATA_TYPES))
    stored = await one(
        neo4j_driver,
        "MATCH (m:ExtractionCompletion {version: $version}) RETURN count(m) AS nodes, head(collect(m.signals)) AS signals",
        version="overlapping-writes",
    )
    expected = {"already-committed", *graphinator.DATA_TYPES}
    assert stored["nodes"] == 1
    assert set(stored["signals"]) == expected
    assert len(stored["signals"]) == len(expected)


@pytest.mark.asyncio
async def test_historical_duplicate_version_nodes_restore_every_committed_signal(neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    """Recover old first-MERGE races without DDL, deletion, or cross-version leakage."""
    monkeypatch.setattr(graphinator, "graph", neo4j_driver)
    monkeypatch.setattr(graphinator, "batch_processor", None)
    monkeypatch.setattr(graphinator.latch, "load", _LOAD_EXTRACTION_SIGNALS)
    monkeypatch.setattr(graphinator.latch, "persist", _PERSIST_EXTRACTION_SIGNALS)
    await one(
        neo4j_driver,
        """
        CREATE (:ExtractionCompletion {version: 'historical', signals: ['artists', 'labels']}),
               (:ExtractionCompletion {version: 'historical', signals: ['masters']}),
               (:ExtractionCompletion {version: 'other-version', signals: ['releases']})
        RETURN 1 AS seeded
        """,
    )
    assert await _LOAD_EXTRACTION_SIGNALS("historical") == {"artists", "labels", "masters"}
    assert await _LOAD_EXTRACTION_SIGNALS("other-version") == {"releases"}
    assert await _LOAD_EXTRACTION_SIGNALS("missing-version") == set()
    message = AsyncMock()

    async def ack() -> None:
        assert await _LOAD_EXTRACTION_SIGNALS("historical") == set(graphinator.DATA_TYPES)

    message.ack.side_effect = ack
    with patch.object(graphinator, "start_post_import_maintenance") as start:
        await graphinator.check_file_completion({"type": "extraction_complete", "version": "historical"}, "releases", message)
    message.ack.assert_awaited_once()
    message.nack.assert_not_awaited()
    start.assert_called_once()
    stored = await one(
        neo4j_driver,
        "MATCH (m:ExtractionCompletion {version: 'historical'}) RETURN collect(m.signals) AS rows",
    )
    assert len(stored["rows"]) == 2
    assert all(set(row) == set(graphinator.DATA_TYPES) for row in stored["rows"])
    assert await _LOAD_EXTRACTION_SIGNALS("other-version") == {"releases"}


@pytest.mark.asyncio
async def test_artist_batch_writes_nodes_and_membership_edges(neo4j_driver: AsyncDriver) -> None:
    processor = Neo4jBatchProcessor(neo4j_driver)
    message = pending(
        "artists",
        {
            "id": "artist-main",
            "name": "Main Artist",
            "sha256": "artist-hash",
            "members": [{"id": "artist-member"}],
            "groups": [{"id": "artist-group"}],
            "aliases": [{"id": "artist-alias"}],
        },
    )
    await enqueue(processor, message)
    assert await processor.flush_queue("artists") is True
    message.ack_callback.assert_awaited_once()
    message.nack_callback.assert_not_awaited()
    assert await one(
        neo4j_driver,
        """
        MATCH (artist:Artist {id: $id})
        OPTIONAL MATCH (:Artist {id: 'artist-member'})-[member:MEMBER_OF]->(artist)
        OPTIONAL MATCH (artist)-[group:MEMBER_OF]->(:Artist {id: 'artist-group'})
        OPTIONAL MATCH (:Artist {id: 'artist-alias'})-[alias:ALIAS_OF]->(artist)
        RETURN artist.name AS name, count(DISTINCT member) AS members,
               count(DISTINCT group) AS groups, count(DISTINCT alias) AS aliases
        """,
        id="artist-main",
    ) == {"name": "Main Artist", "members": 1, "groups": 1, "aliases": 1}


@pytest.mark.asyncio
async def test_release_batch_writes_representative_catalog_edges(neo4j_driver: AsyncDriver) -> None:
    processor = Neo4jBatchProcessor(neo4j_driver)
    message = pending(
        "releases",
        {
            "id": "release-one",
            "title": "Release One",
            "year": 2001,
            "sha256": "release-hash",
            "artists": [{"id": "artist-one"}],
            "labels": [{"id": "label-one"}],
            "master_id": "master-one",
            "genres": ["Electronic"],
            "styles": ["House"],
            "formats": [],
        },
    )
    await enqueue(processor, message)
    assert await processor.flush_queue("releases") is True
    message.ack_callback.assert_awaited_once()
    assert await one(
        neo4j_driver,
        """
        MATCH (release:Release {id: $id})
        OPTIONAL MATCH (release)-[by:BY]->(:Artist {id: 'artist-one'})
        OPTIONAL MATCH (release)-[on:ON]->(:Label {id: 'label-one'})
        OPTIONAL MATCH (release)-[derived:DERIVED_FROM]->(:Master {id: 'master-one'})
        OPTIONAL MATCH (release)-[genre:IS]->(:Genre {name: 'Electronic'})
        OPTIONAL MATCH (release)-[style:IS]->(:Style {name: 'House'})
        RETURN release.title AS title, count(DISTINCT by) AS artists,
               count(DISTINCT on) AS labels, count(DISTINCT derived) AS masters,
               count(DISTINCT genre) AS genres, count(DISTINCT style) AS styles
        """,
        id="release-one",
    ) == {"title": "Release One", "artists": 1, "labels": 1, "masters": 1, "genres": 1, "styles": 1}


def prune_release(version: str, artists: list[str], labels: list[str], master: str, genres: list[str], styles: list[str]) -> PendingMessage:
    return pending(
        "releases",
        {
            "id": "P1",
            "title": "P1",
            "sha256": version,
            "artists": [{"id": a} for a in artists],
            "labels": [{"id": x} for x in labels],
            "master_id": master,
            "genres": genres,
            "styles": styles,
            "formats": [],
        },
    )


@pytest.mark.asyncio
async def test_one_prune_statement_removes_exactly_the_edges_a_reimport_drops(neo4j_driver: AsyncDriver) -> None:
    """BY, ON, DERIVED_FROM and IS (Genre and Style apart) are pruned together, each by its own keep-list."""
    processor = Neo4jBatchProcessor(neo4j_driver)
    await import_releases(
        processor,
        pending("releases", {"id": "BYSTANDER", "title": "B", "sha256": "b", "artists": [{"id": "A2"}], "genres": ["Rock"], "formats": []}),
        prune_release("v1", ["A1", "A2"], ["L1", "L2"], "M1", ["Rock", "Jazz"], ["Punk", "Bebop"]),
    )
    await import_releases(processor, prune_release("v2", ["A1"], ["L2"], "M2", ["Jazz"], ["Bebop"]))

    edges = await one(
        neo4j_driver,
        """
        MATCH (:Release {id: 'P1'})-[e:BY|ON|DERIVED_FROM|IS]->(t)
        RETURN collect(type(e) + ':' + coalesce(t.id, t.name)) AS edges
        """,
    )
    assert sorted(edges["edges"]) == ["BY:A1", "DERIVED_FROM:M2", "IS:Bebop", "IS:Jazz", "ON:L2"]
    # A release outside the batch is untouched, and the shared nodes survive the pruned edges.
    bystander = await one(neo4j_driver, "MATCH (:Release {id: 'BYSTANDER'})-[e:BY|IS]->() RETURN count(e) AS edges")
    assert bystander == {"edges": 2}
    assert (await one(neo4j_driver, "MATCH (n) WHERE n:Artist OR n:Label OR n:Genre OR n:Style RETURN count(n) AS nodes"))["nodes"] == 2 + 2 + 2 + 2

    # Dropping everything leaves no edge of those types.
    await import_releases(processor, prune_release("v3", [], [], "0", [], []))
    assert await one(neo4j_driver, "MATCH (:Release {id: 'P1'})-[e:BY|ON|DERIVED_FROM|IS]->() RETURN count(e) AS edges") == {"edges": 0}


@pytest.mark.asyncio
async def test_repeated_genres_and_styles_in_one_batch_project_one_node_and_edge_each(neo4j_driver: AsyncDriver) -> None:
    """Genre/Style/PART_OF are merged once per distinct value, with every release edge kept."""
    messages = [
        pending(
            "releases",
            {
                "id": f"dup-{n}",
                "title": f"Dup {n}",
                "sha256": f"dup-{n}",
                "genres": genres,
                "styles": styles,
                "formats": [],
            },
        )
        for n, (genres, styles) in enumerate(
            [(["Rock"], ["Punk", "Garage"]), (["Rock"], ["Punk"]), (["Rock", "Pop"], ["Punk"]), (["Jazz"], [])],
        )
    ]
    processor = Neo4jBatchProcessor(neo4j_driver)
    await import_releases(processor, *messages)
    # A second import of the same data must leave the graph unchanged.
    await import_releases(processor, *[pending("releases", {**m.data, "sha256": m.data["sha256"] + "-v2"}) for m in messages])

    shape = await one(
        neo4j_driver,
        """
        MATCH (g:Genre) WITH count(g) AS genres
        MATCH (s:Style) WITH genres, count(s) AS styles
        MATCH (:Release)-[i:IS]->() WITH genres, styles, count(i) AS is_edges
        MATCH (:Style)-[p:PART_OF]->(:Genre) RETURN genres, styles, is_edges, count(p) AS part_of
        """,
    )
    assert shape == {"genres": 3, "styles": 2, "is_edges": 9, "part_of": 2}


@pytest.mark.asyncio
async def test_multi_genre_release_does_not_create_cartesian_part_of_edges(neo4j_driver: AsyncDriver) -> None:
    """Genre/style co-occurrence on a multi-genre release must not be persisted as taxonomy."""
    processor = Neo4jBatchProcessor(neo4j_driver)
    messages = [
        pending(
            "releases",
            {
                "id": "release-multi-genre",
                "title": "Ambiguous Taxonomy",
                "sha256": "multi-hash",
                "genres": ["Electronic", "Rock"],
                "styles": ["House"],
                "formats": [],
            },
        ),
        pending(
            "releases",
            {
                "id": "release-single-genre",
                "title": "Unambiguous Taxonomy",
                "sha256": "single-hash",
                "genres": ["Electronic"],
                "styles": ["Techno"],
                "formats": [],
            },
        ),
    ]
    for message in messages:
        await enqueue(processor, message)
    assert await processor.flush_queue("releases") is True
    assert all(message.ack_callback.await_count == 1 for message in messages)
    assert await one(
        neo4j_driver,
        """
        MATCH (style:Style)-[:PART_OF]->(genre:Genre)
        RETURN collect(DISTINCT [style.name, genre.name]) AS pairs
        """,
    ) == {"pairs": [["Techno", "Electronic"]]}


def companies(*items: tuple[str, int | None, str, str]) -> dict[str, Any]:
    """Build a canonical companies block from (name, discogs id, role, category) tuples."""
    return {
        "companies_version": "1",
        "items": [
            {
                "name": name,
                "discogs_id": discogs_id,
                "role": role,
                "role_category": category,
                "catno": None,
                "source": {"provider": "discogs", "entity_type": None},
            }
            for name, discogs_id, role, category in items
        ],
        "role_categories": sorted({category for *_, category in items}),
        "unmapped": {"roles": []},
    }


@pytest.mark.asyncio
async def test_company_credits_survive_correction_by_company_and_role_pair(neo4j_driver: AsyncDriver) -> None:
    """The prune's `[co.id, e.role] IN record.keep` is list-pair Cypher a mock cannot check.

    The corrected record keeps Damont as its distributor and drops it as its plant, so the
    prune has to delete exactly one of the two edges to that one node. It also drops the
    cutting room entirely, and it names a plant Discogs gives no id — the derived
    `name:`-keyed node the uniqueness constraint has to accept.
    """
    processor = Neo4jBatchProcessor(neo4j_driver)
    original = pending(
        "releases",
        {
            "id": "release-credits",
            "title": "Pressed Somewhere",
            "sha256": "credits-hash-1",
            "country": "UK",
            "formats": [],
            "companies": companies(
                ("Damont", 12345, "Pressed By", "pressing"),
                ("Damont", 12345, "Distributed By", "distribution"),
                ("Utopia Studios", 266218, "Lacquer Cut At", "lacquer"),
            ),
        },
    )
    await enqueue(processor, original)
    assert await processor.flush_queue("releases") is True

    # `collect` has no order guarantee, so every credit assertion below sorts its rows.
    written = await one(
        neo4j_driver,
        """
        MATCH (:Release {id: $id})-[e:CREDITED_TO]->(co:Company)
        RETURN collect([co.id, co.name, e.role, e.role_category, e.source]) AS credits
        """,
        id="release-credits",
    )
    assert sorted(written["credits"]) == [
        ["12345", "Damont", "Distributed By", "distribution", "discogs"],
        ["12345", "Damont", "Pressed By", "pressing", "discogs"],
        ["266218", "Utopia Studios", "Lacquer Cut At", "lacquer", "discogs"],
    ]

    corrected = pending(
        "releases",
        {
            "id": "release-credits",
            "title": "Pressed Somewhere",
            "sha256": "credits-hash-2",
            "country": "US",
            "formats": [],
            "companies": companies(
                ("Damont", 12345, "Distributed By", "distribution"),
                ("Sound Performance", None, "Pressed By", "pressing"),
            ),
        },
    )
    await enqueue(processor, corrected)
    assert await processor.flush_queue("releases") is True

    surviving = await one(
        neo4j_driver,
        """
        MATCH (release:Release {id: $id})
        OPTIONAL MATCH (release)-[e:CREDITED_TO]->(co:Company)
        RETURN release.country AS country, collect([co.id, e.role]) AS credits
        """,
        id="release-credits",
    )
    assert surviving["country"] == "US"
    assert sorted(surviving["credits"]) == [["12345", "Distributed By"], ["name:sound performance", "Pressed By"]]


@pytest.mark.asyncio
async def test_a_release_with_no_companies_block_keeps_the_credits_already_written(neo4j_driver: AsyncDriver) -> None:
    """A pre-cutover record is silent about credits, so neither statement runs for it."""
    processor = Neo4jBatchProcessor(neo4j_driver)
    await enqueue(
        processor,
        pending(
            "releases",
            {
                "id": "release-silent",
                "title": "Already Credited",
                "sha256": "silent-hash-1",
                "country": "UK",
                "formats": [],
                "companies": companies(("Damont", 12345, "Pressed By", "pressing")),
            },
        ),
    )
    assert await processor.flush_queue("releases") is True

    await enqueue(
        processor,
        pending(
            "releases",
            {
                "id": "release-silent",
                "title": "Already Credited",
                "sha256": "silent-hash-2",
                "formats": [],
                "companies": [{"id": 12345, "name": "Damont", "entity_type_name": "Pressed By"}],
            },
        ),
    )
    assert await processor.flush_queue("releases") is True

    kept = await one(
        neo4j_driver,
        """
        MATCH (release:Release {id: $id})
        OPTIONAL MATCH (release)-[e:CREDITED_TO]->(co:Company)
        RETURN release.country AS country, collect([co.id, e.role]) AS credits
        """,
        id="release-silent",
    )
    assert kept == {"country": None, "credits": [["12345", "Pressed By"]]}


@pytest.mark.asyncio
async def test_real_engine_retries_transient_then_writes_once(neo4j_driver: AsyncDriver) -> None:
    processor = Neo4jBatchProcessor(
        neo4j_driver,
        BatchConfig(batch_size=1, backoff_initial=0.001),
    )
    project = processor._process_artists_batch
    attempts = 0

    async def transient_once(messages: list[PendingMessage]) -> set[int]:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise ServiceUnavailable("temporary outage")
        return await project(messages)

    processor._process_artists_batch = transient_once  # type: ignore[method-assign]
    message = pending("artists", {"id": "retry-artist", "name": "Retry Artist", "sha256": "retry-hash"})
    await enqueue(processor, message)

    assert await processor.flush_queue("artists") is True
    message.ack_callback.assert_awaited_once()
    message.nack_callback.assert_not_awaited()
    assert (await one(neo4j_driver, "MATCH (a:Artist {id: $id}) RETURN a.name AS name", id="retry-artist"))["name"] == "Retry Artist"


@pytest.mark.asyncio
async def test_real_engine_isolates_poison_and_writes_healthy_tail(neo4j_driver: AsyncDriver) -> None:
    processor = Neo4jBatchProcessor(
        neo4j_driver,
        BatchConfig(batch_size=2, max_flush_retries=3, max_poison_retries=2),
    )
    project = processor._process_artists_batch

    async def reject_named_poison(messages: list[PendingMessage]) -> set[int]:
        if messages[0].data["id"] == "poison-artist":
            raise ValueError("deterministic poison")
        return await project(messages)

    processor._process_artists_batch = reject_named_poison  # type: ignore[method-assign]
    poison = pending("artists", {"id": "poison-artist", "name": "Poison", "sha256": "poison-hash"})
    healthy = pending("artists", {"id": "healthy-artist", "name": "Healthy", "sha256": "healthy-hash"})
    await enqueue(processor, poison)
    await enqueue(processor, healthy)

    assert await processor.flush_queue("artists") is True
    poison.nack_callback.assert_awaited_once()
    poison.ack_callback.assert_not_awaited()
    healthy.ack_callback.assert_awaited_once()
    assert (await one(neo4j_driver, "MATCH (a:Artist {id: $id}) RETURN a.name AS name", id="healthy-artist"))["name"] == "Healthy"


@pytest.mark.asyncio
async def test_real_engine_dead_letters_only_the_poison_record_at_default_settings(neo4j_driver: AsyncDriver) -> None:
    # The judge's E2: one record Neo4j refuses among 100, at the settings the service ships with. A map is not a
    # property value, so this record rolls back every transaction it is part of, the way a real bad record does.
    processor = Neo4jBatchProcessor(neo4j_driver, BatchConfig())
    messages = [
        pending("artists", {"id": f"e2-{index}", "name": {"not": "a property"} if index == 54 else f"Artist {index}", "sha256": f"e2-{index}"})
        for index in range(1, 101)
    ]
    for message in messages:
        await enqueue(processor, message)

    for _ in range(10):
        if await processor.flush_all():
            break

    poison = messages[53]
    healthy = messages[:53] + messages[54:]
    poison.nack_callback.assert_awaited_once()
    poison.ack_callback.assert_not_awaited()
    assert [message.data["id"] for message in healthy if message.nack_callback.await_count] == []
    assert all(message.ack_callback.await_count == 1 for message in healthy)
    written = await one(neo4j_driver, "MATCH (a:Artist) WHERE a.id STARTS WITH 'e2-' RETURN count(a) AS n, collect(a.id) AS ids")
    assert written["n"] == 99
    assert "e2-54" not in written["ids"]


@pytest.mark.asyncio
async def test_shutdown_drains_real_engine_and_settles_each_member_once(neo4j_driver: AsyncDriver) -> None:
    processor = Neo4jBatchProcessor(neo4j_driver, BatchConfig(batch_size=10))
    messages = [pending("artists", {"id": f"shutdown-{index}", "name": f"Artist {index}", "sha256": f"hash-{index}"}) for index in range(2)]
    for message in messages:
        await enqueue(processor, message)

    processor.shutdown()
    assert await processor.flush_all() is True
    assert all(message.ack_callback.await_count == 1 for message in messages)
    assert all(message.nack_callback.await_count == 0 for message in messages)
    assert (await one(neo4j_driver, "MATCH (a:Artist) WHERE a.id STARTS WITH 'shutdown-' RETURN count(a) AS count"))["count"] == 2


def credited_release(release_id: str, sha256: str, *credits: tuple[str, str]) -> PendingMessage:
    """Build one release message carrying (name, role) extraartists credits."""
    return pending(
        "releases",
        {
            "id": release_id,
            "title": release_id,
            "sha256": sha256,
            "formats": [],
            "extraartists": [{"name": name, "role": role} for name, role in credits],
        },
    )


async def import_releases(processor: Neo4jBatchProcessor, *messages: PendingMessage) -> None:
    for message in messages:
        await enqueue(processor, message)
    assert await processor.flush_queue("releases") is True


async def recount_credits(driver: AsyncDriver, batch_size: int | None = None) -> None:
    """Run the post-import maintenance step against the disposable engine."""
    with (
        patch.object(graphinator, "graph", driver),
        patch.object(graphinator, "MAINTENANCE_SETTLE_SECONDS", 0.0),
        patch.object(graphinator, "PERSON_CREDIT_COUNT_BATCH_SIZE", batch_size or graphinator.PERSON_CREDIT_COUNT_BATCH_SIZE),
    ):
        assert await graphinator.compute_person_credit_counts() is True


async def credit_counts(driver: AsyncDriver, name: str) -> dict[str, Any]:
    """Every credit-count property of one person, by property name."""
    person = await one(driver, "MATCH (p:Person {name: $name}) RETURN properties(p) AS props", name=name)
    return {prop: person["props"].get(prop) for prop in CREDIT_COUNT_PROPERTIES}


def expected(total: int, **categories: int) -> dict[str, int]:
    """The full property map: every category not named reads 0."""
    return {"credit_count": total, **{f"credit_count_{category}": categories.get(category, 0) for category in ALL_CATEGORIES}}


@pytest.mark.asyncio
async def test_person_credit_counts_are_distinct_releases_per_category(neo4j_driver: AsyncDriver) -> None:
    """Multi-category people, and releases credited under several roles of one category.

    Flood produces and mixes R1 (two categories, one release), produces and executive-
    produces R2 (two edges, one category, one release), and plays bass on R3. Run with a
    batch of one person per inner transaction, so the IN TRANSACTIONS batching itself is
    exercised by the real engine.
    """
    await import_releases(
        Neo4jBatchProcessor(neo4j_driver),
        credited_release("R1", "r1-a", ("Flood", "Producer"), ("Flood", "Mixed By"), ("Bob Ludwig", "Mastered By")),
        credited_release("R2", "r2-a", ("Flood", "Producer"), ("Flood", "Executive Producer")),
        credited_release("R3", "r3-a", ("Flood", "Bass"), ("Bob Ludwig", "Mastered By"), ("Bob Ludwig", "Lacquer Cut By")),
    )

    await recount_credits(neo4j_driver, batch_size=1)

    assert await credit_counts(neo4j_driver, "Flood") == expected(3, production=2, engineering=1, session=1)
    assert await credit_counts(neo4j_driver, "Bob Ludwig") == expected(2, mastering=2)


@pytest.mark.asyncio
async def test_person_credit_counts_reflect_removed_credits(neo4j_driver: AsyncDriver) -> None:
    """A re-imported release prunes the credits Discogs dropped, and the recount reads 0
    for a category — and for a person — that no longer has any."""
    processor = Neo4jBatchProcessor(neo4j_driver)
    await import_releases(
        processor,
        credited_release("R1", "r1-a", ("Flood", "Producer"), ("Flood", "Mixed By"), ("Alan Moulder", "Mixed By")),
        credited_release("R2", "r2-a", ("Flood", "Producer")),
    )
    await recount_credits(neo4j_driver)
    assert await credit_counts(neo4j_driver, "Flood") == expected(2, production=2, engineering=1)
    assert await credit_counts(neo4j_driver, "Alan Moulder") == expected(1, engineering=1)

    # The corrected R1 drops Flood's mixing credit and Alan Moulder entirely; the
    # corrected R2 drops every credit.
    await import_releases(
        processor,
        credited_release("R1", "r1-b", ("Flood", "Producer")),
        credited_release("R2", "r2-b"),
    )
    await recount_credits(neo4j_driver)

    assert await credit_counts(neo4j_driver, "Flood") == expected(1, production=1)
    assert await credit_counts(neo4j_driver, "Alan Moulder") == expected(0)
    edges = await one(neo4j_driver, "MATCH (p:Person)-[c:CREDITED_ON]->(r:Release) RETURN collect([p.name, c.role, r.id]) AS edges")
    assert edges == {"edges": [["Flood", "Producer", "R1"]]}


@pytest.mark.asyncio
async def test_single_record_path_prunes_removed_credits(neo4j_driver: AsyncDriver) -> None:
    async def project(record: dict[str, Any]) -> None:
        async with neo4j_driver.session(database="neo4j") as session:
            await session.execute_write(process_release, record)

    await project(
        {"id": "S1", "title": "S1", "sha256": "s1-a", "extraartists": [{"name": "Flood", "role": "Producer"}, {"name": "Flood", "role": "Mixed By"}]}
    )
    await project({"id": "S1", "title": "S1", "sha256": "s1-b", "extraartists": [{"name": "Flood", "role": "Producer"}]})
    await recount_credits(neo4j_driver)

    assert await credit_counts(neo4j_driver, "Flood") == expected(1, production=1)


_REAL_MAINTENANCE_HELPERS = {
    name: getattr(graphinator, name)
    for name in (
        "_is_extraction_maintained",
        "_latest_extraction_version",
        "_stamp_maintenance_success",
        "_record_maintenance_failure",
    )
}


async def run_page(driver: AsyncDriver, cypher: str) -> int:
    """Run one whole-graph page of a sweep statement; return the properties it set."""
    async with driver.session(database="neo4j") as session:
        result = await session.run(cypher, cursor="", size=1000)
        summary = await result.consume()
        return summary.counters.properties_set


@pytest.mark.asyncio
async def test_sweeps_write_only_properties_that_changed(neo4j_driver: AsyncDriver) -> None:
    """Person and Label pages compare before writing: a rerun sets nothing, a change sets only itself."""
    await import_releases(
        Neo4jBatchProcessor(neo4j_driver),
        credited_release("R1", "r1-a", ("Flood", "Producer"), ("Flood", "Mixed By")),
        credited_release("R2", "r2-a", ("Flood", "Bass")),
    )
    async with neo4j_driver.session(database="neo4j") as session:
        await session.run(
            "CREATE (l:Label {id: 'L1'}), (a:Artist {id: 'A1'}), (g:Genre {name: 'Rock'}) "
            "WITH l, a, g MATCH (r:Release {id: 'R1'}) CREATE (r)-[:ON]->(l), (r)-[:BY]->(a), (r)-[:IS]->(g)"
        )
    person_page = build_credit_count_page_cypher()
    label_page = graphinator.build_label_stats_page_cypher()

    # First pass writes every property: 8 on the one person, 4 on the one label (its three counts
    # and total_releases = 0: the label has no dated release, so no first_year and the like).
    assert await run_page(neo4j_driver, person_page) == len(CREDIT_COUNT_PROPERTIES)
    assert await run_page(neo4j_driver, label_page) == 4
    flood = await credit_counts(neo4j_driver, "Flood")
    assert flood == expected(2, production=1, engineering=1, session=1)

    # Unchanged data: nothing is written, and the values are identical.
    assert await run_page(neo4j_driver, person_page) == 0
    assert await run_page(neo4j_driver, label_page) == 0
    assert await credit_counts(neo4j_driver, "Flood") == flood

    # One stale value (and one lost category read as stale) is rewritten, alone.
    async with neo4j_driver.session(database="neo4j") as session:
        await session.run("MATCH (p:Person {name: 'Flood'}) SET p.credit_count_session = 9")
        await session.run("MATCH (l:Label {id: 'L1'}) SET l.release_count = 9")
    assert await run_page(neo4j_driver, person_page) == 1
    assert await run_page(neo4j_driver, label_page) == 1
    assert await credit_counts(neo4j_driver, "Flood") == flood
    assert (await one(neo4j_driver, "MATCH (l:Label {id: 'L1'}) RETURN l.release_count AS rc"))["rc"] == 1


@pytest.mark.asyncio
async def test_an_over_limit_person_name_cannot_lose_the_release(neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    """With the real unique index on Person.name, a name past its 8,164-byte key limit is bounded, not fatal."""
    # Person.name's uniqueness constraint comes from the pinned schema (tests/integration/conftest.py).
    fits = "a" * 8000  # the largest name left as received
    ascii_long = "b" * 9000
    wide_long = "€" * 4000  # 12,000 bytes in 4,000 characters

    def release(sha: str) -> PendingMessage:
        return credited_release("LONG1", sha, (fits, "Producer"), (ascii_long, "Mixed By"), (wide_long, "Bass"), ("Flood", "Producer"))

    # Control: with the guard off the real index refuses the batch and the release is nacked.
    with monkeypatch.context() as unguarded:
        unguarded.setattr("graphinator.person_credits.PERSON_NAME_MAX_BYTES", 10**9)
        control = release("control")
        config = BatchConfig(batch_size=1, max_flush_retries=1, max_poison_retries=1, backoff_initial=0.01, backoff_max=0.01)
        unguarded_processor = Neo4jBatchProcessor(neo4j_driver, config)
        await enqueue(unguarded_processor, control)
        await unguarded_processor.flush_queue("releases")
        control.nack_callback.assert_awaited()
        control.ack_callback.assert_not_awaited()
    assert (await one(neo4j_driver, "MATCH (r:Release {id: 'LONG1'}) RETURN count(r) AS n"))["n"] == 0

    processor = Neo4jBatchProcessor(neo4j_driver)
    await import_releases(processor, release("v1"))
    # Re-importing the same data is idempotent: one Person per distinct name.
    await import_releases(processor, release("v2"))

    people = await one(
        neo4j_driver,
        """
        MATCH (p:Person)-[c:CREDITED_ON]->(:Release {id: 'LONG1'})
        RETURN count(DISTINCT p) AS people, count(c) AS credits, max(size(p.name)) AS longest
        """,
    )
    assert people["people"] == 4
    assert people["credits"] == 4
    assert people["longest"] <= 8000
    assert (await one(neo4j_driver, "MATCH (p:Person {name: $name}) RETURN count(p) AS n", name=fits))["n"] == 1


@pytest.mark.asyncio
async def test_maintained_at_stamp_on_real_neo4j(neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    """Stamp, failure record, idempotence and per-version independence in real Cypher."""
    monkeypatch.setattr(graphinator, "graph", neo4j_driver)
    for name, fn in _REAL_MAINTENANCE_HELPERS.items():
        monkeypatch.setattr(graphinator, name, fn)
    monkeypatch.setattr(graphinator.latch, "load", _LOAD_EXTRACTION_SIGNALS)
    monkeypatch.setattr(graphinator.latch, "persist", _PERSIST_EXTRACTION_SIGNALS)
    signals = set(graphinator.DATA_TYPES)
    await _PERSIST_EXTRACTION_SIGNALS("dump-1", signals)
    await asyncio.sleep(0.01)
    await _PERSIST_EXTRACTION_SIGNALS("dump-2", signals)

    # Newest complete, unstamped version is the restart-resume candidate.
    assert await graphinator._latest_extraction_version() == "dump-2"
    assert await graphinator._is_extraction_maintained("dump-2") is False

    # A failed pass records an error and no stamp; dump-1 is untouched.
    await graphinator._record_maintenance_failure("dump-2", "boom")
    row = await one(neo4j_driver, "MATCH (m:ExtractionCompletion {version: 'dump-2'}) RETURN m.maintained_at AS at, m.maintenance_error AS err")
    assert row == {"at": None, "err": "boom"}
    assert await graphinator._is_extraction_maintained("dump-1") is False

    # Success stamps, clears the error, and is idempotent (first stamp wins).
    await graphinator._stamp_maintenance_success("dump-2")
    first = await one(
        neo4j_driver,
        "MATCH (m:ExtractionCompletion {version: 'dump-2'}) RETURN toString(m.maintained_at) AS at, m.maintenance_error AS err, m.signals AS signals",
    )
    assert first["at"] is not None and first["err"] is None and set(first["signals"]) == signals
    await asyncio.sleep(0.01)
    await graphinator._stamp_maintenance_success("dump-2")
    second = await one(neo4j_driver, "MATCH (m:ExtractionCompletion {version: 'dump-2'}) RETURN toString(m.maintained_at) AS at")
    assert second["at"] == first["at"]
    assert await graphinator._is_extraction_maintained("dump-2") is True

    # A later failure never unstamps; the other dump stays independent.
    await graphinator._record_maintenance_failure("dump-2", "late")
    assert await graphinator._is_extraction_maintained("dump-2") is True
    assert await graphinator._is_extraction_maintained("dump-1") is False
    stamped = await one(neo4j_driver, "MATCH (m:ExtractionCompletion) WHERE m.maintained_at IS NOT NULL RETURN count(m) AS n")
    assert stamped["n"] == 1

    # Stamping a version with no node fails loudly instead of pretending.
    with pytest.raises(RuntimeError):
        await graphinator._stamp_maintenance_success("never-seen")


@pytest.mark.asyncio
async def test_paged_person_recount_resumes_from_its_committed_cursor(neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    """Real Cypher: pages of one person, a crash after two pages, a resume that finishes."""
    await import_releases(
        Neo4jBatchProcessor(neo4j_driver),
        credited_release("R1", "r1-a", ("Alpha", "Producer"), ("Bravo", "Mixed By"), ("Charlie", "Bass"), ("Delta", "Mastered By")),
    )
    monkeypatch.setattr(graphinator, "graph", neo4j_driver)
    monkeypatch.setattr(graphinator, "MAINTENANCE_SETTLE_SECONDS", 0.0)
    monkeypatch.setattr(graphinator, "PERSON_CREDIT_COUNT_BATCH_SIZE", 1)
    token = graphinator._maintenance_run_key.set("integration-run")
    try:
        real_run = graphinator.maintenance_paging.run_statement
        pages = {"n": 0}

        async def crash_on_third_page(graph: Any, cypher: str, **params: Any) -> Any:
            if "MATCH (p:Person)" in cypher:
                pages["n"] += 1
                if pages["n"] == 3:
                    raise RuntimeError("connection lost")
            return await real_run(graph, cypher, **params)

        monkeypatch.setattr(graphinator.maintenance_paging, "run_statement", crash_on_third_page)
        assert await graphinator.compute_person_credit_counts() is False
        checkpoint = await one(
            neo4j_driver, "MATCH (c:MaintenanceCheckpoint {step: 'person_credit_counts'}) RETURN c.cursor AS cursor, c.done AS done"
        )
        assert checkpoint == {"cursor": "Bravo", "done": False}
        first_start = await one(
            neo4j_driver,
            "MATCH (c:MaintenanceCheckpoint {step: 'person_credit_counts'}) RETURN c.started_at AS started_at, c.started_at <= c.updated_at AS ordered",
        )
        assert first_start["started_at"] is not None and first_start["ordered"] is True
        assert (await credit_counts(neo4j_driver, "Charlie"))["credit_count"] is None, "not yet reached"

        monkeypatch.setattr(graphinator.maintenance_paging, "run_statement", real_run)
        assert await graphinator.compute_person_credit_counts() is True
    finally:
        graphinator._maintenance_run_key.reset(token)

    for name, extra in (("Alpha", {"production": 1}), ("Bravo", {"engineering": 1}), ("Charlie", {"session": 1}), ("Delta", {"mastering": 1})):
        assert await credit_counts(neo4j_driver, name) == expected(1, **extra)
    done = await one(
        neo4j_driver,
        "MATCH (c:MaintenanceCheckpoint {step: 'person_credit_counts'}) RETURN c.done AS done, c.started_at AS started_at",
    )
    # started_at is a datetime like updated_at, and the resume kept the first start.
    assert done == {"done": True, "started_at": first_start["started_at"]}


@pytest.mark.asyncio
async def test_genre_style_label_stats_are_computed_by_paged_statements(neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    """Real Cypher for the Genre/Style per-metric statements and the Label page."""
    async with neo4j_driver.session(database="neo4j") as session:
        await session.run(
            """
            CREATE (rock:Genre {name: 'Rock'}), (jazz:Genre {name: 'Jazz'}), (punk:Style {name: 'Punk'}),
                   (l1:Label {id: 'L1'}), (l2:Label {id: 'L2'}), (l3:Label {id: 'L3'}),
                   (a1:Artist {id: 'A1'}), (a2:Artist {id: 'A2'}),
                   (r1:Release {id: 'R1', year: 1977}), (r2:Release {id: 'R2', year: 1980}), (r3:Release {id: 'R3', year: 0}),
                   (r1)-[:IS]->(rock), (r1)-[:IS]->(punk), (r1)-[:BY]->(a1), (r1)-[:ON]->(l1),
                   (r2)-[:IS]->(rock), (r2)-[:BY]->(a2), (r2)-[:ON]->(l1), (r2)-[:ON]->(l2),
                   (r3)-[:IS]->(rock), (r3)-[:IS]->(jazz), (r3)-[:BY]->(a1), (r3)-[:ON]->(l2)
            """
        )
    monkeypatch.setattr(graphinator, "graph", neo4j_driver)
    monkeypatch.setattr(graphinator, "MAINTENANCE_SETTLE_SECONDS", 0.0)
    monkeypatch.setattr(graphinator, "LABEL_STATS_PAGE_SIZE", 2)
    token = graphinator._maintenance_run_key.set("integration-run")
    try:
        assert await graphinator.compute_genre_style_stats() is True
        # A second pass of the same run recomputes nothing and still succeeds.
        assert await graphinator.compute_genre_style_stats() is True
    finally:
        graphinator._maintenance_run_key.reset(token)

    rock = await one(
        neo4j_driver,
        """MATCH (g:Genre {name: 'Rock'}) RETURN g.release_count AS rc, g.artist_count AS ac, g.label_count AS lc, g.style_count AS sc,
            g.first_year AS fy, g.release_years AS ys, g.release_year_counts AS cs""",
    )
    assert rock == {"rc": 3, "ac": 2, "lc": 2, "sc": 1, "fy": 1977, "ys": [1977, 1980], "cs": [1, 1]}
    punk = await one(
        neo4j_driver,
        "MATCH (s:Style {name: 'Punk'}) RETURN s.release_count AS rc, s.genre_count AS gc, s.first_year AS fy, s.release_years AS ys, s.release_year_counts AS cs",
    )
    assert punk == {"rc": 1, "gc": 1, "fy": 1977, "ys": [1977], "cs": [1]}
    # Jazz's only release has year 0: counted, but no year to put in the series.
    jazz = await one(
        neo4j_driver,
        "MATCH (g:Genre {name: 'Jazz'}) RETURN g.release_count AS rc, g.first_year AS fy, g.release_years AS ys, g.release_year_counts AS cs",
    )
    assert jazz == {"rc": 1, "fy": None, "ys": [], "cs": []}
    l2 = await one(neo4j_driver, "MATCH (l:Label {id: 'L2'}) RETURN l.release_count AS rc, l.artist_count AS ac, l.genre_count AS gc")
    assert l2 == {"rc": 2, "ac": 2, "gc": 2}
    l3 = await one(neo4j_driver, "MATCH (l:Label {id: 'L3'}) RETURN l.release_count AS rc, l.artist_count AS ac, l.genre_count AS gc")
    assert l3 == {"rc": 0, "ac": 0, "gc": 0}


# catalog-api's statement for the two artist counts, verbatim from its
# tests/test_explore_artist_stats_integration.py. The sweep has
# to store exactly what this computes.
CATALOG_API_ARTIST_COUNTS = """
MATCH (a:Artist)
CALL (a) {
    OPTIONAL MATCH (r:Release)-[:BY]->(a)
    WITH a, count(DISTINCT r) AS release_count
    OPTIONAL MATCH (r2:Release)-[:BY]->(a)
    OPTIONAL MATCH (r2)-[:ON]->(l:Label)
    WITH a, release_count, count(DISTINCT l) AS label_count
    RETURN a.id AS id, release_count, label_count
}
RETURN id, release_count, label_count ORDER BY id
"""

# The whole histogram, with no ORDER BY or LIMIT tricks, for comparing with what the sweep stored.
LIVE_GENRE_HISTOGRAM = """
MATCH (a:Artist)<-[:BY]-(r:Release)-[:IS]->(g:Genre)
RETURN a.id AS id, g.name AS genre, count(DISTINCT r) AS releases
"""

LIVE_LABEL_STYLES = """
MATCH (l:Label)<-[:ON]-(r:Release)-[:IS]->(s:Style)
RETURN l.id AS id, s.name AS style, count(DISTINCT r) AS releases ORDER BY id, style
"""

STORED_LABEL_STYLES = """
MATCH (l:Label)-[h:HAS_STYLE]->(s:Style)
RETURN l.id AS id, s.name AS style, h.release_count AS releases ORDER BY id, style
"""

ARTIST_STATS_SEED = """
CREATE (rock:Genre {name: 'Rock'}), (jazz:Genre {name: 'Jazz'}), (pop:Genre {name: 'Pop'}),
       (punk:Style {name: 'Punk'}), (bop:Style {name: 'Bebop'}),
       (l1:Label {id: 'L1'}), (l2:Label {id: 'L2'}), (l3:Label {id: 'L3'}),
       (heavy:Artist {id: 'A1'}), (tied:Artist {id: 'A2'}), (none:Artist {id: 'A3'}), (masters:Artist {id: 'A4'}),
       (various:Artist {id: '194'}),
       (m:Master {id: 'M1'}), (m)-[:BY]->(masters), (m)-[:IS]->(rock),
       (r1:Release {id: 'R1'}), (r2:Release {id: 'R2'}), (r3:Release {id: 'R3'}), (r4:Release {id: 'R4'}),
       (r1)-[:BY]->(heavy), (r1)-[:IS]->(rock), (r1)-[:IS]->(jazz), (r1)-[:IS]->(punk), (r1)-[:ON]->(l1), (r1)-[:ON]->(l2),
       (r2)-[:BY]->(heavy), (r2)-[:IS]->(rock), (r2)-[:IS]->(punk), (r2)-[:ON]->(l1),
       (r3)-[:BY]->(heavy), (r3)-[:BY]->(tied), (r3)-[:IS]->(jazz), (r3)-[:IS]->(bop), (r3)-[:ON]->(l2),
       (r4)-[:BY]->(tied), (r4)-[:IS]->(rock)
WITH various, rock, jazz, pop, punk, bop, l1, l2
UNWIND range(1, 500) AS i
WITH various, 'V' + i AS id, CASE WHEN i % 5 = 0 THEN rock ELSE pop END AS genre,
     CASE WHEN i % 2 = 0 THEN punk ELSE bop END AS style, CASE WHEN i % 3 = 0 THEN l1 ELSE l2 END AS label
CREATE (r:Release {id: id})-[:BY]->(various), (r)-[:IS]->(genre), (r)-[:IS]->(style), (r)-[:ON]->(label)
"""


async def run_artist_and_label_stats(driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch, run_key: str) -> None:
    monkeypatch.setattr(graphinator, "graph", driver)
    monkeypatch.setattr(graphinator, "MAINTENANCE_SETTLE_SECONDS", 0.0)
    monkeypatch.setattr(graphinator, "LABEL_STATS_PAGE_SIZE", 2)
    monkeypatch.setattr(graphinator, "ARTIST_STATS_PAGE_SIZE", 2)
    token = graphinator._maintenance_run_key.set(run_key)
    try:
        assert await graphinator.compute_genre_style_stats() is True
        assert await graphinator.compute_artist_stats() is True
    finally:
        graphinator._maintenance_run_key.reset(token)


async def rows(driver: AsyncDriver, cypher: str) -> list[dict[str, Any]]:
    async with driver.session(database="neo4j") as session:
        result = await session.run(cypher)
        return [dict(record) async for record in result]


def exact_primary_genres(histogram: list[dict[str, Any]]) -> dict[str, str]:
    """The most releases, then the alphabetically first name, computed outside Cypher."""
    best: dict[str, tuple[int, str]] = {}
    for row in histogram:
        candidate = (-row["releases"], row["genre"])
        if row["id"] not in best or candidate < best[row["id"]]:
            best[row["id"]] = candidate
    return {artist: genre for artist, (_, genre) in best.items()}


@pytest.mark.asyncio
async def test_artist_stats_equal_the_live_counts_including_a_hub(neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    """The stored values against catalog-api's statement and an exhaustive genre histogram."""
    await rows(neo4j_driver, ARTIST_STATS_SEED)
    await run_artist_and_label_stats(neo4j_driver, monkeypatch, "integration-run")

    stored = await rows(
        neo4j_driver,
        "MATCH (a:Artist) RETURN a.id AS id, a.release_count AS release_count, a.label_count AS label_count, a.primary_genre AS genre ORDER BY id",
    )
    assert [{k: row[k] for k in ("id", "release_count", "label_count")} for row in stored] == await rows(neo4j_driver, CATALOG_API_ARTIST_COUNTS)
    assert {row["id"]: row["genre"] for row in stored if row["genre"]} == exact_primary_genres(await rows(neo4j_driver, LIVE_GENRE_HISTOGRAM))

    by_id = {row["id"]: row for row in stored}
    # Rock on two of three releases, Jazz on two: the same tie rule, with a real count behind it.
    assert by_id["A1"] == {"id": "A1", "release_count": 3, "label_count": 2, "genre": "Jazz"}
    # A hub is computed like anyone else: every release counted, none sampled.
    assert by_id["194"] == {"id": "194", "release_count": 500, "label_count": 2, "genre": "Pop"}
    # One Jazz and one Rock release: the tie goes to the alphabetically first name, every time.
    assert by_id["A2"]["genre"] == "Jazz"
    # No releases, and a Master credit that is not a Release: zero counts, no genre.
    assert by_id["A3"] == {"id": "A3", "release_count": 0, "label_count": 0, "genre": None}
    assert by_id["A4"] == {"id": "A4", "release_count": 0, "label_count": 0, "genre": None}


@pytest.mark.asyncio
async def test_label_style_edges_equal_the_live_counts(neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    await rows(neo4j_driver, ARTIST_STATS_SEED)
    await run_artist_and_label_stats(neo4j_driver, monkeypatch, "integration-run")

    stored = await rows(neo4j_driver, STORED_LABEL_STYLES)
    assert stored == await rows(neo4j_driver, LIVE_LABEL_STYLES)
    assert {"id": "L1", "style": "Punk", "releases": 2 + 83} in stored
    labels = await rows(neo4j_driver, "MATCH (l:Label {id: 'L3'}) RETURN l.release_count AS rc, l.artist_count AS ac, l.genre_count AS gc")
    assert labels == [{"rc": 0, "ac": 0, "gc": 0}]
    assert await rows(neo4j_driver, "MATCH (:Label {id: 'L3'})-[h:HAS_STYLE]->() RETURN h") == []


# catalog-api's label-longevity statement (api/queries/insights_neo4j_queries.py,
# _LABEL_LONGEVITY_CYPHER) without the ranking, placeholder rule and LIMIT, so it runs for every label.
CATALOG_API_LABEL_LONGEVITY = """
MATCH (l:Label)
CALL (l) {
  MATCH (r:Release)-[:ON]->(l)
  WHERE r.year > 0
  RETURN min(r.year) AS first_year, max(r.year) AS last_year, count(DISTINCT r) AS total_releases
}
CALL (l) {
  MATCH (r:Release)-[:ON]->(l)
  WHERE r.year > 0
  WITH (r.year / 10) * 10 AS decade, count(DISTINCT r) AS decade_count
  ORDER BY decade_count DESC, decade
  LIMIT 1
  RETURN decade AS peak_decade
}
WITH l, first_year, last_year, total_releases, peak_decade
WHERE total_releases > 0
RETURN l.id AS id, first_year, last_year, last_year - first_year + 1 AS years_active, total_releases, peak_decade
ORDER BY id
"""

STORED_LABEL_LONGEVITY = """
MATCH (l:Label) WHERE l.total_releases > 0
RETURN l.id AS id, l.first_year AS first_year, l.last_year AS last_year, l.years_active AS years_active,
       l.total_releases AS total_releases, l.peak_decade AS peak_decade
ORDER BY id
"""


@pytest.mark.asyncio
async def test_label_longevity_equals_catalog_apis_live_statement(neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    """Stored first/last year, years active, dated releases and peak decade equal the live traversal."""
    await rows(
        neo4j_driver,
        """CREATE (a:Label {id: 'A'}), (b:Label {id: 'B'}), (c:Label {id: 'C'}), (d:Label {id: 'D'}), (e:Label {id: 'E'}),
                  (:Release {id: 'a1', year: 1969})-[:ON]->(a), (:Release {id: 'a2', year: 1971})-[:ON]->(a),
                  (:Release {id: 'a3', year: 1979})-[:ON]->(a), (:Release {id: 'a4', year: 1999})-[:ON]->(a),
                  (:Release {id: 'a5'})-[:ON]->(a), (:Release {id: 'a6', year: 0})-[:ON]->(a),
                  (:Release {id: 'b1', year: 1985})-[:ON]->(b), (:Release {id: 'b2', year: 1995})-[:ON]->(b),
                  (:Release {id: 'c1', year: 2001})-[:ON]->(c), (:Release {id: 'c2', year: 2001})-[:ON]->(c),
                  (:Release {id: 'd1'})-[:ON]->(d), (:Release {id: 'd2', year: 0})-[:ON]->(d)""",
    )
    await run_artist_and_label_stats(neo4j_driver, monkeypatch, "longevity-run")

    live = await rows(neo4j_driver, CATALOG_API_LABEL_LONGEVITY)
    assert live, "the graph exercises real labels"
    assert await rows(neo4j_driver, STORED_LABEL_LONGEVITY) == live
    by_id = {row["id"]: row for row in live}
    # A tie between decades goes to the earliest; a label dated in one year has years_active 1.
    assert by_id["A"] == {"id": "A", "first_year": 1969, "last_year": 1999, "years_active": 31, "total_releases": 4, "peak_decade": 1970}
    assert by_id["B"]["peak_decade"] == 1980
    assert by_id["C"] == {"id": "C", "first_year": 2001, "last_year": 2001, "years_active": 1, "total_releases": 2, "peak_decade": 2000}
    # No dated release: counted in release_count only, no longevity beyond total_releases = 0.
    assert await rows(
        neo4j_driver,
        "MATCH (l:Label) WHERE l.id IN ['D', 'E'] RETURN l.id AS id, l.release_count AS rc, l.total_releases AS tr, "
        "l.first_year AS fy, l.last_year AS ly, l.years_active AS ya, l.peak_decade AS pd ORDER BY id",
    ) == [
        {"id": "D", "rc": 2, "tr": 0, "fy": None, "ly": None, "ya": None, "pd": None},
        {"id": "E", "rc": 0, "tr": 0, "fy": None, "ly": None, "ya": None, "pd": None},
    ]

    # A rerun writes nothing, and a release dated later moves the fields with it.
    async with neo4j_driver.session(database="neo4j") as session:
        again = await (await session.run(graphinator.build_label_stats_page_cypher(), cursor="", size=100)).consume()
    assert again.counters.properties_set == 0
    await rows(neo4j_driver, "MATCH (r:Release {id: 'a5'}) SET r.year = 2020")
    await run_artist_and_label_stats(neo4j_driver, monkeypatch, "longevity-run-2")
    assert await rows(neo4j_driver, STORED_LABEL_LONGEVITY) == await rows(neo4j_driver, CATALOG_API_LABEL_LONGEVITY)
    assert (await rows(neo4j_driver, "MATCH (l:Label {id: 'A'}) RETURN l.last_year AS ly, l.total_releases AS tr"))[0] == {"ly": 2020, "tr": 5}


# catalog-api's label-longevity statement verbatim (api/queries/insights_neo4j_queries.py,
# _LABEL_LONGEVITY_CYPHER, at the commit pinned in contracts/label-placeholders/v1/source.json),
# run with its own placeholder rule: what /api/insights/label-longevity ranks.
CATALOG_API_LABEL_LONGEVITY_RANKED = """
MATCH (l:Label)
WHERE l.name IS NOT NULL
WITH l, l.id IN $placeholder_ids
        OR (l.name =~ $placeholder_name AND NOT l.id IN $real_lookalike_ids) AS is_placeholder
WHERE is_placeholder = $placeholders
CALL (l) {
  MATCH (r:Release)-[:ON]->(l)
  WHERE r.year > 0
  RETURN min(r.year) AS first_year, max(r.year) AS last_year, count(DISTINCT r) AS total_releases
}
WITH l, is_placeholder, first_year, last_year, total_releases, last_year - first_year + 1 AS years_active
WHERE total_releases > 0
ORDER BY years_active DESC, total_releases DESC, l.id
LIMIT $limit
CALL (l) {
  MATCH (r:Release)-[:ON]->(l)
  WHERE r.year > 0
  WITH (r.year / 10) * 10 AS decade, count(DISTINCT r) AS decade_count
  ORDER BY decade_count DESC, decade
  LIMIT 1
  RETURN decade AS peak_decade
}
RETURN l.id AS label_id, l.name AS label_name,
       first_year, last_year, years_active,
       total_releases, peak_decade, is_placeholder
"""

# 78 generated labels whose years and releases tie in many groups across ids of different
# lengths ('45' and '5' tie, and '45' ranks first as a string), and the hand-made cases: '10'
# and '9' tie at the top, Not On Label (1818) and a "Not On Label (Artist)" holding area would
# outrank them but are placeholders, Not On Label (2) and (3) are real labels named like one,
# and a label with no name, one with only undated releases and one with no release at all.
LABEL_RANK_SEED = """
UNWIND [i IN range(1, 80) WHERE NOT i IN [9, 10]] AS i
CREATE (l:Label {id: toString(i), name: 'Label ' + i})
WITH l, i, 1960 + i % 3 AS first, i % 5 AS span, 1 + i % 4 AS releases
UNWIND range(0, releases - 1) AS k
CREATE (:Release {id: l.id + '-' + k, year: first + CASE WHEN k = releases - 1 THEN span ELSE 0 END})-[:ON]->(l)
WITH count(*) AS _
UNWIND [
  {id: '10', name: 'Ten', years: [1900, 1950, 2020]},
  {id: '9', name: 'Nine', years: [1900, 1960, 2020]},
  {id: '1818', name: 'Not On Label', years: [1890, 2025]},
  {id: '555', name: 'Not On Label (Some Artist)', years: [1890, 2025]},
  {id: '109707', name: 'Not On Label (2)', years: [1910, 2020]},
  {id: '2614996', name: 'Not On Label (3)', years: [1990, 2000]},
  {id: '9001', name: null, years: [1800, 2025]},
  {id: '9002', name: 'Undated', years: [0, 0]},
  {id: '9003', name: 'Empty', years: []}
] AS spec
CREATE (l:Label {id: spec.id})
SET l.name = spec.name
WITH l, spec
UNWIND CASE WHEN size(spec.years) = 0 THEN [null] ELSE range(0, size(spec.years) - 1) END AS k
WITH l, spec, k WHERE k IS NOT NULL
CREATE (:Release {id: l.id + '-' + k, year: spec.years[k]})-[:ON]->(l)
"""

STORED_LABEL_RANKS = """
MATCH (l:Label) WHERE l.longevity_rank IS NOT NULL
RETURN l.id AS label_id, l.longevity_rank AS rank
ORDER BY rank
"""


async def catalog_api_ranking(driver: AsyncDriver, limit: int) -> list[str]:
    """The label ids catalog-api ranks, in its order, under its own placeholder rule."""
    async with driver.session(database="neo4j") as session:
        result = await session.run(
            CATALOG_API_LABEL_LONGEVITY_RANKED,
            limit=limit,
            placeholders=False,
            placeholder_ids=list(label_longevity_rank.PLACEHOLDER_LABEL_IDS),
            placeholder_name=label_longevity_rank.PLACEHOLDER_LABEL_NAME,
            real_lookalike_ids=list(label_longevity_rank.REAL_LABELS_NAMED_LIKE_PLACEHOLDERS),
        )
        return [record["label_id"] async for record in result]


async def rank_labels_for_dump(driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch, run_key: str) -> None:
    """Run the Label sweep and its ranking as a pass for DUMP would, so M lands on DUMP's node."""
    token = graphinator._maintenance_version.set(DUMP)
    try:
        await run_artist_and_label_stats(driver, monkeypatch, run_key)
    finally:
        graphinator._maintenance_version.reset(token)


async def rank_of(driver: AsyncDriver) -> Any:
    return (await one(driver, "MATCH (m:ExtractionCompletion {version: $version}) RETURN m.label_longevity_rank_of AS m", version=DUMP))["m"]


@pytest.mark.asyncio
async def test_label_longevity_ranks_equal_catalog_apis_ranking(neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    """Ranks 1-50 are catalog-api's top 50, ties and string ids included; M is the ranked count."""
    await rows(neo4j_driver, LABEL_RANK_SEED)
    async with neo4j_driver.session(database="neo4j") as session:
        await (await session.run("CREATE (:ExtractionCompletion {version: $version})", version=DUMP)).consume()
    # Several write transactions, the last one partial.
    monkeypatch.setattr(label_longevity_rank, "RANK_WRITE_BATCH_SIZE", 9)
    await rank_labels_for_dump(neo4j_driver, monkeypatch, "rank-run")

    stored = await rows(neo4j_driver, STORED_LABEL_RANKS)
    everyone = await catalog_api_ranking(neo4j_driver, limit=1000)
    assert len(everyone) == 82
    assert [r["label_id"] for r in stored if r["rank"] <= 50] == await catalog_api_ranking(neo4j_driver, limit=50)
    # Every eligible label, ordinal 1..M with no gap or shared place, and M on the dump.
    assert [r["label_id"] for r in stored] == everyone
    assert [r["rank"] for r in stored] == list(range(1, 83))
    assert await rank_of(neo4j_driver) == 82

    ranks = {r["label_id"]: r["rank"] for r in stored}
    # Tied on years and releases: the string id decides, so '10' before '9' and '45' before '5'.
    assert (ranks["10"], ranks["9"], ranks["109707"]) == (1, 2, 3)
    assert ranks["45"] < ranks["5"]
    tie = await rows(neo4j_driver, "MATCH (l:Label) WHERE l.id IN ['5', '45'] RETURN DISTINCT l.years_active AS y, l.total_releases AS n")
    assert len(tie) == 1, "the seed must tie '5' and '45'"
    # Placeholders, the unnamed, the undated and the empty are not ranked; real look-alikes are.
    unranked = await rows(neo4j_driver, "MATCH (l:Label) WHERE l.longevity_rank IS NULL RETURN l.id AS id ORDER BY id")
    assert [r["id"] for r in unranked] == ["1818", "555", "9001", "9002", "9003"]
    assert "2614996" in ranks

    # A rerun over unchanged stats writes nothing.
    again = await label_longevity_rank.compute_label_longevity_ranks(neo4j_driver)
    assert again == label_longevity_rank.RankResult(ranked=82, written=0, batches=0)

    # Labels that lose eligibility lose their rank, and everyone below moves up.
    await rows(
        neo4j_driver,
        """MATCH (renamed:Label {id: '10'}), (unnamed:Label {id: '45'}), (undated:Label {id: '20'})
           SET renamed.name = 'Not On Label (Ten Self-Released)'
           REMOVE unnamed.name
           WITH undated MATCH (r:Release)-[:ON]->(undated) SET r.year = 0""",
    )
    await rank_labels_for_dump(neo4j_driver, monkeypatch, "rank-run-2")
    stored = await rows(neo4j_driver, STORED_LABEL_RANKS)
    assert [r["label_id"] for r in stored] == await catalog_api_ranking(neo4j_driver, limit=1000)
    assert [r["rank"] for r in stored] == list(range(1, 80))
    assert not {"10", "45", "20"} & {r["label_id"] for r in stored}
    assert stored[0] == {"label_id": "9", "rank": 1}
    assert await rank_of(neo4j_driver) == 79


@pytest.mark.asyncio
async def test_a_later_pass_follows_the_graph_and_an_unchanged_one_writes_nothing(neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    """A removed style loses its edge, a lost genre loses its property, and a rerun is free."""
    await rows(neo4j_driver, ARTIST_STATS_SEED)
    await run_artist_and_label_stats(neo4j_driver, monkeypatch, "run-1")

    async with neo4j_driver.session(database="neo4j") as session:
        before = await (await session.run(graphinator.build_artist_stats_page_cypher(), cursor="", size=100)).consume()
        label_before = await (await session.run(graphinator.build_label_stats_page_cypher(), cursor="", size=100)).consume()
    assert before.counters.properties_set == 0
    assert label_before.counters.properties_set == 0
    assert label_before.counters.relationships_created == 0
    assert label_before.counters.relationships_deleted == 0

    # Bebop leaves L2 entirely (R3 and every odd V release), and A2 loses its genres.
    await rows(neo4j_driver, "MATCH (:Style {name: 'Bebop'})<-[e:IS]-(:Release) DELETE e")
    await rows(neo4j_driver, "MATCH (:Artist {id: 'A2'})<-[:BY]-(:Release)-[e:IS]->(:Genre) DELETE e")
    await run_artist_and_label_stats(neo4j_driver, monkeypatch, "run-2")

    assert await rows(neo4j_driver, STORED_LABEL_STYLES) == await rows(neo4j_driver, LIVE_LABEL_STYLES)
    assert await rows(neo4j_driver, "MATCH (:Label)-[h:HAS_STYLE]->(:Style {name: 'Bebop'}) RETURN h") == []
    assert await rows(neo4j_driver, "MATCH (a:Artist {id: 'A2'}) RETURN a.primary_genre AS genre, a.release_count AS rc") == [
        {"genre": None, "rc": 2}
    ]


@pytest.mark.asyncio
async def test_derived_style_edges_do_not_keep_an_orphaned_stub_label(neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    """A stub Label with only HAS_STYLE left is collected; a stub with a real edge is kept."""
    await rows(
        neo4j_driver,
        """
        CREATE (orphan:Label {id: 'L-orphan'})-[:HAS_STYLE {release_count: 3}]->(s:Style {name: 'Punk'}),
               (kept:Label {id: 'L-kept'})-[:HAS_STYLE {release_count: 1}]->(s),
               (:Release {id: 'R1'})-[:ON]->(kept)
        """,
    )
    monkeypatch.setattr(graphinator, "graph", neo4j_driver)
    assert await graphinator.cleanup_stub_nodes("labels") is True
    assert await rows(neo4j_driver, "MATCH (l:Label) RETURN l.id AS id") == [{"id": "L-kept"}]


_ORACLE_METRICS = {
    "release_count": "MATCH (n)<-[:IS]-(r:Release) RETURN count(DISTINCT r) AS v",
    "artist_count": "MATCH (n)<-[:IS]-(r:Release)-[:BY]->(a:Artist) RETURN count(DISTINCT a) AS v",
    "label_count": "MATCH (n)<-[:IS]-(r:Release)-[:ON]->(l:Label) RETURN count(DISTINCT l) AS v",
    "style_count": "MATCH (n)<-[:IS]-(r:Release)-[:IS]->(o:Style) RETURN count(DISTINCT o) AS v",
    "genre_count": "MATCH (n)<-[:IS]-(r:Release)-[:IS]->(o:Genre) RETURN count(DISTINCT o) AS v",
    "first_year": "MATCH (n)<-[:IS]-(r:Release) WHERE r.year > 0 RETURN min(r.year) AS v",
}


@pytest.mark.asyncio
async def test_shared_traversal_genre_style_metrics_equal_the_separate_distinct_queries(neo4j_driver: AsyncDriver) -> None:
    """The grouped statements give exactly what the one-aggregate-per-statement originals gave.

    A varied graph: releases with no artist, no label, several of each, years of 0, a Master
    that also has IS edges (it is not a Release, so it must not count), and nodes nothing is
    tagged with.
    """
    async with neo4j_driver.session(database="neo4j") as session:
        for statement in (
            "UNWIND range(1, 12) AS g CREATE (:Genre {name: 'G' + g})",
            "UNWIND range(1, 25) AS s CREATE (:Style {name: 'S' + s})",
            "UNWIND range(1, 9) AS a CREATE (:Artist {id: 'A' + a})",
            "UNWIND range(1, 7) AS l CREATE (:Label {id: 'L' + l})",
        ):
            await session.run(statement)
        await session.run(
            """
            UNWIND range(1, 120) AS i
            CREATE (r:Release {id: 'R' + i, year: CASE WHEN i % 7 = 0 THEN 0 ELSE 1950 + i % 60 END})
            WITH r, i
            CALL (r, i) { UNWIND range(0, i % 3) AS k MATCH (g:Genre {name: 'G' + (1 + (i + k * 5) % 12)}) MERGE (r)-[:IS]->(g) }
            CALL (r, i) { UNWIND range(0, i % 4) AS k MATCH (s:Style {name: 'S' + (1 + (i * 3 + k * 7) % 25)}) MERGE (r)-[:IS]->(s) }
            CALL (r, i) { UNWIND (CASE WHEN i % 5 = 0 THEN [] ELSE range(0, i % 3) END) AS k MATCH (a:Artist {id: 'A' + (1 + (i + k) % 9)}) MERGE (r)-[:BY]->(a) }
            CALL (r, i) { UNWIND (CASE WHEN i % 6 = 0 THEN [] ELSE range(0, i % 2) END) AS k MATCH (l:Label {id: 'L' + (1 + (i + k) % 7)}) MERGE (r)-[:ON]->(l) }
            """
        )
        await session.run(
            "CREATE (m:Master {id: 'M1'}) WITH m MATCH (g:Genre {name: 'G1'}), (s:Style {name: 'S1'}) CREATE (m)-[:IS]->(g), (m)-[:IS]->(s)"
        )

    async def run_all(node: str) -> dict[str, dict[str, Any]]:
        got: dict[str, dict[str, Any]] = {}
        async with neo4j_driver.session(database="neo4j") as session:
            rows = await (await session.run(f"MATCH (n:{node}) RETURN n.name AS name ORDER BY name")).data()
            for name in (row["name"] for row in rows):
                for cypher, _ in graphinator.build_node_stat_statements(node):
                    await (await session.run(cypher, key=name)).consume()
                expected_props: dict[str, Any] = {}
                for prop, query in _ORACLE_METRICS.items():
                    if prop == ("genre_count" if node == "Genre" else "style_count"):
                        continue
                    record = await (await session.run(f"MATCH (n:{node} {{name: $key}}) CALL {{ WITH n {query} }} RETURN v", key=name)).single()
                    expected_props[prop] = record["v"]
                actual = await (await session.run(f"MATCH (n:{node} {{name: $key}}) RETURN properties(n) AS p", key=name)).single()
                got[name] = {prop: actual["p"].get(prop) for prop in expected_props} | {"__expected__": expected_props}
        return got

    for node in ("Genre", "Style"):
        results = await run_all(node)
        assert results, node
        for name, row in results.items():
            expected_props = row.pop("__expected__")
            assert row == expected_props, f"{node} {name}"
        # The graph exercises real values, not only zeros.
        assert any(row["artist_count"] and row["label_count"] for row in results.values())


# catalog-api's live trends traversals, verbatim from api/queries/neo4j_queries.py
# (trends_genre / trends_style at catalog-api 2467d12). The stored series has to equal them.
CATALOG_API_TRENDS = {
    "Genre": """
    MATCH (g:Genre {name: $name})
    CALL {
        WITH g
        MATCH (g)<-[:IS]-(r:Release)
        RETURN r.year AS year
    }
    WITH year WHERE year IS NOT NULL AND year > 0
    WITH year, count(*) AS count
    RETURN year, count
    ORDER BY year
    """,
    "Style": """
    MATCH (s:Style {name: $name})
    CALL {
        WITH s
        MATCH (s)<-[:IS]-(r:Release)
        RETURN r.year AS year
    }
    WITH year WHERE year IS NOT NULL AND year > 0
    WITH year, count(*) AS count
    RETURN year, count
    ORDER BY year
    """,
}


@pytest.mark.asyncio
async def test_stored_year_series_equal_catalog_api_live_trends(neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    """Every Genre and Style: the stored series against catalog-api's live traversal, row for row.

    Releases with no year property, year 0 and a negative year (none of which trends shows),
    a Master with IS edges (not a Release), a node whose only release is undated and one
    with no releases at all.
    """
    async with neo4j_driver.session(database="neo4j") as session:
        for statement in (
            "UNWIND range(1, 6) AS g CREATE (:Genre {name: 'G' + g})",
            "UNWIND range(1, 15) AS s CREATE (:Style {name: 'S' + s})",
            "CREATE (:Genre {name: 'Empty'}), (:Style {name: 'Undated'})",
        ):
            await session.run(statement)
        await session.run(
            """
            UNWIND range(1, 400) AS i
            CREATE (r:Release {id: 'R' + i})
            SET r.year = CASE WHEN i % 11 = 0 THEN null WHEN i % 13 = 0 THEN 0 WHEN i % 97 = 0 THEN -1 ELSE 1940 + (i * 7) % 80 END
            WITH r, i
            CALL (r, i) { UNWIND range(0, i % 3) AS k MATCH (g:Genre {name: 'G' + (1 + (i + k * 5) % 6)}) MERGE (r)-[:IS]->(g) }
            CALL (r, i) { UNWIND range(0, i % 4) AS k MATCH (s:Style {name: 'S' + (1 + (i * 3 + k * 7) % 15)}) MERGE (r)-[:IS]->(s) }
            """
        )
        await session.run(
            """
            CREATE (m:Master {id: 'M1', year: 1999}), (u:Release {id: 'U1'})
            WITH m, u MATCH (g:Genre {name: 'G1'}), (s:Style {name: 'S1'}), (undated:Style {name: 'Undated'})
            CREATE (m)-[:IS]->(g), (m)-[:IS]->(s), (u)-[:IS]->(undated)
            """
        )
    monkeypatch.setattr(graphinator, "graph", neo4j_driver)
    monkeypatch.setattr(graphinator, "MAINTENANCE_SETTLE_SECONDS", 0.0)
    monkeypatch.setattr(graphinator, "GENRE_STYLE_STATS_PAGE_SIZE", 4)
    token = graphinator._maintenance_run_key.set("integration-series")
    try:
        assert await graphinator.compute_genre_style_stats() is True
    finally:
        graphinator._maintenance_run_key.reset(token)

    checked = 0
    for node in ("Genre", "Style"):
        stored = await rows(
            neo4j_driver,
            f"""MATCH (n:{node}) RETURN n.name AS name, n.release_years AS years, n.release_year_counts AS counts,
                n.first_year AS first_year, n.release_count AS release_count ORDER BY name""",
        )
        for row in stored:
            async with neo4j_driver.session(database="neo4j") as session:
                live = await (await session.run(CATALOG_API_TRENDS[node], name=row["name"])).data()
                releases = await (
                    await session.run(f"MATCH (n:{node} {{name: $name}})<-[:IS]-(r:Release) RETURN count(DISTINCT r) AS v", name=row["name"])
                ).single()
            assert [(r["year"], r["count"]) for r in live] == list(zip(row["years"], row["counts"], strict=True)), f"{node} {row['name']}"
            assert row["first_year"] == (live[0]["year"] if live else None), f"{node} {row['name']}"
            assert row["release_count"] == releases["v"], f"{node} {row['name']}"
            checked += bool(live)
    assert checked >= 20, "the graph exercises real series, not only empty ones"
    edge = await one(
        neo4j_driver,
        """MATCH (e:Genre {name: 'Empty'}), (u:Style {name: 'Undated'})
           RETURN e.release_count AS erc, e.release_years AS eys, e.release_year_counts AS ecs, e.first_year AS efy,
                  u.release_count AS urc, u.release_years AS uys, u.first_year AS ufy""",
    )
    assert edge == {"erc": 0, "eys": [], "ecs": [], "efy": None, "urc": 1, "uys": [], "ufy": None}


# --- names carried by release references (stub nodes) ------------------------------------


def named_release(sha256: str = "nr-a") -> dict[str, Any]:
    return {
        "id": "NR1",
        "title": "NR1",
        "sha256": sha256,
        "formats": [],
        "artists": [{"id": "A1", "name": " Stub Artist "}, {"id": "A2"}],
        "labels": [{"id": "L1", "name": "Stub Label", "catno": "X 1"}, {"id": "L2", "name": "  "}],
        "master_id": "M1",
    }


async def names(driver: AsyncDriver) -> dict[str, Any]:
    row = await one(
        driver,
        """
        MATCH (n) WHERE (n:Artist OR n:Label OR n:Master) AND n.id IN ['A1', 'A2', 'L1', 'L2', 'M1']
        RETURN collect([n.id, n.name]) AS pairs
        """,
    )
    return {pair[0]: pair[1] for pair in row["pairs"]}


async def single_path(driver: AsyncDriver, fn: Any, record: dict[str, Any]) -> None:
    async with driver.session(database="neo4j") as session:
        await session.execute_write(fn, record)


@pytest.mark.asyncio
async def test_batch_release_names_the_artist_and_label_stubs_it_creates(neo4j_driver: AsyncDriver) -> None:
    processor = Neo4jBatchProcessor(neo4j_driver)
    await import_releases(processor, pending("releases", named_release()))
    # A reference with no usable name stays unnamed; the master reference carries no title.
    assert await names(neo4j_driver) == {"A1": "Stub Artist", "A2": None, "L1": "Stub Label", "L2": None, "M1": None}
    # Stubs stay recognisable: no sha256.
    assert (await one(neo4j_driver, "MATCH (n:Label {id: 'L1'}) RETURN n.sha256 AS hash"))["hash"] is None


@pytest.mark.asyncio
async def test_single_release_names_the_artist_and_label_stubs_it_creates(neo4j_driver: AsyncDriver) -> None:
    await single_path(neo4j_driver, process_release, named_release())
    assert await names(neo4j_driver) == {"A1": "Stub Artist", "A2": None, "L1": "Stub Label", "L2": None, "M1": None}


@pytest.mark.asyncio
async def test_batch_entity_record_overwrites_a_stub_name_and_release_never_overwrites_it(neo4j_driver: AsyncDriver) -> None:
    processor = Neo4jBatchProcessor(neo4j_driver)
    # Stub first, entity second: the entity's own name wins.
    await import_releases(processor, pending("releases", named_release()))
    await enqueue(processor, pending("labels", {"id": "L1", "name": "Real Label", "sha256": "l1"}))
    await enqueue(processor, pending("artists", {"id": "A1", "name": "Real Artist", "sha256": "a1"}))
    assert await processor.flush_queue("labels") is True
    assert await processor.flush_queue("artists") is True
    assert (await names(neo4j_driver))["L1"] == "Real Label"
    assert (await names(neo4j_driver))["A1"] == "Real Artist"
    # Entity first, a later (changed) release second: the entity's name is untouched.
    changed = named_release("nr-b")
    changed["labels"][0]["name"] = "Different Spelling"
    changed["artists"][0]["name"] = "Different Artist"
    await import_releases(processor, pending("releases", changed))
    assert (await names(neo4j_driver))["L1"] == "Real Label"
    assert (await names(neo4j_driver))["A1"] == "Real Artist"


@pytest.mark.asyncio
async def test_single_path_both_arrival_orders_keep_the_entity_name(neo4j_driver: AsyncDriver) -> None:
    await single_path(neo4j_driver, process_release, named_release())
    await single_path(neo4j_driver, process_label, {"id": "L1", "name": "Real Label", "sha256": "l1"})
    await single_path(neo4j_driver, process_artist, {"id": "A1", "name": "Real Artist", "sha256": "a1"})
    assert (await names(neo4j_driver))["L1"] == "Real Label"
    assert (await names(neo4j_driver))["A1"] == "Real Artist"

    changed = named_release("nr-b")
    changed["labels"][0]["name"] = "Different Spelling"
    changed["artists"][0]["name"] = "Different Artist"
    await single_path(neo4j_driver, process_release, changed)
    assert (await names(neo4j_driver))["L1"] == "Real Label"
    assert (await names(neo4j_driver))["A1"] == "Real Artist"


@pytest.mark.asyncio
async def test_a_later_release_fills_a_missing_name_but_not_an_existing_one(neo4j_driver: AsyncDriver) -> None:
    """A stub first seen with no name takes the name from the next release that has one."""
    unnamed = named_release()
    unnamed["labels"][0].pop("name")
    await single_path(neo4j_driver, process_release, unnamed)
    assert (await names(neo4j_driver))["L1"] is None
    await single_path(neo4j_driver, process_release, named_release("nr-b"))
    assert (await names(neo4j_driver))["L1"] == "Stub Label"


@pytest.mark.asyncio
async def test_stub_name_backfill_is_batched_resumable_and_fill_only(neo4j_driver: AsyncDriver, tmp_path: Any) -> None:
    from graphinator.stub_name_backfill import backfill

    async with neo4j_driver.session(database="neo4j") as session:
        await session.run("CREATE (:Label {id: 'L1'}), (:Label {id: 'L2'}), (:Label {id: 'L3', name: 'Own Name'}), (:Artist {id: 'A1'})")
    lines = [
        '{"kind": "Label", "id": "L1", "name": "One"}',
        '{"kind": "Label", "id": "L2", "name": "Two"}',
        '{"kind": "Label", "id": "L3", "name": "Not Mine"}',
        "not json",
        '{"kind": "Artist", "id": "A1", "name": "Artist One"}',
    ]
    source = tmp_path / "names.ndjson"
    source.write_text("\n".join(lines) + "\n")
    checkpoint = tmp_path / "checkpoint"

    totals = await backfill(neo4j_driver, source, batch_size=2, checkpoint=checkpoint)

    assert totals["filled"] == 3
    assert totals["skipped"] == 1
    assert checkpoint.read_text().strip() == "5"
    got = await one(neo4j_driver, "MATCH (n) WHERE n.id IN ['L1','L2','L3','A1'] RETURN collect([n.id, n.name]) AS p")
    assert sorted(got["p"]) == [["A1", "Artist One"], ["L1", "One"], ["L2", "Two"], ["L3", "Own Name"]]
    # A re-run resumes after the checkpoint and has nothing left to do.
    assert (await backfill(neo4j_driver, source, batch_size=2, checkpoint=checkpoint))["lines"] == 0


# ── Stats refresh on an already-stamped dump ───────────────────────────────

_REAL_REFRESH_HELPERS = {
    "_is_extraction_maintained": _REAL_MAINTENANCE_HELPERS["_is_extraction_maintained"],
    "_latest_extraction_version": _REAL_MAINTENANCE_HELPERS["_latest_extraction_version"],
    "_stamp_maintenance_success": _REAL_MAINTENANCE_HELPERS["_stamp_maintenance_success"],
}


def use_real_refresh_helpers(monkeypatch: pytest.MonkeyPatch) -> None:
    """Read the dump and its latch from Neo4j, past the default suite's in-memory stand-ins.

    The latch loader lives on ``graphinator.latch``, not the module, so it is patched on its own.
    Without it the in-memory latch reports no signals, and no stamped dump ever qualifies.
    """
    for name, helper in _REAL_REFRESH_HELPERS.items():
        monkeypatch.setattr(graphinator, name, helper)
    monkeypatch.setattr(graphinator.latch, "load", _LOAD_EXTRACTION_SIGNALS)


DUMP = "20261101"
MAINTAINED_AT = "2026-11-04T23:46:15.057Z"

# What the production host holds after a pass by the code before STATS_VERSION: stamped and succeeded, every
# step done under the plain version, and no Artist stats or HAS_STYLE edges anywhere.
STAMPED_DUMP_SEED = """
CREATE (:ExtractionCompletion {version: $version, signals: ['releases', 'artists', 'labels', 'masters'],
                               created_at: datetime('2026-11-02T00:00:00Z'), maintained_at: datetime($maintained_at),
                               maintenance_status: 'succeeded'})
WITH 1 AS _
UNWIND ['genre_stats', 'style_stats', 'label_stats', 'person_credit_counts'] AS step
CREATE (:MaintenanceCheckpoint {step: step, run_key: $version, cursor: 'zzz', size: 100, done: true})
"""


@pytest_asyncio.fixture
async def stamped_dump(neo4j_driver: AsyncDriver, monkeypatch: pytest.MonkeyPatch, broker_dead_letter_queues: None) -> AsyncDriver:  # noqa: ARG001
    """A stamped dump on real Neo4j, with the real latch helpers and no refresh running."""
    await rows(neo4j_driver, ARTIST_STATS_SEED)
    async with neo4j_driver.session(database="neo4j") as session:
        await (await session.run(STAMPED_DUMP_SEED, version=DUMP, maintained_at=MAINTAINED_AT)).consume()
    use_real_refresh_helpers(monkeypatch)
    monkeypatch.setattr(graphinator, "graph", neo4j_driver)
    monkeypatch.setattr(graphinator, "batch_processor", None)
    monkeypatch.setattr(graphinator, "post_import_maintenance_task", None)
    monkeypatch.setattr(graphinator, "stats_refresh_task", None)
    monkeypatch.setattr(graphinator, "message_counts", dict.fromkeys(graphinator.message_counts, 0))
    monkeypatch.setattr(graphinator, "MAINTENANCE_SETTLE_SECONDS", 0.0)
    monkeypatch.setattr(graphinator, "POST_IMPORT_MAINTENANCE_RETRY_DELAY_SECONDS", 0.0)
    monkeypatch.setattr(graphinator, "STATS_REFRESH_VERSION_CHECK_SECONDS", 0.0)
    monkeypatch.setattr(graphinator, "LABEL_STATS_PAGE_SIZE", 2)
    monkeypatch.setattr(graphinator, "ARTIST_STATS_PAGE_SIZE", 2)
    return neo4j_driver


async def dump_node(driver: AsyncDriver, version: str = DUMP) -> dict[str, Any]:
    return await one(
        driver,
        """
        MATCH (m:ExtractionCompletion {version: $version})
        RETURN toString(m.maintained_at) AS maintained_at, m.maintenance_status AS status,
               m.maintenance_error AS error, m.stats_version AS stats_version
        """,
        version=version,
    )


async def stats_equal_live(driver: AsyncDriver) -> bool:
    stored = await rows(
        driver,
        "MATCH (a:Artist) RETURN a.id AS id, a.release_count AS release_count, a.label_count AS label_count, a.primary_genre AS genre ORDER BY id",
    )
    counts = [{k: row[k] for k in ("id", "release_count", "label_count")} for row in stored]
    genres = {row["id"]: row["genre"] for row in stored if row["genre"]}
    return (
        counts == await rows(driver, CATALOG_API_ARTIST_COUNTS)
        and genres == exact_primary_genres(await rows(driver, LIVE_GENRE_HISTOGRAM))
        and await rows(driver, STORED_LABEL_STYLES) == await rows(driver, LIVE_LABEL_STYLES)
    )


def count_artist_pages(monkeypatch: pytest.MonkeyPatch, *, crash_at: int | None = None, pause_at: int | None = None) -> dict[str, Any]:
    """Wrap the Artist page statement: record each cursor, and crash or pause on the Nth page."""
    real_run = graphinator.maintenance_paging.run_statement
    seen: dict[str, Any] = {"cursors": [], "reached": asyncio.Event(), "release": asyncio.Event()}

    async def run(graph: Any, cypher: str, **params: Any) -> Any:
        if "MATCH (a:Artist)" in cypher:
            seen["cursors"].append(params["cursor"])
            page = len(seen["cursors"])
            if page == crash_at:
                raise RuntimeError("connection lost")
            if page == pause_at:
                seen["reached"].set()
                await seen["release"].wait()
        return await real_run(graph, cypher, **params)

    monkeypatch.setattr(graphinator.maintenance_paging, "run_statement", run)
    return seen


@pytest.mark.asyncio
async def test_a_restart_on_a_stamped_dump_writes_the_stats_and_keeps_the_stamp(stamped_dump: AsyncDriver) -> None:
    """The production host's case: no pass will run, and label_stats is done, yet the values must appear."""
    assert await graphinator.resume_pending_maintenance() is False, "a stamped dump gets no maintenance pass"
    assert await rows(stamped_dump, "MATCH (a:Artist) WHERE a.release_count IS NOT NULL RETURN a") == []

    assert await graphinator.resume_stats_refresh() is True
    assert await graphinator.stats_refresh_task is True

    assert await stats_equal_live(stamped_dump)
    assert await dump_node(stamped_dump) == {
        "maintained_at": MAINTAINED_AT,
        "status": "succeeded",
        "error": None,
        "stats_version": graphinator.STATS_VERSION,
    }
    # The refresh ranks too, and records M on the dump it refreshed: no label in this seed has a
    # name and a dated release, so none is ranked and M is 0, not absent.
    assert await rank_of(stamped_dump) == 0
    # The steps a refresh has no business repeating keep their checkpoints.
    assert await rows(stamped_dump, "MATCH (c:MaintenanceCheckpoint {step: 'person_credit_counts'}) RETURN c.run_key AS key") == [{"key": DUMP}]

    # The next start finds nothing to do.
    assert await graphinator.resume_stats_refresh() is False


@pytest.mark.asyncio
async def test_a_failed_refresh_keeps_the_stamp_and_resumes_after_its_last_page(stamped_dump: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(graphinator, "POST_IMPORT_MAINTENANCE_MAX_ATTEMPTS", 1)
    failing = count_artist_pages(monkeypatch, crash_at=2)
    assert await graphinator.resume_stats_refresh() is True
    assert await graphinator.stats_refresh_task is False

    assert await dump_node(stamped_dump) == {"maintained_at": MAINTAINED_AT, "status": "succeeded", "error": None, "stats_version": None}
    label_step = await one(stamped_dump, "MATCH (c:MaintenanceCheckpoint {step: 'label_stats'}) RETURN c.done AS done")
    assert label_step == {"done": True}
    committed = await one(stamped_dump, "MATCH (c:MaintenanceCheckpoint {step: 'artist_stats'}) RETURN c.cursor AS cursor, c.done AS done")
    assert committed["cursor"] == failing["cursors"][1]
    assert committed["done"] is False

    # The next start: the committed page is not redone, and the Label sweep does not rerun.
    monkeypatch.undo()
    monkeypatch.setattr(graphinator, "graph", stamped_dump)
    use_real_refresh_helpers(monkeypatch)
    monkeypatch.setattr(graphinator, "stats_refresh_task", None)
    monkeypatch.setattr(graphinator, "MAINTENANCE_SETTLE_SECONDS", 0.0)
    monkeypatch.setattr(graphinator, "ARTIST_STATS_PAGE_SIZE", 2)
    resumed = count_artist_pages(monkeypatch)
    assert await graphinator.resume_stats_refresh() is True
    assert await graphinator.stats_refresh_task is True

    assert resumed["cursors"][0] == committed["cursor"]
    assert await stats_equal_live(stamped_dump)
    assert (await dump_node(stamped_dump))["stats_version"] == graphinator.STATS_VERSION


@pytest.mark.asyncio
async def test_a_refresh_is_single_flight_within_and_across_restarts(stamped_dump: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    paused = count_artist_pages(monkeypatch, pause_at=2)
    assert await graphinator.resume_stats_refresh() is True
    first = graphinator.stats_refresh_task
    await asyncio.wait_for(paused["reached"].wait(), 30)

    assert await graphinator.resume_stats_refresh() is False, "a second trigger must not start a second sweep"
    assert graphinator.stats_refresh_task is first

    # A restart: the task dies mid-page, and the new process continues after the committed page.
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    resumed_from = await one(stamped_dump, "MATCH (c:MaintenanceCheckpoint {step: 'artist_stats'}) RETURN c.cursor AS cursor")
    assert resumed_from["cursor"] == paused["cursors"][1]
    paused["cursors"].clear()
    paused["release"].set()

    assert await graphinator.resume_stats_refresh() is True
    assert await graphinator.stats_refresh_task is True
    assert paused["cursors"][0] == resumed_from["cursor"]
    assert await stats_equal_live(stamped_dump)


@pytest.mark.asyncio
@pytest.mark.usefixtures("stamped_dump")
async def test_a_maintenance_trigger_takes_over_from_a_refresh(monkeypatch: pytest.MonkeyPatch) -> None:
    """A real pass's trigger is acked and cannot be replayed, so a refresh must never swallow it."""
    paused = count_artist_pages(monkeypatch, pause_at=2)
    full_pass = AsyncMock(return_value=True)
    monkeypatch.setattr(graphinator, "run_post_import_maintenance", full_pass)
    assert await graphinator.resume_stats_refresh() is True
    refresh = graphinator.stats_refresh_task
    await asyncio.wait_for(paused["reached"].wait(), 30)

    graphinator.start_post_import_maintenance("20261201")
    assert await graphinator.post_import_maintenance_task is True
    full_pass.assert_awaited_once_with("20261201", "")
    with pytest.raises(asyncio.CancelledError):
        await refresh

    assert graphinator.start_stats_refresh(DUMP) is True  # the slot is free again once it has finished
    paused["release"].set()
    await graphinator.stats_refresh_task


@pytest.mark.asyncio
async def test_a_refresh_stops_when_a_newer_dump_appears(stamped_dump: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    paused = count_artist_pages(monkeypatch, pause_at=2)
    assert await graphinator.resume_stats_refresh() is True
    await asyncio.wait_for(paused["reached"].wait(), 30)

    await rows(
        stamped_dump, "CREATE (:ExtractionCompletion {version: '20261201', signals: ['artists'], created_at: datetime('2026-12-02T00:00:00Z')})"
    )
    paused["release"].set()

    assert await graphinator.stats_refresh_task is False
    assert len(paused["cursors"]) == 2, "no page runs after the newer dump is seen"
    assert await dump_node(stamped_dump) == {"maintained_at": MAINTAINED_AT, "status": "succeeded", "error": None, "stats_version": None}
    # The new dump is still importing, so nothing restarts; its own pass writes the stats.
    assert await graphinator.resume_stats_refresh() is False


@pytest.mark.asyncio
async def test_a_refresh_stops_when_messages_arrive_before_any_new_dump_node(stamped_dump: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    """A new dump writes long before its first ExtractionCompletion node exists."""
    paused = count_artist_pages(monkeypatch, pause_at=2)
    assert await graphinator.resume_stats_refresh() is True
    await asyncio.wait_for(paused["reached"].wait(), 30)

    graphinator.message_counts["artists"] += 1
    paused["release"].set()

    assert await graphinator.stats_refresh_task is False
    assert len(paused["cursors"]) == 2
    assert (await dump_node(stamped_dump))["stats_version"] is None


@pytest.mark.asyncio
async def test_a_pass_stamps_the_stats_version_and_needs_no_refresh(stamped_dump: AsyncDriver) -> None:
    await rows(stamped_dump, "MATCH (m:ExtractionCompletion) REMOVE m.maintained_at")
    await graphinator.run_post_import_maintenance(DUMP)

    assert (await dump_node(stamped_dump))["stats_version"] == graphinator.STATS_VERSION
    assert await graphinator.resume_stats_refresh() is False


@pytest.mark.asyncio
async def test_a_step_finished_by_older_code_is_not_skipped_and_stamped_as_current(stamped_dump: AsyncDriver) -> None:
    """Older code finished label_stats but died before its stamp: this pass must redo it."""
    await rows(stamped_dump, "MATCH (m:ExtractionCompletion) REMOVE m.maintained_at")
    assert await rows(stamped_dump, "MATCH ()-[h:HAS_STYLE]->() RETURN h") == []

    assert await graphinator.run_post_import_maintenance(DUMP) is True

    assert await stats_equal_live(stamped_dump)


# ── What catalog-api reads ─────────────────────────────────────────────────

# The completeness marker, verbatim as agreed with catalog-api. A reader trusts
# HAS_STYLE only when this returns maintained and stats_version >= 1.
HAS_STYLE_MARKER = """
MATCH (m:ExtractionCompletion)
RETURN m.stats_version AS stats_version, m.maintained_at IS NOT NULL AS maintained
ORDER BY coalesce(m.created_at, datetime({epochMillis: 0})) DESC
LIMIT 1
"""

# How catalog-api tells "computed, no genre" from "not reached yet".
PRIMARY_GENRE_STATE = """
MATCH (a:Artist {id: $id})
RETURN a.primary_genre AS genre, a.release_count IS NOT NULL AS computed
"""


async def has_style_is_trusted(driver: AsyncDriver) -> bool:
    marker = await rows(driver, HAS_STYLE_MARKER)
    return bool(marker) and marker[0]["maintained"] and (marker[0]["stats_version"] or 0) >= 1


@pytest.mark.asyncio
async def test_the_marker_appears_only_once_every_label_has_its_edges(stamped_dump: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    assert await has_style_is_trusted(stamped_dump) is False

    # Labels finished but Artists not: the edges are complete, yet the refresh has not ended.
    monkeypatch.setattr(graphinator, "POST_IMPORT_MAINTENANCE_MAX_ATTEMPTS", 1)
    count_artist_pages(monkeypatch, crash_at=2)
    assert await graphinator.resume_stats_refresh() is True
    assert await graphinator.stats_refresh_task is False
    assert await has_style_is_trusted(stamped_dump) is False

    monkeypatch.undo()
    monkeypatch.setattr(graphinator, "graph", stamped_dump)
    use_real_refresh_helpers(monkeypatch)
    monkeypatch.setattr(graphinator, "stats_refresh_task", None)
    monkeypatch.setattr(graphinator, "MAINTENANCE_SETTLE_SECONDS", 0.0)
    assert await graphinator.resume_stats_refresh() is True
    assert await graphinator.stats_refresh_task is True

    assert await has_style_is_trusted(stamped_dump) is True
    assert await rows(stamped_dump, STORED_LABEL_STYLES) == await rows(stamped_dump, LIVE_LABEL_STYLES)


@pytest.mark.asyncio
async def test_the_marker_is_withheld_while_a_label_sweep_is_partial(stamped_dump: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    """Part of the labels have edges: a reader must not see a shortened candidate set as complete."""
    monkeypatch.setattr(graphinator, "POST_IMPORT_MAINTENANCE_MAX_ATTEMPTS", 1)
    monkeypatch.setattr(graphinator, "LABEL_STATS_PAGE_SIZE", 1)
    real_run = graphinator.maintenance_paging.run_statement
    pages = {"n": 0}

    async def crash_on_second_label_page(graph: Any, cypher: str, **params: Any) -> Any:
        if "MATCH (l:Label)" in cypher:
            pages["n"] += 1
            if pages["n"] == 2:
                raise RuntimeError("connection lost")
        return await real_run(graph, cypher, **params)

    monkeypatch.setattr(graphinator.maintenance_paging, "run_statement", crash_on_second_label_page)
    assert await graphinator.resume_stats_refresh() is True
    assert await graphinator.stats_refresh_task is False

    partial = await rows(stamped_dump, STORED_LABEL_STYLES)
    assert partial, "the first label's edges were committed"
    assert partial != await rows(stamped_dump, LIVE_LABEL_STYLES)
    assert await has_style_is_trusted(stamped_dump) is False


@pytest.mark.asyncio
async def test_a_new_dump_withdraws_the_marker_until_its_own_pass(stamped_dump: AsyncDriver) -> None:
    assert await graphinator.resume_stats_refresh() is True
    assert await graphinator.stats_refresh_task is True
    assert await has_style_is_trusted(stamped_dump) is True

    await rows(
        stamped_dump, "CREATE (:ExtractionCompletion {version: '20261201', signals: ['artists'], created_at: datetime('2026-12-02T00:00:00Z')})"
    )
    assert await has_style_is_trusted(stamped_dump) is False

    await graphinator.run_post_import_maintenance("20261201")
    assert await has_style_is_trusted(stamped_dump) is True


@pytest.mark.asyncio
async def test_computed_with_no_genre_differs_from_not_reached(stamped_dump: AsyncDriver, monkeypatch: pytest.MonkeyPatch) -> None:
    async def state(artist_id: str) -> dict[str, Any]:
        return await one(stamped_dump, PRIMARY_GENRE_STATE, id=artist_id)

    assert await state("A3") == {"genre": None, "computed": False}, "not reached: read it live"

    paused = count_artist_pages(monkeypatch, pause_at=2)
    assert await graphinator.resume_stats_refresh() is True
    await asyncio.wait_for(paused["reached"].wait(), 30)
    # Mid-sweep, a committed page is computed and a later one is not. Keys sort '194', 'A1', ...
    assert (await state("194")) == {"genre": "Pop", "computed": True}
    assert (await state("A3")) == {"genre": None, "computed": False}
    paused["release"].set()
    assert await graphinator.stats_refresh_task is True

    assert await state("A3") == {"genre": None, "computed": True}, "computed, no genre: no live read"
    assert await state("A1") == {"genre": "Jazz", "computed": True}


def dumped_release(release_id: str, sha256: str, version: str | None, *, title: str, artist: str, genre: str) -> dict[str, Any]:
    data: dict[str, Any] = {
        "id": release_id,
        "title": title,
        "sha256": sha256,
        "artists": [{"id": artist}],
        "genres": [genre],
        "formats": [],
    }
    if version is not None:
        data["dump_version"] = version
    return data


async def release_state(driver: AsyncDriver, release_id: str) -> dict[str, Any]:
    return await one(
        driver,
        """
        MATCH (r:Release {id: $id})
        OPTIONAL MATCH (r)-[e:BY|IS]->(t)
        WITH r, collect(type(e) + ':' + coalesce(t.id, t.name)) AS edges
        RETURN r.title AS title, r.sha256 AS sha256, r.dump_version AS dump_version, edges
        """,
        id=release_id,
    )


@pytest.mark.asyncio
async def test_an_older_copy_after_a_newer_one_leaves_the_newer_release(neo4j_driver: AsyncDriver) -> None:
    """E3: a dead-letter replay or held delivery from an older dump must not overwrite a newer one."""
    processor = Neo4jBatchProcessor(neo4j_driver)
    await import_releases(processor, pending("releases", dumped_release("7", "h-new", "20261201", title="New title", artist="2", genre="Jazz")))

    old = pending("releases", dumped_release("7", "h-old", "20261101", title="Old title", artist="1", genre="Rock"))
    await import_releases(processor, old)

    old.ack_callback.assert_awaited_once()
    old.nack_callback.assert_not_awaited()
    state = await release_state(neo4j_driver, "7")
    assert {key: state[key] for key in ("title", "sha256", "dump_version")} == {"title": "New title", "sha256": "h-new", "dump_version": "20261201"}
    assert sorted(state["edges"]) == ["BY:2", "IS:Jazz"]


@pytest.mark.asyncio
async def test_two_versions_in_one_batch_project_only_the_newer(neo4j_driver: AsyncDriver) -> None:
    """E4: the node and its edges both come from the newer copy, whichever was delivered last."""
    processor = Neo4jBatchProcessor(neo4j_driver)
    v1 = pending("releases", dumped_release("9", "h1", "20261101", title="v1", artist="1", genre="Rock"))
    v2 = pending("releases", dumped_release("9", "h2", "20261201", title="v2", artist="2", genre="Jazz"))
    await import_releases(processor, v2, v1)

    assert all(message.ack_callback.await_count == 1 and message.nack_callback.await_count == 0 for message in (v1, v2))
    state = await release_state(neo4j_driver, "9")
    assert (state["title"], state["sha256"], state["dump_version"]) == ("v2", "h2", "20261201")
    assert sorted(state["edges"]) == ["BY:2", "IS:Jazz"]

    # A later copy of v2 is skipped by the hash gate and the graph stays right.
    await import_releases(processor, pending("releases", dumped_release("9", "h2", "20261201", title="v2", artist="2", genre="Jazz")))
    assert sorted((await release_state(neo4j_driver, "9"))["edges"]) == ["BY:2", "IS:Jazz"]


@pytest.mark.asyncio
async def test_two_unversioned_copies_in_one_batch_project_the_last(neo4j_driver: AsyncDriver) -> None:
    processor = Neo4jBatchProcessor(neo4j_driver)
    await import_releases(
        processor,
        pending("releases", dumped_release("9", "h1", None, title="v1", artist="1", genre="Rock")),
        pending("releases", dumped_release("9", "h2", None, title="v2", artist="2", genre="Jazz")),
    )

    state = await release_state(neo4j_driver, "9")
    assert (state["title"], state["dump_version"]) == ("v2", None)
    assert sorted(state["edges"]) == ["BY:2", "IS:Jazz"]


@pytest.mark.asyncio
async def test_a_legacy_node_is_stamped_then_protected_from_an_older_copy(neo4j_driver: AsyncDriver) -> None:
    processor = Neo4jBatchProcessor(neo4j_driver)
    # Written before the producer stamped versions.
    await import_releases(processor, pending("releases", dumped_release("7", "h-new", None, title="New title", artist="2", genre="Jazz")))
    assert (await release_state(neo4j_driver, "7"))["dump_version"] is None

    # The same content from a versioned dump only stamps the node.
    await import_releases(processor, pending("releases", dumped_release("7", "h-new", "20261201", title="New title", artist="2", genre="Jazz")))
    assert (await release_state(neo4j_driver, "7"))["dump_version"] == "20261201"

    # Older copies, versioned or not, no longer win.
    await import_releases(
        processor,
        pending("releases", dumped_release("7", "h-old", "20261101", title="Old title", artist="1", genre="Rock")),
    )
    await import_releases(processor, pending("releases", dumped_release("7", "h-older", None, title="Older title", artist="1", genre="Rock")))
    state = await release_state(neo4j_driver, "7")
    assert (state["title"], state["sha256"], state["dump_version"]) == ("New title", "h-new", "20261201")
    assert sorted(state["edges"]) == ["BY:2", "IS:Jazz"]


@pytest.mark.asyncio
async def test_single_record_path_keeps_the_newer_release(neo4j_driver: AsyncDriver) -> None:
    await single_path(neo4j_driver, process_release, dumped_release("7", "h-new", "20261201", title="New title", artist="2", genre="Jazz"))
    await single_path(neo4j_driver, process_release, dumped_release("7", "h-old", "20261101", title="Old title", artist="1", genre="Rock"))

    state = await release_state(neo4j_driver, "7")
    assert (state["title"], state["sha256"], state["dump_version"]) == ("New title", "h-new", "20261201")
    assert sorted(state["edges"]) == ["BY:2", "IS:Jazz"]

    await single_path(neo4j_driver, process_release, dumped_release("7", "h-next", "20270101", title="Next title", artist="3", genre="Pop"))
    state = await release_state(neo4j_driver, "7")
    assert (state["title"], state["dump_version"]) == ("Next title", "20270101")
    assert sorted(state["edges"]) == ["BY:3", "IS:Pop"]


@pytest.mark.asyncio
@pytest.mark.parametrize(("data_type", "label"), [("artists", "Artist"), ("labels", "Label"), ("masters", "Master")])
async def test_older_entity_copies_do_not_overwrite_newer_ones(neo4j_driver: AsyncDriver, data_type: str, label: str) -> None:
    processor = Neo4jBatchProcessor(neo4j_driver)
    field = "title" if data_type == "masters" else "name"
    for sha256, version in (("h-new", "20261201"), ("h-old", "20261101")):
        await enqueue(processor, pending(data_type, {"id": "1", field: sha256, "sha256": sha256, "dump_version": version}))
        assert await processor.flush_queue(data_type) is True

    stored = await one(neo4j_driver, f"MATCH (n:{label} {{id: '1'}}) RETURN n.{field} AS value, n.dump_version AS dump_version")
    assert stored == {"value": "h-new", "dump_version": "20261201"}


async def relationship_edges(driver: AsyncDriver) -> set[tuple[str, str, str, str | None, bool | None]]:
    """Every artist and label relationship, with the MusicBrainz provenance it carries."""
    async with driver.session(database="neo4j") as session:
        result = await session.run(
            "MATCH (a)-[r:MEMBER_OF|ALIAS_OF|SUBLABEL_OF]->(b) "
            "RETURN a.id AS start, type(r) AS type, b.id AS end, r.source AS source, r.mb_created AS created"
        )
        return {(row["start"], row["type"], row["end"], row["source"], row["created"]) async for row in result}


async def write_one(driver: AsyncDriver, path: str, data_type: str, record: dict[str, Any]) -> None:
    """Deliver one record through the single-record or the batch write path."""
    if path == "single":
        process = {"artists": process_artist, "labels": process_label, "releases": process_release}[data_type]
        async with driver.session(database="neo4j") as session:
            await session.execute_write(process, record)
        return
    processor = Neo4jBatchProcessor(driver, BatchConfig(batch_size=1, flush_interval=1))
    message = pending(data_type, record)
    await enqueue(processor, message)
    await processor.flush_all()
    message.ack_callback.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
async def test_relationships_a_newer_record_no_longer_lists_are_withdrawn(neo4j_driver: AsyncDriver, path: str) -> None:
    """Members, groups, aliases, parent and sublabels go; MusicBrainz memberships stay."""
    artist = {"id": "3", "name": "Band", "sha256": "v1", "dump_version": "20260101"}
    label = {"id": "L", "name": "Label", "sha256": "v1", "dump_version": "20260101"}
    refs = lambda *ids: [{"id": reference} for reference in ids]  # noqa: E731
    await write_one(
        neo4j_driver,
        path,
        "artists",
        {**artist, "members": refs("10", "11", "12"), "groups": refs("20", "21"), "aliases": refs("30", "31")},
    )
    await write_one(neo4j_driver, path, "labels", {**label, "parentLabel": {"id": "P1"}, "sublabels": refs("S1", "S2")})
    async with neo4j_driver.session(database="neo4j") as session:
        # MusicBrainz confirms one membership Discogs wrote and creates one of its own.
        await session.run("MATCH (:Artist {id: '12'})-[r:MEMBER_OF]->() SET r.source = 'musicbrainz'")
        await session.run("MATCH (a:Artist {id: '3'}) CREATE (:Artist {id: '40'})-[:MEMBER_OF {source: 'musicbrainz', mb_created: true}]->(a)")

    newer = {"sha256": "v2", "dump_version": "20260201"}
    await write_one(
        neo4j_driver,
        path,
        "artists",
        {**artist, **newer, "members": refs("10", "40"), "groups": refs("20"), "aliases": refs("30")},
    )
    await write_one(neo4j_driver, path, "labels", {**label, **newer, "parentLabel": {"id": "P2"}, "sublabels": refs("S1")})

    assert await relationship_edges(neo4j_driver) == {
        ("10", "MEMBER_OF", "3", None, None),
        # Dropped by Discogs, still claimed by MusicBrainz, which may now delete it.
        ("12", "MEMBER_OF", "3", "musicbrainz", True),
        # Now asserted by Discogs too, so MusicBrainz may no longer delete it.
        ("40", "MEMBER_OF", "3", "musicbrainz", None),
        ("3", "MEMBER_OF", "20", None, None),
        ("30", "ALIAS_OF", "3", None, None),
        ("L", "SUBLABEL_OF", "P2", None, None),
        ("S1", "SUBLABEL_OF", "L", None, None),
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
async def test_integer_reference_ids_land_on_the_text_keyed_nodes(neo4j_driver: AsyncDriver, path: str) -> None:
    """The catalog contract's release fixture sends the label id as the integer 895: one Label node, not two."""
    stamp = {"dump_version": "20260101"}
    await write_one(neo4j_driver, path, "labels", {"id": "895", "name": "Real Label", "sha256": "l", **stamp})
    await write_one(neo4j_driver, path, "artists", {"id": "77", "name": "Real Artist", "sha256": "a", **stamp})
    await write_one(
        neo4j_driver,
        path,
        "releases",
        {
            "id": "5",
            "sha256": "r",
            **stamp,
            "labels": [{"id": 895, "name": "Real Label", "catno": "PB 41447"}],
            "artists": [{"id": 77, "name": "Real Artist"}],
        },
    )

    labels = await rows(neo4j_driver, "MATCH (l:Label) OPTIONAL MATCH (l)<-[:ON]-(r:Release) RETURN l.id AS id, count(r) AS releases")
    artists = await rows(neo4j_driver, "MATCH (a:Artist) OPTIONAL MATCH (a)<-[:BY]-(r:Release) RETURN a.id AS id, count(r) AS releases")
    assert labels == [{"id": "895", "releases": 1}]
    assert artists == [{"id": "77", "releases": 1}]


async def edge_properties(driver: AsyncDriver, rel_type: str) -> dict[tuple[str, str], dict[str, Any]]:
    """Every edge of ``rel_type`` as (start, end) -> its properties."""
    async with driver.session(database="neo4j") as session:
        result = await session.run(f"MATCH (a)-[r:{rel_type}]->(b) RETURN a.id AS start, b.id AS end, properties(r) AS props")
        return {(row["start"], row["end"]): row["props"] async for row in result}


_STAMP = {"dump_version": "20260101"}
_NEWER = {"dump_version": "20260201"}
_GROUP = {"id": "G", "name": "Group", "sha256": "g", **_STAMP}
_MEMBER = {"id": "M", "name": "Member", "sha256": "m", **_STAMP}


def _again(record: dict[str, Any], round_number: int = 2, **fields: Any) -> dict[str, Any]:
    """A changed copy of ``record`` from a newer dump."""
    return {**record, "sha256": f"{record['sha256']}{round_number}", **_NEWER, **fields}


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
@pytest.mark.parametrize("member_first", [False, True])
async def test_a_record_silent_about_a_list_keeps_the_other_ends_edge_in_either_order(
    neo4j_driver: AsyncDriver, path: str, member_first: bool
) -> None:
    """Group G lists member M; M's own record has no `groups` key. The edge survives, whichever arrives last."""
    group = {**_GROUP, "members": [{"id": "M"}]}
    for record in (_MEMBER, group) if member_first else (group, _MEMBER):
        await write_one(neo4j_driver, path, "artists", record)
    assert await edge_properties(neo4j_driver, "MEMBER_OF") == {("M", "G"): {"listed_by_group": True}}

    # Delivered again with changed hashes, in the other order.
    for record in (_again(group), _again(_MEMBER)) if member_first else (_again(_MEMBER), _again(group)):
        await write_one(neo4j_driver, path, "artists", record)
    assert await edge_properties(neo4j_driver, "MEMBER_OF") == {("M", "G"): {"listed_by_group": True}}


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
@pytest.mark.parametrize("member_first", [False, True])
async def test_a_membership_removed_at_both_ends_with_the_keys_missing_is_deleted(neo4j_driver: AsyncDriver, path: str, member_first: bool) -> None:
    both = {"members": [{"id": "M"}], "groups": [{"id": "G"}]}
    await write_one(neo4j_driver, path, "artists", {**_GROUP, "members": both["members"]})
    await write_one(neo4j_driver, path, "artists", {**_MEMBER, "groups": both["groups"]})
    assert await edge_properties(neo4j_driver, "MEMBER_OF") == {("M", "G"): {"listed_by_group": True, "listed_by_member": True}}

    # Removed on one end only: the edge stays on the other end's word.
    await write_one(neo4j_driver, path, "artists", _again(_GROUP))
    assert await edge_properties(neo4j_driver, "MEMBER_OF") == {("M", "G"): {"listed_by_member": True}}

    await write_one(neo4j_driver, path, "artists", {**_GROUP, "members": both["members"], "sha256": "g3", "dump_version": "20260301"})
    assert await edge_properties(neo4j_driver, "MEMBER_OF") == {("M", "G"): {"listed_by_member": True, "listed_by_group": True}}

    for record in (_MEMBER, _GROUP) if member_first else (_GROUP, _MEMBER):
        await write_one(neo4j_driver, path, "artists", _again(record, 4, dump_version="20260401"))
    assert await edge_properties(neo4j_driver, "MEMBER_OF") == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
@pytest.mark.parametrize("member_first", [False, True])
@pytest.mark.parametrize("listed", [True, False])
async def test_a_membership_written_before_the_flags_ends_right_once_both_ends_are_reprojected(
    neo4j_driver: AsyncDriver, path: str, member_first: bool, listed: bool
) -> None:
    """A version 1 edge carries no flags: it stays, flagged, if an end lists it, and goes if neither does."""
    async with neo4j_driver.session(database="neo4j") as session:
        await session.run("CREATE (:Artist {id: 'M'})-[:MEMBER_OF]->(:Artist {id: 'G'})")
    group = {**_GROUP, "members": [{"id": "M"}]} if listed else _GROUP
    for record in (_MEMBER, group) if member_first else (group, _MEMBER):
        await write_one(neo4j_driver, path, "artists", record)
    expected = {("M", "G"): {"listed_by_group": True}} if listed else {}
    assert await edge_properties(neo4j_driver, "MEMBER_OF") == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
async def test_a_membership_musicbrainz_asserts_is_never_deleted_here(neo4j_driver: AsyncDriver, path: str) -> None:
    await write_one(neo4j_driver, path, "artists", {**_GROUP, "members": [{"id": "M"}]})
    await write_one(neo4j_driver, path, "artists", {**_MEMBER, "groups": [{"id": "G"}]})
    async with neo4j_driver.session(database="neo4j") as session:
        await session.run("MATCH (:Artist {id: 'M'})-[r:MEMBER_OF]->(:Artist {id: 'G'}) SET r.source = 'musicbrainz'")

    await write_one(neo4j_driver, path, "artists", _again(_GROUP))
    # The member's record still lists it, so Discogs still asserts it.
    assert await edge_properties(neo4j_driver, "MEMBER_OF") == {("M", "G"): {"source": "musicbrainz", "listed_by_member": True}}

    await write_one(neo4j_driver, path, "artists", _again(_MEMBER, 3, dump_version="20260301"))
    assert await edge_properties(neo4j_driver, "MEMBER_OF") == {("M", "G"): {"source": "musicbrainz", "mb_created": True}}


@pytest.mark.asyncio
async def test_one_batch_holding_both_ends_keeps_the_edge_either_lists(neo4j_driver: AsyncDriver) -> None:
    processor = Neo4jBatchProcessor(neo4j_driver, BatchConfig(batch_size=10, flush_interval=1))
    messages = [pending("artists", {**_GROUP, "members": [{"id": "M"}]}), pending("artists", {**_MEMBER, "groups": []})]
    for message in messages:
        await enqueue(processor, message)
    assert await processor.flush_queue("artists") is True
    assert await edge_properties(neo4j_driver, "MEMBER_OF") == {("M", "G"): {"listed_by_group": True}}

    # Both ends in one later batch, now both silent: the edge goes.
    for record in (_again(_GROUP), _again(_MEMBER)):
        await enqueue(processor, pending("artists", record))
    assert await processor.flush_queue("artists") is True
    assert await edge_properties(neo4j_driver, "MEMBER_OF") == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
async def test_the_sublabel_hierarchy_follows_the_same_rule(neo4j_driver: AsyncDriver, path: str) -> None:
    parent = {"id": "P", "name": "Parent", "sha256": "p", **_STAMP}
    child = {"id": "C", "name": "Child", "sha256": "c", **_STAMP}
    await write_one(neo4j_driver, path, "labels", {**parent, "sublabels": [{"id": "C"}]})
    await write_one(neo4j_driver, path, "labels", child)
    assert await edge_properties(neo4j_driver, "SUBLABEL_OF") == {("C", "P"): {"listed_by_parent": True}}

    await write_one(neo4j_driver, path, "labels", _again(parent, 2))
    assert await edge_properties(neo4j_driver, "SUBLABEL_OF") == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
async def test_a_catalog_number_the_new_version_lacks_is_cleared(neo4j_driver: AsyncDriver, path: str) -> None:
    release = {"id": "5", "sha256": "r1", "dump_version": "20260101", "labels": [{"id": "L1", "name": "L", "catno": "CAT-001"}]}
    await write_one(neo4j_driver, path, "releases", release)
    assert await rows(neo4j_driver, "MATCH (r:Release {id: '5'}) RETURN r.catalog_number AS catno") == [{"catno": "CAT-001"}]

    await write_one(neo4j_driver, path, "releases", {**release, "sha256": "r2", "dump_version": "20260201", "labels": [{"id": "L1", "name": "L"}]})
    assert await rows(neo4j_driver, "MATCH (r:Release {id: '5'}) RETURN r.catalog_number AS catno") == [{"catno": None}]


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["single", "batch"])
async def test_nodes_an_older_version_wrote_under_an_integer_id_lose_their_edges_and_are_collected(
    neo4j_driver: AsyncDriver, path: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Version 1 left an integer-keyed stub beside the real node: re-projecting the records detaches it and the cleanup deletes it."""
    await rows(
        neo4j_driver,
        """
        CREATE (r:Release {id: '5', sha256: 'old', projection_version: 1})-[:ON]->(:Label {id: 895}),
               (r)-[:BY]->(:Artist {id: 77}),
               (:Label {id: '895', name: 'Real Label', sha256: 'l', projection_version: 1}),
               (:Artist {id: '77', name: 'Real Artist', sha256: 'a', projection_version: 1}),
               (:Artist {id: 'G', sha256: 'g', projection_version: 1})-[:MEMBER_OF]->(:Artist {id: 10})
        """,
    )
    await write_one(
        neo4j_driver,
        path,
        "releases",
        {"id": "5", "sha256": "new", "labels": [{"id": 895}], "artists": [{"id": 77}], **_NEWER},
    )
    await write_one(neo4j_driver, path, "artists", {"id": "G", "sha256": "g2", **_NEWER})
    monkeypatch.setattr(graphinator, "graph", neo4j_driver)
    for data_type in ("labels", "artists"):
        assert await graphinator.cleanup_stub_nodes(data_type) is True

    assert await rows(neo4j_driver, "MATCH (n:Label|Artist) RETURN n.id AS id ORDER BY toString(n.id)") == [{"id": "77"}, {"id": "895"}, {"id": "G"}]
    assert await rows(neo4j_driver, "MATCH (:Release {id: '5'})-[r:ON|BY]->(n) RETURN type(r) AS type, n.id AS id ORDER BY type") == [
        {"type": "BY", "id": "77"},
        {"type": "ON", "id": "895"},
    ]
