"""Per-entity Neo4j projections, written in batches.

Queueing, flush scheduling, retry accounting, and acknowledgements are supplied by
:mod:`common.batch`; this module owns the sink's record selection, Cypher, and
parameter construction inside a supplied transaction boundary.

The ``write_*`` functions are the only place a record becomes rows and Cypher. The batch
projector calls them with a batch and :mod:`graphinator.entity_projection` (the
``NEO4J_BATCH_MODE=false`` path) with one record, so both paths write the same graph.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import structlog
from common.batch import BatchItemResult
from common.delivery import Settlement

from graphinator.company_projection import (
    COMPANY_SOURCE,
    MERGE_COMPANY_CYPHER,
    PRUNE_CREDITED_TO_CYPHER,
    credit_prune_record,
    credited_to_rows,
    release_country,
    resolve_companies_block,
)
from graphinator.master_reference import usable_master_id
from graphinator.media_projection import (
    MEDIA_SOURCE,
    MERGE_MEDIA_CYPHER,
    PRUNE_ISSUED_ON_CYPHER,
    issued_on_rows,
    media_families,
    prune_record,
    resolve_media_block,
)
from graphinator.person_credits import PRUNE_CREDITED_ON_CYPHER, credited_on_prune_record, person_credit_rows
from graphinator.record_version import (
    DUMP_VERSION_FIELD,
    PROJECTION_VERSION,
    STORED_STATE_COLUMNS,
    Decision,
    count_unversioned_skips,
    decide,
    has_invalid_dump_version,
    has_missing_hash,
    latest_per_id,
    record_dump_version,
    record_hash,
    seen_cypher,
    seen_rows,
    stamp_cypher,
)
from graphinator.reference_id import reference_id, reference_ids
from graphinator.reference_name import reference_name
from graphinator.relationship_projection import artist_prunes, label_prunes


if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from graphinator.batch_processor import PendingMessage


logger = structlog.get_logger(__name__)

_MERGE_GENRES_CYPHER = """
UNWIND $names AS name
MERGE (:Genre {name: name})
"""

_MERGE_STYLES_CYPHER = """
UNWIND $names AS name
MERGE (:Style {name: name})
"""


def _distinct_values(rows: list[dict[str, Any]], key: str) -> list[Any]:
    """Return the distinct ``key`` values of ``rows`` in first-seen order."""
    return list(dict.fromkeys(row[key] for row in rows))


def _distinct_pairs(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return ``{genre, style}`` rows with repeats removed, in first-seen order."""
    return list({(row["genre"], row["style"]): row for row in rows}.values())


# Delete the BY, ON, DERIVED_FROM and IS (to Genre, to Style) edges a release's NEW
# version no longer asserts, in one statement with one seek and one expansion per
# release. They were five statements, each seeking every release again. Each edge type
# keeps its own keep-list and target label, so what is deleted is exactly what the
# separate prunes deleted. The source-scoped ISSUED_ON and CREDITED_TO prunes and the
# incoming CREDITED_ON prune keep their own statements: they are shared with the
# single-record path and scoped differently.
PRUNE_RELEASE_EDGES_CYPHER = """
UNWIND $records AS record
MATCH (:Release {id: record.key})-[rel:BY|ON|DERIVED_FROM|IS]->(t)
WHERE (type(rel) = 'BY' AND t:Artist AND NOT t.id IN record.artists)
   OR (type(rel) = 'ON' AND t:Label AND NOT t.id IN record.labels)
   OR (type(rel) = 'DERIVED_FROM' AND t:Master AND NOT t.id IN record.masters)
   OR (type(rel) = 'IS' AND t:Genre AND NOT t.name IN record.genres)
   OR (type(rel) = 'IS' AND t:Style AND NOT t.name IN record.styles)
DELETE rel
"""


def has_usable_id(data_type: str, record: dict[str, Any]) -> bool:
    """Whether ``record`` carries an id both write paths may MERGE on.

    A master's id goes through :func:`usable_master_id`, so the Discogs "no master"
    sentinel ``"0"`` is dead-lettered instead of becoming one fake shared Master node.
    """
    if data_type == "masters":
        return usable_master_id(record.get("id")) is not None
    return bool(record.get("id"))


def _release_prune_record(release: dict[str, Any]) -> dict[str, Any]:
    """Return the PRUNE_RELEASE_EDGES_CYPHER keep-lists for one release."""
    master = usable_master_id(release.get("master_id"))
    return {
        "key": release["id"],
        "artists": reference_ids(release.get("artists")),
        "labels": reference_ids(release.get("labels")),
        "masters": [] if master is None else [master],
        "genres": [g for g in (release.get("genres") or []) if g],
        "styles": [st for st in (release.get("styles") or []) if st],
    }


async def prune_stale_edges(
    tx: Any,
    label: str,
    records: list[dict[str, Any]],
    *,
    rel_type: str,
    target_label: str,
    target_key: str,
    desired: Callable[[dict[str, Any]], list[Any]],
    outgoing: bool = True,
) -> None:
    """Delete this record's managed edges that its NEW version no longer asserts.

    Relationship writes are MERGE-only and therefore purely additive, but the
    underlying Discogs records are mutable: a release retagged from Rock to Jazz
    gets a new sha256, passes the hash gate, MERGEs the Jazz edge — and keeps the
    Rock one forever. compute_genre_style_stats then counts those stale edges
    (``MATCH (g)<-[:IS]-(r:Release) RETURN count(DISTINCT r)``), so Genre/Style/Label
    release_count/artist_count are permanently over-stated and explore endpoints
    list the release under a genre it no longer has.

    Only edges of ``rel_type`` to ``target_label``, and only for the records in this
    batch, are considered — an entity that is not being reprocessed is untouched.
    Records whose new version asserts NO edges of the type are included too: that is
    precisely the "all associations removed" case.
    """
    prune_data = [{"key": record["id"], "keep": desired(record)} for record in records]
    if not prune_data:
        return

    arrow = f"-[rel:{rel_type}]->" if outgoing else f"<-[rel:{rel_type}]-"
    await tx.run(
        f"""
        UNWIND $records AS record
        MATCH (n:{label} {{id: record.key}}){arrow}(t:{target_label})
        WHERE NOT t.{target_key} IN record.keep
        DELETE rel
        """,
        records=prune_data,
    )


async def write_artists(tx: Any, artists: list[dict[str, Any]]) -> None:
    """Write artist records the version gate let through, inside the caller's transaction.

    Both write paths call this: the batch projector with a batch, the single-record path
    with one record, so a record gives the same graph whichever path wrote it. Each record
    carries its normalized ``dump_version``.
    """
    if not artists:
        return
    # Create/update all artist nodes
    await tx.run(
        """
        UNWIND $artists AS artist
        MERGE (a:Artist {id: artist.id})
        SET a.name = artist.name,
            a.sha256 = artist.sha256,
            a.dump_version = artist.dump_version,
            a.projection_version = $projection_version,
            a.resource_url = 'https://api.discogs.com/artists/' + artist.id,
            a.releases_url = 'https://api.discogs.com/artists/' + artist.id + '/releases'
        """,
        artists=artists,
        projection_version=PROJECTION_VERSION,
    )

    # Withdraw what the new versions no longer list, before any merge below.
    for cypher, records in artist_prunes(artists):
        await tx.run(cypher, records=records)

    # Process all member relationships
    members_data = []
    for artist in artists:
        if artist.get("members"):
            for member in artist["members"]:
                if (ref_id := reference_id(member)) is not None:
                    members_data.append(
                        {
                            "artist_id": artist["id"],
                            "member_id": ref_id,
                        }
                    )
    if members_data:
        await tx.run(
            """
            UNWIND $members AS rel
            MATCH (a:Artist {id: rel.artist_id})
            MERGE (m:Artist {id: rel.member_id})
            MERGE (m)-[r:MEMBER_OF]->(a)
            SET r.listed_by_group = true
            REMOVE r.mb_created
            """,
            members=members_data,
        )

    # Process all group relationships
    groups_data = []
    for artist in artists:
        if artist.get("groups"):
            for group in artist["groups"]:
                if (ref_id := reference_id(group)) is not None:
                    groups_data.append(
                        {
                            "artist_id": artist["id"],
                            "group_id": ref_id,
                        }
                    )
    if groups_data:
        await tx.run(
            """
            UNWIND $groups AS rel
            MATCH (a:Artist {id: rel.artist_id})
            MERGE (g:Artist {id: rel.group_id})
            MERGE (a)-[r:MEMBER_OF]->(g)
            SET r.listed_by_member = true
            REMOVE r.mb_created
            """,
            groups=groups_data,
        )

    # Process all alias relationships
    aliases_data = []
    for artist in artists:
        if artist.get("aliases"):
            for alias in artist["aliases"]:
                if (ref_id := reference_id(alias)) is not None:
                    aliases_data.append(
                        {
                            "artist_id": artist["id"],
                            "alias_id": ref_id,
                        }
                    )
    if aliases_data:
        await tx.run(
            """
            UNWIND $aliases AS rel
            MATCH (a:Artist {id: rel.artist_id})
            MERGE (al:Artist {id: rel.alias_id})
            MERGE (al)-[:ALIAS_OF]->(a)
            """,
            aliases=aliases_data,
        )


async def write_labels(tx: Any, labels: list[dict[str, Any]]) -> None:
    """Write label records the version gate let through, inside the caller's transaction.

    Both write paths call this: the batch projector with a batch, the single-record path
    with one record, so a record gives the same graph whichever path wrote it. Each record
    carries its normalized ``dump_version``.
    """
    if not labels:
        return
    # Create/update all label nodes
    await tx.run(
        """
        UNWIND $labels AS label
        MERGE (l:Label {id: label.id})
        SET l.name = label.name,
            l.sha256 = label.sha256,
            l.dump_version = label.dump_version,
            l.projection_version = $projection_version
        """,
        labels=labels,
        projection_version=PROJECTION_VERSION,
    )

    # Withdraw what the new versions no longer list, before any merge below.
    for cypher, records in label_prunes(labels):
        await tx.run(cypher, records=records)

    # Process parent label relationships
    parent_data = []
    for label in labels:
        parent = label.get("parentLabel")
        if (parent_id := reference_id(parent)) is not None:
            parent_data.append(
                {
                    "label_id": label["id"],
                    "parent_id": parent_id,
                }
            )
    if parent_data:
        await tx.run(
            """
            UNWIND $parents AS rel
            MATCH (l:Label {id: rel.label_id})
            MERGE (p:Label {id: rel.parent_id})
            MERGE (l)-[r:SUBLABEL_OF]->(p)
            SET r.listed_by_child = true
            """,
            parents=parent_data,
        )

    # Process sublabel relationships
    sublabel_data = []
    for label in labels:
        if label.get("sublabels"):
            for sublabel in label["sublabels"]:
                if (ref_id := reference_id(sublabel)) is not None:
                    sublabel_data.append(
                        {
                            "label_id": label["id"],
                            "sublabel_id": ref_id,
                        }
                    )
    if sublabel_data:
        await tx.run(
            """
            UNWIND $sublabels AS rel
            MATCH (l:Label {id: rel.label_id})
            MERGE (s:Label {id: rel.sublabel_id})
            MERGE (s)-[r:SUBLABEL_OF]->(l)
            SET r.listed_by_parent = true
            """,
            sublabels=sublabel_data,
        )


async def write_masters(tx: Any, masters: list[dict[str, Any]]) -> None:
    """Write master records the version gate let through, inside the caller's transaction.

    Both write paths call this: the batch projector with a batch, the single-record path
    with one record, so a record gives the same graph whichever path wrote it. Each record
    carries its normalized ``dump_version``.
    """
    if not masters:
        return
    # Create/update all master nodes
    await tx.run(
        """
        UNWIND $masters AS master
        MERGE (m:Master {id: master.id})
        SET m.title = master.title,
            m.year = master.year,
            m.sha256 = master.sha256,
            m.dump_version = master.dump_version,
            m.projection_version = $projection_version
        """,
        masters=masters,
        projection_version=PROJECTION_VERSION,
    )

    # Prune managed edges the NEW version of each record no longer asserts.
    # MERGE-only writes are additive, so without this a master retagged from
    # Rock to Jazz keeps both edges forever and inflates every aggregate
    # count computed off them.
    await prune_stale_edges(
        tx,
        "Master",
        masters,
        rel_type="BY",
        target_label="Artist",
        target_key="id",
        desired=lambda m: reference_ids(m.get("artists")),
    )
    await prune_stale_edges(
        tx,
        "Master",
        masters,
        rel_type="IS",
        target_label="Genre",
        target_key="name",
        desired=lambda m: [g for g in (m.get("genres") or []) if g],
    )
    await prune_stale_edges(
        tx,
        "Master",
        masters,
        rel_type="IS",
        target_label="Style",
        target_key="name",
        desired=lambda m: [st for st in (m.get("styles") or []) if st],
    )

    # Process artist relationships
    artist_data = []
    for master in masters:
        if master.get("artists"):
            for artist in master["artists"]:
                if (ref_id := reference_id(artist)) is not None:
                    artist_data.append(
                        {
                            "master_id": master["id"],
                            "artist_id": ref_id,
                        }
                    )
    if artist_data:
        await tx.run(
            """
            UNWIND $artists AS rel
            MATCH (m:Master {id: rel.master_id})
            MERGE (a:Artist {id: rel.artist_id})
            MERGE (m)-[:BY]->(a)
            """,
            artists=artist_data,
        )

    # Process genre relationships
    genre_data = []
    for master in masters:
        if master.get("genres"):
            for genre in master["genres"]:
                if genre:
                    genre_data.append(
                        {
                            "master_id": master["id"],
                            "genre": genre,
                        }
                    )
    if genre_data:
        # Merge each distinct Genre once per batch, then only MATCH it per row: the same few
        # names repeat across every record of a batch.
        await tx.run(_MERGE_GENRES_CYPHER, names=_distinct_values(genre_data, "genre"))
        await tx.run(
            """
            UNWIND $genres AS rel
            MATCH (m:Master {id: rel.master_id})
            MATCH (g:Genre {name: rel.genre})
            MERGE (m)-[:IS]->(g)
            """,
            genres=genre_data,
        )

    # Process style relationships
    style_data = []
    for master in masters:
        if master.get("styles"):
            for style in master["styles"]:
                if style:
                    style_data.append(
                        {
                            "master_id": master["id"],
                            "style": style,
                        }
                    )
    if style_data:
        # Merge each distinct Style once per batch, then only MATCH it per row: the same few
        # names repeat across every record of a batch.
        await tx.run(_MERGE_STYLES_CYPHER, names=_distinct_values(style_data, "style"))
        await tx.run(
            """
            UNWIND $styles AS rel
            MATCH (m:Master {id: rel.master_id})
            MATCH (s:Style {name: rel.style})
            MERGE (m)-[:IS]->(s)
            """,
            styles=style_data,
        )

    # Connect styles to genres. PART_OF asserts a style belongs to a genre,
    # which is only unambiguous when the record carries a single genre — a
    # multi-genre record cartesian-linking every style to every genre would
    # create false Style-[:PART_OF]->Genre edges.
    genre_style_data = []
    for master in masters:
        genres = master.get("genres", [])
        styles = master.get("styles", [])
        if len(genres) == 1 and genres[0]:
            genre = genres[0]
            for style in styles:
                if style:
                    genre_style_data.append(
                        {
                            "genre": genre,
                            "style": style,
                        }
                    )
    if genre_style_data:
        # The same few (genre, style) pairs repeat across a batch; merge each once.
        genre_style_data = _distinct_pairs(genre_style_data)
        await tx.run(
            """
            UNWIND $pairs AS pair
            MERGE (g:Genre {name: pair.genre})
            MERGE (s:Style {name: pair.style})
            MERGE (s)-[:PART_OF]->(g)
            """,
            pairs=genre_style_data,
        )


def prepare_release(release: dict[str, Any]) -> dict[str, Any]:
    """Return a copy of ``release`` with the derived fields :func:`write_releases` writes.

    The caller's dict is not mutated, so a delivery re-enqueued after a Neo4j failure is
    written from the record as received.
    """
    # `format_names` stays the deprecated raw-name alias for one minor version.
    prepared = {
        **release,
        "format_names": [f["name"] for f in release.get("formats", []) if isinstance(f, dict) and "name" in f],
    }
    # Canonical media projection (ADR 0007). The rows drive the Medium/MediaFamily nodes
    # and ISSUED_ON edges, and are computed once per release so the write is a flat UNWIND.
    media_block = resolve_media_block(release)
    prepared["media_families"] = media_families(media_block)
    prepared["media_rows"] = issued_on_rows(release["id"], media_block)
    # Canonical companies projection (ADR 0011), computed once per release so the writes
    # are flat UNWINDs. `company_rows` is None — not an empty list — for a record carrying
    # no canonical block, which is the difference between "this release has no company
    # credits" and "this record is silent about them"; only the former is pruned.
    companies_block = resolve_companies_block(release)
    prepared["company_rows"] = None if companies_block is None else credited_to_rows(release["id"], companies_block)
    # `country` is the release's country as received (ADR 0011), normalized so a blank
    # value removes the property rather than storing "".
    prepared["country"] = release_country(release)
    # Per-release metadata bag. The cypher uses `SET r += release.metadata`: a key holding
    # None removes the property (in Neo4j a null value deletes it), and a key left out of the
    # bag leaves whatever another writer set. `catalog_number` is owned by this service, so it
    # is always present. Future per-release fields add a key here.
    raw_labels = release.get("labels") or []
    first_label = raw_labels[0] if isinstance(raw_labels, list) and raw_labels else {}
    catno = first_label.get("catno") if isinstance(first_label, dict) else None
    # A release whose new version has no catalog number writes None, which removes the
    # property this service owns instead of keeping the number Discogs withdrew.
    release_metadata: dict[str, Any] = {"catalog_number": catno or None}
    prepared["metadata"] = release_metadata
    return prepared


async def write_releases(tx: Any, records: list[dict[str, Any]]) -> None:
    """Write release records the version gate let through, inside the caller's transaction.

    Both write paths call this: the batch projector with a batch, the single-record path
    with one record, so a record gives the same graph whichever path wrote it. Each record
    carries its normalized ``dump_version``.
    """
    if not records:
        return
    releases = [prepare_release(record) for record in records]
    # Create/update all release nodes. `r += release.metadata`
    # merges the per-release metadata bag (catalog_number today,
    # potentially more fields tomorrow). Only keys present in the
    # bag are written — absent keys don't wipe existing values
    # that the per-user sync pipeline may have set; a None value clears one.
    await tx.run(
        """
        UNWIND $releases AS release
        MERGE (r:Release {id: release.id})
        SET r.title = release.title,
            r.year = release.year,
            r.country = release.country,
            r.formats = release.format_names,
            r.media_families = release.media_families,
            r.sha256 = release.sha256,
            r.dump_version = release.dump_version,
            r.projection_version = $projection_version,
            r += release.metadata
        """,
        releases=releases,
        projection_version=PROJECTION_VERSION,
    )

    # Prune managed edges the NEW version of each record no longer asserts.
    # MERGE-only writes never remove a dropped association, so a release corrected from genres=["Rock"] to
    # genres=["Jazz"] kept (r)-[:IS]->(Rock) forever — permanently inflating
    # Rock.release_count and listing the release under a genre it no longer
    # has.
    await tx.run(
        PRUNE_RELEASE_EDGES_CYPHER,
        records=[_release_prune_record(release) for release in releases],
    )

    # Process artist relationships (Release)-[:BY]->(Artist)
    artist_data = []
    for release in releases:
        if release.get("artists"):
            for artist in release["artists"]:
                if (ref_id := reference_id(artist)) is not None:
                    artist_data.append(
                        {
                            "release_id": release["id"],
                            "artist_id": ref_id,
                            "artist_name": reference_name(artist),
                        }
                    )
    if artist_data:
        await tx.run(
            """
            UNWIND $artists AS rel
            MATCH (r:Release {id: rel.release_id})
            MERGE (a:Artist {id: rel.artist_id})
            ON CREATE SET a.name = rel.artist_name
            ON MATCH SET a.name = coalesce(a.name, rel.artist_name)
            MERGE (r)-[:BY]->(a)
            """,
            artists=artist_data,
        )

    # Process label relationships (Release)-[:ON]->(Label)
    label_data = []
    for release in releases:
        if release.get("labels"):
            for label in release["labels"]:
                if (ref_id := reference_id(label)) is not None:
                    label_data.append(
                        {
                            "release_id": release["id"],
                            "label_id": ref_id,
                            "label_name": reference_name(label),
                        }
                    )
    if label_data:
        await tx.run(
            """
            UNWIND $labels AS rel
            MATCH (r:Release {id: rel.release_id})
            MERGE (l:Label {id: rel.label_id})
            ON CREATE SET l.name = rel.label_name
            ON MATCH SET l.name = coalesce(l.name, rel.label_name)
            MERGE (r)-[:ON]->(l)
            """,
            labels=label_data,
        )

    # Process master relationships (Release)-[:DERIVED_FROM]->(Master)
    master_data = []
    for release in releases:
        master_id = usable_master_id(release.get("master_id"))
        if master_id is not None:
            master_data.append(
                {
                    "release_id": release["id"],
                    "master_id": master_id,
                }
            )
    if master_data:
        await tx.run(
            """
            UNWIND $masters AS rel
            MATCH (r:Release {id: rel.release_id})
            MERGE (m:Master {id: rel.master_id})
            MERGE (r)-[:DERIVED_FROM]->(m)
            """,
            masters=master_data,
        )

    # Process genre relationships
    genre_data = []
    for release in releases:
        if release.get("genres"):
            for genre in release["genres"]:
                if genre:
                    genre_data.append(
                        {
                            "release_id": release["id"],
                            "genre": genre,
                        }
                    )
    if genre_data:
        # Merge each distinct Genre once per batch, then only MATCH it per row: the same few
        # names repeat across every record of a batch.
        await tx.run(_MERGE_GENRES_CYPHER, names=_distinct_values(genre_data, "genre"))
        await tx.run(
            """
            UNWIND $genres AS rel
            MATCH (r:Release {id: rel.release_id})
            MATCH (g:Genre {name: rel.genre})
            MERGE (r)-[:IS]->(g)
            """,
            genres=genre_data,
        )

    # Process style relationships
    style_data = []
    for release in releases:
        if release.get("styles"):
            for style in release["styles"]:
                if style:
                    style_data.append(
                        {
                            "release_id": release["id"],
                            "style": style,
                        }
                    )
    if style_data:
        # Merge each distinct Style once per batch, then only MATCH it per row: the same few
        # names repeat across every record of a batch.
        await tx.run(_MERGE_STYLES_CYPHER, names=_distinct_values(style_data, "style"))
        await tx.run(
            """
            UNWIND $styles AS rel
            MATCH (r:Release {id: rel.release_id})
            MATCH (s:Style {name: rel.style})
            MERGE (r)-[:IS]->(s)
            """,
            styles=style_data,
        )

    # Connect styles to genres. PART_OF asserts a style belongs to a genre,
    # which is only unambiguous when the record carries a single genre — a
    # multi-genre record cartesian-linking every style to every genre would
    # create false Style-[:PART_OF]->Genre edges.
    genre_style_data = []
    for release in releases:
        genres = release.get("genres", [])
        styles = release.get("styles", [])
        if len(genres) == 1 and genres[0]:
            genre = genres[0]
            for style in styles:
                if style:
                    genre_style_data.append(
                        {
                            "genre": genre,
                            "style": style,
                        }
                    )
    if genre_style_data:
        # The same few (genre, style) pairs repeat across a batch; merge each once.
        genre_style_data = _distinct_pairs(genre_style_data)
        await tx.run(
            """
            UNWIND $pairs AS pair
            MERGE (g:Genre {name: pair.genre})
            MERGE (s:Style {name: pair.style})
            MERGE (s)-[:PART_OF]->(g)
            """,
            pairs=genre_style_data,
        )

    # Project the canonical media block onto Medium/MediaFamily nodes and
    # ISSUED_ON edges (ADR 0007), with the same statements the single-record
    # path runs. ISSUED_ON carries a `source`, so its prune is scoped to this
    # provider's edges and cannot use prune_stale_edges; it runs for every
    # release in the batch, including those asserting no media — the empty
    # keep-list is the "all media removed" case.
    await tx.run(
        PRUNE_ISSUED_ON_CYPHER,
        records=[prune_record(release["id"], release["media_rows"]) for release in releases],
        source=MEDIA_SOURCE,
    )
    media_rows = [row for release in releases for row in release["media_rows"]]
    if media_rows:
        await tx.run(MERGE_MEDIA_CYPHER, rows=media_rows, source=MEDIA_SOURCE)

    # Project the canonical companies block onto Company nodes and CREDITED_TO
    # edges (ADR 0011), with the same statements the single-record path runs.
    # CREDITED_TO carries a `source`, so its prune is scoped to this provider's
    # edges and cannot use prune_stale_edges. Only releases that carry a
    # canonical block take part: one asserting an EMPTY block is pruned with an
    # empty keep-list — the "every company credit was removed" case — while one
    # carrying no block at all is left alone.
    company_releases = [release for release in releases if release["company_rows"] is not None]
    if company_releases:
        await tx.run(
            PRUNE_CREDITED_TO_CYPHER,
            records=[credit_prune_record(release["id"], release["company_rows"]) for release in company_releases],
            source=COMPANY_SOURCE,
        )
        company_rows = [row for release in company_releases for row in release["company_rows"]]
        if company_rows:
            await tx.run(MERGE_COMPANY_CYPHER, companies=company_rows, source=COMPANY_SOURCE)

    # Process credits (extraartists) — Person nodes and CREDITED_ON relationships.
    # Prune first, for every reprocessed release — including one that now asserts
    # no credits (the empty keep-list is the "every credit removed" case) — so a
    # credit Discogs dropped stops counting towards the person's credit_count.
    release_credit_rows = [(release["id"], person_credit_rows(release["id"], release.get("extraartists"))) for release in releases]
    await tx.run(
        PRUNE_CREDITED_ON_CYPHER,
        records=[credited_on_prune_record(release_id, rows) for release_id, rows in release_credit_rows],
    )
    credit_data = [row for _, rows in release_credit_rows for row in rows]
    artist_credit_data = [{"name": row["name"], "artist_id": row["artist_id"]} for row in credit_data if row.get("artist_id")]
    if credit_data:
        await tx.run(
            """
            UNWIND $credits AS credit
            MATCH (r:Release {id: credit.release_id})
            MERGE (p:Person {name: credit.name})
            MERGE (p)-[c:CREDITED_ON {role: credit.role}]->(r)
            SET c.category = credit.category
            """,
            credits=credit_data,
        )
    if artist_credit_data:
        await tx.run(
            """
            UNWIND $credits AS credit
            MATCH (p:Person {name: credit.name})
            MATCH (a:Artist {id: credit.artist_id})
            MERGE (p)-[:SAME_AS]->(a)
            """,
            credits=artist_credit_data,
        )


class Neo4jBatchProjector:
    """Build and execute entity-specific writes within processor-owned batches."""

    def __init__(self, driver: Any, projection_logger: Any = logger) -> None:
        self.driver = driver
        self.logger = projection_logger

    async def write(self, key: str, payloads: Sequence[PendingMessage]) -> Sequence[BatchItemResult]:
        """Implement the shared sink while keeping Neo4j policy local."""
        messages = list(payloads)
        processors = {
            "artists": self._process_artists_batch,
            "labels": self._process_labels_batch,
            "masters": self._process_masters_batch,
            "releases": self._process_releases_batch,
        }
        try:
            processor = processors[key]
        except KeyError:
            raise ValueError(f"unsupported Discogs graph batch key: {key}") from None
        rejected = await processor(messages)
        return [
            BatchItemResult(Settlement.REJECT, "failed") if index in rejected else BatchItemResult(Settlement.ACK, "processed")
            for index in range(len(messages))
        ]

    def _rejects(self, data: dict[str, Any], *, has_id: bool) -> bool:
        """Whether a record is invalid input to dead-letter: no id, a malformed dump_version, or no sha256."""
        if not has_id:
            self.logger.warning(
                "⚠️ Message missing required 'id' field, will nack",
                data_keys=list(data.keys()),
            )
            return True
        if has_invalid_dump_version(data):
            self.logger.warning(
                "⚠️ Message carries a malformed dump_version, will nack",
                record_id=str(data.get("id")),
            )
            return True
        if has_missing_hash(data):
            self.logger.warning(
                "⚠️ Message missing required 'sha256' field, will nack",
                record_id=str(data.get("id")),
            )
            return True
        return False

    async def _select_writes(
        self, session: Any, label: str, records: list[dict[str, Any]]
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
        """Pick the copies that may write the graph, and the unchanged nodes to stamp.

        Keeps one copy per id (the newest version, then the last delivered), then
        compares each against the hash, dump version and projection version the
        graph holds. A copy older than the newest dump that confirmed the node is
        skipped and acknowledged: a newer one already wrote or confirmed it. A changed
        copy with no dump_version is skipped too when the node is versioned, and counted
        and logged as a warning (a batch retried after a failed write counts its held-back
        copies again). A node an older projection wrote is re-projected even when its
        content is unchanged. Returns ``(to_write, to_stamp, seen)``, where ``seen`` is
        every kept versioned record, skipped or not; each record to write carries its
        normalized ``dump_version``.
        """
        kept, superseded = latest_per_id(records, lambda record: record)
        if superseded:
            self.logger.debug("🔄 Dropped superseded copies within a batch", label=label, superseded=len(superseded))
        stored: dict[str, tuple[str | None, str | None, Any]] = {}
        result = await session.run(
            f"UNWIND $ids AS id OPTIONAL MATCH (n:{label} {{id: id}}) RETURN id, {STORED_STATE_COLUMNS}",
            ids=[record["id"] for record in kept],
        )
        async for row in result:
            stored[str(row["id"])] = (row["hash"], row.get("version"), row.get("projection"))
        to_write: list[dict[str, Any]] = []
        to_stamp: list[dict[str, Any]] = []
        stale = 0
        unversioned = 0
        reprojected = 0
        for record in kept:
            stored_hash, stored_version, stored_projection = stored.get(str(record["id"]), (None, None, None))
            version = record_dump_version(record)
            decision = decide(stored_hash, stored_version, record_hash(record), version, stored_projection=stored_projection)
            if decision is Decision.WRITE:
                to_write.append({**record, DUMP_VERSION_FIELD: version})
                if stored_hash == record_hash(record):
                    reprojected += 1
            elif decision is Decision.STAMP:
                to_stamp.append({"id": record["id"], DUMP_VERSION_FIELD: version})
            elif decision is Decision.UNVERSIONED:
                unversioned += 1
            elif stored_version is not None and (version is None or version < stored_version):
                stale += 1
        if stale:
            self.logger.info("⏭️ Skipped copies older than the graph's version", label=label, skipped=stale)
        if unversioned:
            self.logger.warning(
                "⚠️ Skipped changed records that carry no dump_version: the graph holds a versioned copy and nothing proves these are newer. Is the producer stamping dump_version?",
                label=label,
                skipped=unversioned,
                total=count_unversioned_skips(label, unversioned),
            )
        if reprojected:
            self.logger.info(
                "♻️ Re-projecting unchanged records an older projection wrote",
                label=label,
                reprojected=reprojected,
                projection_version=PROJECTION_VERSION,
            )
        return to_write, to_stamp, seen_rows(kept)

    @staticmethod
    async def _mark_seen(tx: Any, label: str, rows: list[dict[str, Any]]) -> None:
        """Record the dump every delivered record came from, including the ones the gate skipped."""
        if rows:
            await tx.run(seen_cypher(label), rows=rows)

    @staticmethod
    async def _stamp_versions(tx: Any, label: str, rows: list[dict[str, Any]]) -> None:
        """Record the dump version unchanged, unversioned nodes are current for."""
        if rows:
            await tx.run(stamp_cypher(label), rows=rows)

    async def _process_artists_batch(self, messages: list[PendingMessage]) -> set[int]:
        """Process a batch of artist records.

        The version gate reads in the session and the write runs in a separate transaction, so the
        two are not atomic; see the comment at the read for what keeps them consistent.
        Returns indices of messages that should be nacked (e.g. missing 'id').
        """
        nack_indices: set[int] = set()
        all_artists = []
        for i, msg in enumerate(messages):
            if self._rejects(msg.data, has_id=has_usable_id("artists", msg.data)):
                nack_indices.add(i)
                continue
            all_artists.append(msg.data)

        if not all_artists:
            return nack_indices

        # The gate read (auto-commit) and the write (execute_write) are separate transactions, so a
        # record can change between them. Within this process the engine's per-key lock runs one
        # write at a time per entity type, which is what keeps two batches from interleaving. Nothing
        # stops a second consumer process doing so; the writes are idempotent, and the dump-version
        # gate is re-read on the next delivery.
        async with self.driver.session(database="neo4j") as session:
            artists_to_process, to_stamp, seen = await self._select_writes(session, "Artist", all_artists)

            if not artists_to_process and not to_stamp and not seen:
                self.logger.debug("🔄 All artists in batch already up to date")
                return nack_indices

            async def batch_write(tx: Any) -> None:
                await self._stamp_versions(tx, "Artist", to_stamp)
                await write_artists(tx, artists_to_process)
                await self._mark_seen(tx, "Artist", seen)

            await session.execute_write(batch_write)
        return nack_indices

    async def _process_labels_batch(self, messages: list[PendingMessage]) -> set[int]:
        """Process a batch of label records.

        The version gate reads in the session and the write runs in a separate transaction, so the
        two are not atomic; see the comment at the read for what keeps them consistent.
        Returns indices of messages that should be nacked (e.g. missing 'id').
        """
        nack_indices: set[int] = set()
        all_labels = []
        for i, msg in enumerate(messages):
            if self._rejects(msg.data, has_id=has_usable_id("labels", msg.data)):
                nack_indices.add(i)
                continue
            all_labels.append(msg.data)

        if not all_labels:
            return nack_indices

        # The gate read (auto-commit) and the write (execute_write) are separate transactions, so a
        # record can change between them. Within this process the engine's per-key lock runs one
        # write at a time per entity type, which is what keeps two batches from interleaving. Nothing
        # stops a second consumer process doing so; the writes are idempotent, and the dump-version
        # gate is re-read on the next delivery.
        async with self.driver.session(database="neo4j") as session:
            labels_to_process, to_stamp, seen = await self._select_writes(session, "Label", all_labels)

            if not labels_to_process and not to_stamp and not seen:
                self.logger.debug("🔄 All labels in batch already up to date")
                return nack_indices

            async def batch_write(tx: Any) -> None:
                await self._stamp_versions(tx, "Label", to_stamp)
                await write_labels(tx, labels_to_process)
                await self._mark_seen(tx, "Label", seen)

            await session.execute_write(batch_write)
        return nack_indices

    async def _process_masters_batch(self, messages: list[PendingMessage]) -> set[int]:
        """Process a batch of master records.

        The version gate reads in the session and the write runs in a separate transaction, so the
        two are not atomic; see the comment at the read for what keeps them consistent.
        Returns indices of messages that should be nacked (e.g. missing 'id').
        """
        nack_indices: set[int] = set()
        all_masters = []
        for i, msg in enumerate(messages):
            if self._rejects(msg.data, has_id=has_usable_id("masters", msg.data)):
                nack_indices.add(i)
                continue
            all_masters.append(msg.data)

        if not all_masters:
            return nack_indices

        # The gate read (auto-commit) and the write (execute_write) are separate transactions, so a
        # record can change between them. Within this process the engine's per-key lock runs one
        # write at a time per entity type, which is what keeps two batches from interleaving. Nothing
        # stops a second consumer process doing so; the writes are idempotent, and the dump-version
        # gate is re-read on the next delivery.
        async with self.driver.session(database="neo4j") as session:
            masters_to_process, to_stamp, seen = await self._select_writes(session, "Master", all_masters)

            if not masters_to_process and not to_stamp and not seen:
                self.logger.debug("🔄 All masters in batch already up to date")
                return nack_indices

            async def batch_write(tx: Any) -> None:
                await self._stamp_versions(tx, "Master", to_stamp)
                await write_masters(tx, masters_to_process)
                await self._mark_seen(tx, "Master", seen)

            await session.execute_write(batch_write)
        return nack_indices

    async def _process_releases_batch(self, messages: list[PendingMessage]) -> set[int]:
        """Process a batch of release records.

        The version gate reads in the session and the write runs in a separate transaction, so the
        two are not atomic; see the comment at the read for what keeps them consistent.
        Returns indices of messages that should be nacked (e.g. missing 'id').
        """
        nack_indices: set[int] = set()
        all_releases = []
        for i, msg in enumerate(messages):
            if self._rejects(msg.data, has_id=has_usable_id("releases", msg.data)):
                nack_indices.add(i)
                continue
            all_releases.append(msg.data)

        if not all_releases:
            return nack_indices

        # The gate read (auto-commit) and the write (execute_write) are separate transactions, so a
        # record can change between them. Within this process the engine's per-key lock runs one
        # write at a time per entity type, which is what keeps two batches from interleaving. Nothing
        # stops a second consumer process doing so; the writes are idempotent, and the dump-version
        # gate is re-read on the next delivery.
        async with self.driver.session(database="neo4j") as session:
            releases_to_process, to_stamp, seen = await self._select_writes(session, "Release", all_releases)

            if not releases_to_process and not to_stamp and not seen:
                self.logger.debug("🔄 All releases in batch already up to date")
                return nack_indices

            async def batch_write(tx: Any) -> None:
                await self._stamp_versions(tx, "Release", to_stamp)
                await write_releases(tx, releases_to_process)
                await self._mark_seen(tx, "Release", seen)

            await session.execute_write(batch_write)
        return nack_indices
