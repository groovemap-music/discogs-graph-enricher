"""Withdrawal of the artist and label relationships a Discogs record no longer asserts.

The relationship writes are MERGE-only, so without these prunes a member, alias or
parent label that Discogs removed stays in the graph forever.

Each prune covers only the reprocessed record's own lists. ``MEMBER_OF`` and
``SUBLABEL_OF`` are asserted by both ends (``members``/``groups``,
``parentLabel``/``sublabels``): the ends are one relation in Discogs, so a dump that
drops it drops it from both, and either record may remove the edge. Every write path
runs all of its prunes before any of its merges, so an edge a record in the same
batch still lists is written back.

``MEMBER_OF`` is also written by the MusicBrainz enricher, which sets
``source = 'musicbrainz'`` on every membership it asserts and ``mb_created`` on the
ones no other catalog asserts, the only ones it deletes when it withdraws them. So a
membership MusicBrainz claims is never deleted here: when Discogs drops it, it is
marked ``mb_created`` to hand it to MusicBrainz, and a Discogs write that asserts a
membership removes the mark.
"""

from __future__ import annotations

from typing import Any


def _prune_membership_cypher(pattern: str) -> str:
    # The SET/REMOVE pair locks the edge before `source` is read, so a MusicBrainz
    # claim committed concurrently is seen rather than deleted.
    return f"""
    UNWIND $records AS record
    MATCH (n:Artist {{id: record.key}}){pattern}(t:Artist)
    WHERE NOT t.id IN record.keep
    SET rel._prune_lock = true
    REMOVE rel._prune_lock
    FOREACH (_ IN CASE WHEN rel.source = 'musicbrainz' THEN [1] ELSE [] END | SET rel.mb_created = true)
    WITH rel
    WHERE coalesce(rel.source, '') <> 'musicbrainz'
    DELETE rel
    """


def _prune_cypher(label: str, pattern: str) -> str:
    return f"""
    UNWIND $records AS record
    MATCH (n:{label} {{id: record.key}}){pattern}(t:{label})
    WHERE NOT t.id IN record.keep
    DELETE rel
    """


# (member)-[:MEMBER_OF]->(group): a record's `members` own its incoming edges, its
# `groups` own its outgoing ones.
PRUNE_MEMBERS_CYPHER = _prune_membership_cypher("<-[rel:MEMBER_OF]-")
PRUNE_GROUPS_CYPHER = _prune_membership_cypher("-[rel:MEMBER_OF]->")
# (alias)-[:ALIAS_OF]->(artist): only the artist's own `aliases` assert it.
PRUNE_ALIASES_CYPHER = _prune_cypher("Artist", "<-[rel:ALIAS_OF]-")
# (child)-[:SUBLABEL_OF]->(parent).
PRUNE_PARENT_LABEL_CYPHER = _prune_cypher("Label", "-[rel:SUBLABEL_OF]->")
PRUNE_SUBLABELS_CYPHER = _prune_cypher("Label", "<-[rel:SUBLABEL_OF]-")


def _listed_ids(references: list[dict[str, Any]] | None) -> list[Any]:
    """The ids of the references the relationship writes would merge."""
    return [reference["id"] for reference in (references or []) if reference.get("id")]


def artist_prunes(artists: list[dict[str, Any]]) -> list[tuple[str, list[dict[str, Any]]]]:
    """Return ``(cypher, records)`` for every artist relationship prune.

    A record listing nothing keeps an empty list, which is the "all removed" case.
    """
    return [
        (cypher, [{"key": artist["id"], "keep": _listed_ids(artist.get(field))} for artist in artists])
        for cypher, field in (
            (PRUNE_MEMBERS_CYPHER, "members"),
            (PRUNE_GROUPS_CYPHER, "groups"),
            (PRUNE_ALIASES_CYPHER, "aliases"),
        )
    ]


def label_prunes(labels: list[dict[str, Any]]) -> list[tuple[str, list[dict[str, Any]]]]:
    """Return ``(cypher, records)`` for both label hierarchy prunes."""
    return [
        (
            PRUNE_PARENT_LABEL_CYPHER,
            [{"key": label["id"], "keep": _listed_ids([label.get("parentLabel") or {}])} for label in labels],
        ),
        (PRUNE_SUBLABELS_CYPHER, [{"key": label["id"], "keep": _listed_ids(label.get("sublabels"))} for label in labels]),
    ]
