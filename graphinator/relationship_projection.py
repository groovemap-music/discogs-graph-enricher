"""Withdrawal of the artist and label relationships a Discogs record no longer asserts.

The relationship writes are MERGE-only, so without these prunes a member, alias or
parent label that Discogs removed stays in the graph forever.

``ALIAS_OF`` is asserted by one record only (the artist's own ``aliases``), so a record
prunes the aliases it does not list, and a record without the key lists none.

``MEMBER_OF`` and ``SUBLABEL_OF`` are asserted by both ends (``members``/``groups``,
``parentLabel``/``sublabels``), and the producer leaves a list out of a record when it is
empty, so a missing key means the same as an empty list. A record can therefore speak only
for its own end: each end writes its own flag on the edge (``listed_by_group`` and
``listed_by_member`` on ``MEMBER_OF``, ``listed_by_parent`` and ``listed_by_child`` on
``SUBLABEL_OF``), and a prune clears only the flag of the record's own end. The edge is
deleted when no flag is left, so it lives exactly while at least one end's latest record
lists it, whichever order the two records arrive in. Every write path runs all of its
prunes before any of its merges, so an edge a record in the same batch still lists is
written back.

An edge written before the flags existed carries none. Raising ``PROJECTION_VERSION``
re-projects both ends: an end that lists it sets its flag, and an end that does not lists
it nowhere, so the edge goes when no flag is set, and comes back, flagged, when the other
end is re-projected and lists it.

``MEMBER_OF`` is also written by the MusicBrainz enricher, which sets
``source = 'musicbrainz'`` on every membership it asserts and ``mb_created`` on the
ones no other catalog asserts, the only ones it deletes when it withdraws them. So a
membership MusicBrainz claims is never deleted here: when Discogs drops it at the last
end, it is marked ``mb_created`` to hand it to MusicBrainz, and a Discogs write that
asserts a membership removes the mark.
"""

from __future__ import annotations

from typing import Any

from graphinator.reference_id import reference_ids


def _prune_membership_cypher(pattern: str, own: str, other: str) -> str:
    # The SET/REMOVE pair locks the edge before the other end's flag and `source` are read,
    # so a flag or a MusicBrainz claim committed concurrently is seen rather than deleted.
    return f"""
    UNWIND $records AS record
    MATCH (n:Artist {{id: record.key}}){pattern}(t:Artist)
    WHERE NOT t.id IN record.keep
    SET rel._prune_lock = true
    REMOVE rel._prune_lock, rel.{own}
    WITH rel
    WHERE coalesce(rel.{other}, false) = false
    FOREACH (_ IN CASE WHEN rel.source = 'musicbrainz' THEN [1] ELSE [] END | SET rel.mb_created = true)
    WITH rel
    WHERE coalesce(rel.source, '') <> 'musicbrainz'
    DELETE rel
    """


def _prune_sublabel_cypher(pattern: str, own: str, other: str) -> str:
    return f"""
    UNWIND $records AS record
    MATCH (n:Label {{id: record.key}}){pattern}(t:Label)
    WHERE NOT t.id IN record.keep
    SET rel._prune_lock = true
    REMOVE rel._prune_lock, rel.{own}
    WITH rel
    WHERE coalesce(rel.{other}, false) = false
    DELETE rel
    """


def _prune_alias_cypher() -> str:
    return """
    UNWIND $records AS record
    MATCH (n:Artist {id: record.key})<-[rel:ALIAS_OF]-(t:Artist)
    WHERE NOT t.id IN record.keep
    DELETE rel
    """


# (member)-[:MEMBER_OF]->(group): a record's `members` own its incoming edges, its
# `groups` own its outgoing ones.
PRUNE_MEMBERS_CYPHER = _prune_membership_cypher("<-[rel:MEMBER_OF]-", "listed_by_group", "listed_by_member")
PRUNE_GROUPS_CYPHER = _prune_membership_cypher("-[rel:MEMBER_OF]->", "listed_by_member", "listed_by_group")
# (alias)-[:ALIAS_OF]->(artist): only the artist's own `aliases` assert it.
PRUNE_ALIASES_CYPHER = _prune_alias_cypher()
# (child)-[:SUBLABEL_OF]->(parent).
PRUNE_PARENT_LABEL_CYPHER = _prune_sublabel_cypher("-[rel:SUBLABEL_OF]->", "listed_by_child", "listed_by_parent")
PRUNE_SUBLABELS_CYPHER = _prune_sublabel_cypher("<-[rel:SUBLABEL_OF]-", "listed_by_parent", "listed_by_child")


def _listed_ids(references: list[dict[str, Any]] | None) -> list[str]:
    """The ids of the references the relationship writes would merge."""
    return reference_ids(references)


def artist_prunes(artists: list[dict[str, Any]]) -> list[tuple[str, list[dict[str, Any]]]]:
    """Return ``(cypher, records)`` for every artist relationship prune.

    A record listing nothing, or leaving the key out (the producer omits an empty list),
    keeps an empty list: its own end no longer asserts any edge.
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
