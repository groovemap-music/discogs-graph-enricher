"""Startup check that the Neo4j key constraints this writer relies on are installed.

``database-schema`` owns the DDL; this service never creates schema. Every projection ``MERGE``s on
a key (``MERGE (a:Artist {id: ...})``). Without a uniqueness constraint behind that key, two
concurrent flushes (releases and artists both merge ``Artist``) can each create the node, leaving
duplicates that no later write repairs. So a database missing any of them is a deployment error
and the service refuses to start, naming what is missing.

The list is pinned to ``contracts/neo4j-schema/v1/constraints.json`` (a promotion of
``database-schema`` at an immutable commit); ``scripts/check-contracts.py`` fails if they differ.
"""

from __future__ import annotations

from typing import Any


# (constraint name in database-schema, label, property)
REQUIRED_KEY_CONSTRAINTS: tuple[tuple[str, str, str], ...] = (
    ("artist_id", "Artist", "id"),
    ("label_id", "Label", "id"),
    ("master_id", "Master", "id"),
    ("release_id", "Release", "id"),
    ("genre_name", "Genre", "name"),
    ("style_name", "Style", "name"),
    ("medium_id", "Medium", "id"),
    ("media_family_name", "MediaFamily", "name"),
    ("person_name", "Person", "name"),
    ("company_id", "Company", "id"),
)

_SHOW_CONSTRAINTS = "SHOW CONSTRAINTS YIELD name, type, entityType, labelsOrTypes, properties"
# A node key is also unique on its property; either type makes the MERGE key safe.
_KEY_TYPES = frozenset({"UNIQUENESS", "NODE_PROPERTY_UNIQUENESS", "NODE_KEY"})


class MissingConstraintsError(Exception):
    """The database lacks key constraints the writer needs; run ``database-schema`` against it first."""

    def __init__(self, missing: list[tuple[str, str, str]]) -> None:
        self.missing = missing
        described = ", ".join(f"{name} (:{label} {{{prop}}})" for name, label, prop in missing)
        super().__init__(
            f"Neo4j is missing {len(missing)} key constraint(s) this service relies on: {described}. "
            "Initialize the database with the pinned database-schema before starting the service."
        )


async def missing_key_constraints(graph: Any) -> list[tuple[str, str, str]]:
    """Return the required constraints that are not installed, matched by label and property.

    Matching on label and property, not on the constraint's name, accepts an equivalent
    constraint an operator created under another name.
    """
    present: set[tuple[str, str]] = set()
    async with graph.session(database="neo4j") as session:
        result = await session.run(_SHOW_CONSTRAINTS)
        async for record in result:
            if record["entityType"] != "NODE" or record["type"] not in _KEY_TYPES:
                continue
            labels, properties = record["labelsOrTypes"] or [], record["properties"] or []
            if len(labels) == 1 and len(properties) == 1:
                present.add((labels[0], properties[0]))
    return [required for required in REQUIRED_KEY_CONSTRAINTS if required[1:] not in present]


async def verify_key_constraints(graph: Any) -> None:
    """Raise :class:`MissingConstraintsError` unless every required key constraint is installed."""
    missing = await missing_key_constraints(graph)
    if missing:
        raise MissingConstraintsError(missing)
