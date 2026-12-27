"""One text form for the Discogs ids a record points at.

A record's own ``id`` arrives as text, but the ids of the artists, labels, members,
groups, aliases and sublabels it references may arrive as JSON integers (the catalog
contract's own release fixture sends ``"id": 895``). Neo4j keeps ``895`` and ``"895"``
as two different values, so a reference written under the integer would create a stub
node next to the real, text-keyed one. Every writer and every prune takes reference
ids through :func:`reference_id` so each Discogs id maps to exactly one node.
"""

from __future__ import annotations

from typing import Any


def reference_id(reference: Any) -> str | None:
    """Return the id of one reference object as text, or ``None`` when it has none.

    A missing, blank, boolean or non-scalar id means "no usable id", the same as the
    writers' former falsy check. Integers and strings give their text; a string loses
    surrounding whitespace.
    """
    if not isinstance(reference, dict):
        return None
    value = reference.get("id")
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str):
        return value.strip() or None
    return None


def reference_ids(references: Any) -> list[str]:
    """Return the usable ids of a list of references, in order, as text."""
    if not isinstance(references, list):
        return []
    return [text for reference in references if (text := reference_id(reference)) is not None]
