"""Which copy of a Discogs record may write the graph.

A record's sha256 says whether its content differs from what the graph holds, not
whether it is newer. On its own, the hash gate lets an older copy overwrite a newer
one: a dead-letter replay after a later dump, or a delivery held and returned to the
broker across dumps, has a different hash, passes the gate, rewrites the node and
prunes the newer edges. Every later copy of the newer version then matches nothing,
so the graph stays wrong.

The producer stamps each record with ``dump_version``, the YYYYMMDD version of the
dump it was extracted from (discogs-ingestion, the same name and format as the
MusicBrainz producer). Each node stores the version it was written from, and a copy
older than the stored version is skipped. Records from a producer that does not stamp
the field yet keep the hash gate, but cannot overwrite a node a versioned record
already wrote: nothing proves they are newer.

The hash gate needs a hash. The catalog-events v1 event schema requires every data
event to carry ``sha256`` as a string. A record without one cannot be compared: a
missing incoming hash equals the missing stored hash of a node that is not in the
graph, so the record would read as "already up to date" and be acknowledged without
a write. Such a record is invalid input and is dead-lettered before it is gated.
"""

from __future__ import annotations

import re
from enum import Enum
from typing import TYPE_CHECKING, Any


if TYPE_CHECKING:
    from collections.abc import Callable, Iterable


DUMP_VERSION_FIELD = "dump_version"
HASH_FIELD = "sha256"

_DUMP_VERSION = re.compile(r"[0-9]{8}")


class InvalidDumpVersionError(ValueError):
    """A record carries a ``dump_version`` that is not a YYYYMMDD version."""


class MissingContentHashError(ValueError):
    """A record carries no ``sha256`` string, so the hash gate cannot compare it."""


def record_hash(record: dict[str, Any]) -> str:
    """Return the record's content hash, the ``sha256`` string the event schema requires."""
    value = record.get(HASH_FIELD)
    if not isinstance(value, str):
        raise MissingContentHashError(f"{HASH_FIELD} must be a string")
    return value


def has_missing_hash(record: dict[str, Any]) -> bool:
    """Whether the record lacks the ``sha256`` string the hash gate compares."""
    return not isinstance(record.get(HASH_FIELD), str)


def record_dump_version(record: dict[str, Any]) -> str | None:
    """Return the record's YYYYMMDD dump version, or ``None`` when it carries none.

    YYYYMMDD strings of equal length order the same way as the dates, so the stored
    and incoming versions compare as strings, in Python and in Cypher.
    """
    value = record.get(DUMP_VERSION_FIELD)
    if value is None:
        return None
    if isinstance(value, int) and not isinstance(value, bool):
        value = str(value)
    if not isinstance(value, str) or not _DUMP_VERSION.fullmatch(value):
        raise InvalidDumpVersionError(f"{DUMP_VERSION_FIELD} must be a YYYYMMDD version")
    return value


def has_invalid_dump_version(record: dict[str, Any]) -> bool:
    """Whether the record's ``dump_version`` is present but malformed."""
    try:
        record_dump_version(record)
    except InvalidDumpVersionError:
        return True
    return False


class Decision(Enum):
    """What the projection does with one incoming copy of a record."""

    WRITE = "write"
    """Write the node and its edges, and stamp the copy's version."""
    STAMP = "stamp"
    """The content is already in the graph; record the version it is current for."""
    SKIP = "skip"
    """Leave the graph alone: the copy is unchanged, or older than what the graph holds."""


def decide(stored_hash: str | None, stored_version: str | None, incoming_hash: str, incoming_version: str | None) -> Decision:
    """Decide whether an incoming copy may write over the node the graph holds.

    ``stored_*`` are ``None`` for a missing node and for a stub another record
    created by reference. ``incoming_hash`` is never ``None``: a record without one
    is rejected before it reaches the gate (see :func:`record_hash`).
    """
    if stored_version is not None:
        if incoming_version is None or incoming_version < stored_version:
            return Decision.SKIP
        if incoming_version > stored_version:
            return Decision.WRITE if stored_hash != incoming_hash else Decision.SKIP
    if stored_hash != incoming_hash or stored_hash is None:
        return Decision.WRITE
    # Same content as a node written before versions existed: stamp it, so an older
    # copy delivered later can be told apart from it.
    if stored_version is None and incoming_version is not None:
        return Decision.STAMP
    return Decision.SKIP


def latest_per_id[T](items: Iterable[T], record_of: Callable[[T], dict[str, Any]]) -> tuple[list[T], list[T]]:
    """Keep one copy per record id: the newest version, then the last delivered.

    One batch can hold two copies of a record. Writing both sets the node from one
    and merges the edges of both, because each statement covers the whole batch.
    Returns ``(kept, superseded)``, each in delivery order. Every record must carry a
    valid ``dump_version`` or none.
    """
    ordered = list(items)
    winners: dict[str, tuple[str, int]] = {}
    for position, item in enumerate(ordered):
        record = record_of(item)
        key = str(record["id"])
        rank = (record_dump_version(record) or "", position)
        if key not in winners or rank >= winners[key]:
            winners[key] = rank
    keep = {position for _, position in winners.values()}
    kept = [item for position, item in enumerate(ordered) if position in keep]
    superseded = [item for position, item in enumerate(ordered) if position not in keep]
    return kept, superseded


def stamp_cypher(label: str) -> str:
    """Cypher that records the version an unchanged, unversioned node is current for."""
    return f"""
    UNWIND $rows AS row
    MATCH (n:{label} {{id: row.id}})
    WHERE n.{DUMP_VERSION_FIELD} IS NULL
    SET n.{DUMP_VERSION_FIELD} = row.dump_version
    """
