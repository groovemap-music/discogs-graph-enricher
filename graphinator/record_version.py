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

The hash covers the record's content, not the code that projected it. When a fix
changes what the projection writes for the same content (an edge it now prunes, a
property it now sets, a stub name it now fills), the hash gate would keep every
unchanged record as the old code wrote it, until Discogs happened to edit it. So each
node also stores ``projection_version``, the :data:`PROJECTION_VERSION` of the code
that wrote it, and a node written by an older projection (or before the field
existed) counts as changed: the next delivery of the record re-projects it even when
its sha256 is unchanged. The dump-version rules still apply first, so an older or
unversioned copy cannot re-project a node a newer versioned copy wrote.
"""

from __future__ import annotations

import re
from enum import Enum
from typing import TYPE_CHECKING, Any


if TYPE_CHECKING:
    from collections.abc import Callable, Iterable


DUMP_VERSION_FIELD = "dump_version"
HASH_FIELD = "sha256"
PROJECTION_VERSION_FIELD = "projection_version"
LAST_SEEN_FIELD = "last_seen_dump"
REMOVED_FIELD = "removed_from_discogs"
REMOVED_IN_FIELD = "removed_in_dump"

STORED_STATE_COLUMNS = f"n.{HASH_FIELD} AS hash, n.{DUMP_VERSION_FIELD} AS version, n.{PROJECTION_VERSION_FIELD} AS projection"
"""What the gate reads from a node ``n``: its hash, dump version and projection version."""

PROJECTION_VERSION = 1
"""The version of what the projection writes for a given record content.

Raise it in any change that alters the nodes, properties or edges written for a
record whose sha256 does not change, so the next import re-projects every record
written by older code instead of skipping it as unchanged. Nodes stored before the
field existed carry none and are re-projected by the first import after it shipped.

Versions:

1. The first projection that records its version. Every node written before it is
   re-projected once, which brings the projection fixes that shipped before it (for
   example the artist and label edge prunes) to records whose content has not
   changed since they were written.
"""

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


def projection_outdated(stored_hash: str | None, stored_projection: Any) -> bool:
    """Whether a node a record wrote was projected by older code than this.

    Stubs (no ``sha256``) are always written, so only a written node can be outdated.
    A projection version newer than this code's (after a rollback) counts as current:
    the older code must not keep rewriting what newer code wrote.
    """
    if stored_hash is None:
        return False
    return not isinstance(stored_projection, int) or isinstance(stored_projection, bool) or stored_projection < PROJECTION_VERSION


def decide(
    stored_hash: str | None,
    stored_version: str | None,
    incoming_hash: str,
    incoming_version: str | None,
    *,
    stored_projection: Any,
) -> Decision:
    """Decide whether an incoming copy may write over the node the graph holds.

    ``stored_*`` are ``None`` for a missing node and for a stub another record
    created by reference. ``incoming_hash`` is never ``None``: a record without one
    is rejected before it reaches the gate (see :func:`record_hash`).
    ``stored_projection`` is the node's ``projection_version``; a node written by an
    older projection is re-projected even when its content is unchanged.
    """
    changed = stored_hash != incoming_hash or projection_outdated(stored_hash, stored_projection)
    if stored_version is not None:
        if incoming_version is None or incoming_version < stored_version:
            return Decision.SKIP
        if incoming_version > stored_version:
            return Decision.WRITE if changed else Decision.SKIP
    if changed or stored_hash is None:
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


def seen_cypher(label: str) -> str:
    """Cypher that records the dump a node was last delivered in, and clears a removal mark.

    Runs for every versioned record the consumer sees, including the ones the hash gate
    skips, so a node's ``last_seen_dump`` says which dump last contained it. A copy older
    than what the node already records changes nothing, so a late replay cannot move the
    mark back or un-remove a node.
    """
    return f"""
    UNWIND $rows AS row
    MATCH (n:{label} {{id: row.id}})
    WHERE coalesce(n.{LAST_SEEN_FIELD}, n.{DUMP_VERSION_FIELD}) IS NULL
       OR coalesce(n.{LAST_SEEN_FIELD}, n.{DUMP_VERSION_FIELD}) <= row.dump_version
    SET n.{LAST_SEEN_FIELD} = row.dump_version
    REMOVE n.{REMOVED_FIELD}, n.{REMOVED_IN_FIELD}
    """


def seen_rows(records: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """The ``{id, dump_version}`` rows for the versioned records of a delivery."""
    rows = []
    for record in records:
        version = record_dump_version(record)
        if version is not None:
            rows.append({"id": record["id"], DUMP_VERSION_FIELD: version})
    return rows
