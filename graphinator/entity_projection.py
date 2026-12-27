"""Single-record Neo4j projections for normalized Discogs entities.

``NEO4J_BATCH_MODE=false`` writes each delivery on its own through these functions. They
apply the same version gate as the batch projector and then call the same ``write_*``
functions from :mod:`graphinator.batch_projection` with a one-record list, so a record
gives the same graph whichever path wrote it: one set of row builders and one set of
Cypher statements, not two copies that drift apart.
"""

from typing import Any

import structlog

from graphinator.batch_projection import write_artists, write_labels, write_masters, write_releases
from graphinator.record_version import (
    DUMP_VERSION_FIELD,
    STORED_STATE_COLUMNS,
    Decision,
    count_unversioned_skips,
    decide,
    record_dump_version,
    record_hash,
    seen_cypher,
    seen_rows,
    stamp_cypher,
)


logger = structlog.get_logger(__name__)


async def _gated(tx: Any, label: str, record: dict[str, Any]) -> list[dict[str, Any]]:
    """Return ``[record]`` carrying its normalized dump_version when this copy may write, else ``[]``.

    The same decision the batch projector's ``_select_writes`` makes. A copy older than the
    newest dump that confirmed the node is skipped, so a dead-letter replay or a delivery
    held across dumps cannot overwrite newer data; an unchanged, unversioned node is stamped.
    A changed copy without a dump_version is skipped when the node is versioned, counted and
    logged as a warning. A node an older projection wrote is re-projected even when its
    content is unchanged. A transaction Neo4j retries counts a held-back copy again.
    """
    existing_result = await tx.run(f"MATCH (n:{label} {{id: $id}}) RETURN {STORED_STATE_COLUMNS}", id=record["id"])
    existing = await existing_result.single()
    stored_hash = existing["hash"] if existing else None
    stored_version = existing.get("version") if existing else None
    stored_projection = existing.get("projection") if existing else None
    version = record_dump_version(record)
    decision = decide(stored_hash, stored_version, record_hash(record), version, stored_projection=stored_projection)
    if decision is Decision.STAMP:
        await tx.run(stamp_cypher(label), rows=[{"id": record["id"], DUMP_VERSION_FIELD: version}])
    elif decision is Decision.UNVERSIONED:
        logger.warning(
            "⚠️ Skipped a changed record that carries no dump_version: the graph holds a versioned copy and nothing proves this one is newer. Is the producer stamping dump_version?",
            label=label,
            record_id=str(record["id"]),
            total=count_unversioned_skips(label, 1),
        )
    if decision is not Decision.WRITE:
        return []
    return [{**record, DUMP_VERSION_FIELD: version}]


async def _mark_seen(tx: Any, label: str, record: dict[str, Any]) -> None:
    """Record the dump this record was delivered in, whether or not it wrote the node."""
    if rows := seen_rows([record]):
        await tx.run(seen_cypher(label), rows=rows)


async def process_artist(tx: Any, record: dict[str, Any]) -> bool:
    """Project an artist within one transaction, returning whether it changed."""
    records = await _gated(tx, "Artist", record)
    await write_artists(tx, records)
    await _mark_seen(tx, "Artist", record)
    return bool(records)


async def process_label(tx: Any, record: dict[str, Any]) -> bool:
    """Project a label within one transaction, returning whether it changed."""
    records = await _gated(tx, "Label", record)
    await write_labels(tx, records)
    await _mark_seen(tx, "Label", record)
    return bool(records)


async def process_master(tx: Any, record: dict[str, Any]) -> bool:
    """Project a master within one transaction, returning whether it changed."""
    records = await _gated(tx, "Master", record)
    await write_masters(tx, records)
    await _mark_seen(tx, "Master", record)
    return bool(records)


async def process_release(tx: Any, record: dict[str, Any]) -> bool:
    """Project a release within one transaction, returning whether it changed."""
    records = await _gated(tx, "Release", record)
    await write_releases(tx, records)
    await _mark_seen(tx, "Release", record)
    return bool(records)
