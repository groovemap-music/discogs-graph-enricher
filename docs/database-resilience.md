# Neo4j and RabbitMQ resilience

`discogs-graph-enricher` uses the pinned `groovemap-runtime` resilient Neo4j and
RabbitMQ clients. This document describes the service-level decisions layered on
those clients. Connection algorithms and deployment-wide outage procedures belong to
the [shared runtime](https://github.com/groovemap-music/python-libraries) and
[deployment](https://github.com/groovemap-music/deployment/blob/main/docs/database-resilience.md)
repositories.

Transport-neutral delivery settlement and Discogs batch lifecycle changes belong in
`common.delivery` and `common.batch`, respectively. This repository continues to own
the concrete Neo4j exception classification, Discogs normalization and projection,
flush telemetry, broker QoS, completion state, and post-import maintenance.

## Failure policy

```mermaid
flowchart LR
    RMQ[(RabbitMQ delivery)] --> DGE[discogs-graph-enricher]
    DGE --> NEO[(Neo4j transaction)]
    NEO -->|success| ACK[ack delivery]
    NEO -->|transient failure| RETRY[retain and back off]
    RETRY --> NEO
    NEO -->|repeated deterministic failure| DLQ[consumer-owned dead-letter queue]
```

- Startup verifies Neo4j before registering RabbitMQ consumers. Both connections use
  bounded retry from the shared runtime.
- In batch mode, transient Neo4j errors put the records back at the front of the local
  entity queue, reduce the effective batch size, and apply bounded backoff. They do
  not increment the poison counter or nack records to the dead-letter queue.
- A deterministic batch failure (any error not classified as transient) halves the batch
  and retries it at once. The batch can shrink to a single record, and the poison budget is
  sized to get there: a batch of `NEO4J_BATCH_SIZE` records takes its bit length in failed
  writes to reach the record that fails (100, 50, 25, 12, 6, 3, 1 is 7 for the default 100),
  and the budget allows one more try of that record alone, so 8 by default. Only the record
  that still fails is nacked without requeue to the DLQ; the healthy records around it are
  written and acknowledged, each once. A successful write resets the count, and the batch
  grows back by one record per successful write.
- In non-batch mode, every requeue waits on the outage backoff, 2 s doubling to 60 s,
  because RabbitMQ 4.3.5 and 4.4.0 do not spend `x-delivery-limit` on `nack(requeue=True)`:
  a nacked record comes straight back and never dead-letters. Once the broker's
  `x-acquired-count` reaches `RECORD_MAX_REQUEUES` (500) the record goes to the DLQ instead,
  about 8.3 hours at the cap and far sooner on a healthy backend, where a success resets
  the backoff.
- A body that cannot be read as a JSON object, or a record `normalize_record` refuses, goes
  straight to the DLQ on its first delivery: no retry can help it.
- Completion messages are acknowledged only after their required drain or durable
  latch write succeeds. See [file and extraction completion](file-completion-tracking.md).
- Consumer recovery passively checks all four queues, recreates exchanges, durable
  quorum queues, and consumer-owned dead-letter resources from the promoted contract,
  then registers any missing consumers.

The stable queues are:

| Entity | Main queue | Dead-letter queue |
| --- | --- | --- |
| artists | `groovemap-discogs-graphinator-artists` | `groovemap-discogs-graphinator-artists.dlq` |
| labels | `groovemap-discogs-graphinator-labels` | `groovemap-discogs-graphinator-labels.dlq` |
| masters | `groovemap-discogs-graphinator-masters` | `groovemap-discogs-graphinator-masters.dlq` |
| releases | `groovemap-discogs-graphinator-releases` | `groovemap-discogs-graphinator-releases.dlq` |

Each main queue is durable and quorum-backed with `x-delivery-limit=20`, which counts
`basic.reject` and channel or connection closes, dead-lettering after the 21st delivery. It
does not count `nack(requeue=True)` or a consumer timeout, which cancels the consumer,
requeues the delivery and leaves the channel open. Its dead-letter
exchange and queue append `.dlx` and `.dlq` to the main queue name. These values are
generated from the promoted catalog-event contract and frozen by tests; changing them
requires a coordinated wire migration.

## Replaying a dead-letter queue

A record reaches an entity's `.dlq` because Neo4j refused it every time it was tried alone, a
malformed body or record was rejected on arrival, or a held delivery used up its requeue
budget during an outage. Replay only once the cause is gone: a record that still fails is
dead-lettered again, on its own.

1. Find why the records failed: each failed write logs `Batch write retained for retry` with
   the entity, `failure_kind=deterministic` and the exception's `error_type`, and the
   `flush neo4j {entity}` span carries the same `error.type`.
2. Fix the cause, or wait out the outage, and confirm the service is healthy.
3. Replay with the operations console's dead-letter **Replay** action, or catalog-api's
   [`POST /api/admin/dlq/replay/{queue}`](https://github.com/groovemap-music/catalog-api/blob/main/docs/admin-guide.md#dead-letter-queue-replay),
   naming the `.dlq` from the table above. It moves up to 5,000 dead letters per call back to
   the work queue and drops the broker's `x-*` headers, so each record's requeue count starts
   over. Repeat until `remaining` is `0`.
4. Watch the `.dlq` depth: a record that comes back has the same cause, and replaying it
   again will not help.

A replayed record passes the same write gates as any other delivery, including the one that
keeps an older copy of a record from overwriting a newer one (see
[deduplication and ordering](../graphinator/README.md#deduplication-and-ordering)). If it
carries `dump_version` (discogs-ingestion v0.6.0 and later stamp every record) and a later
dump wrote or delivered the node, it is skipped and acknowledged, so a late replay cannot
overwrite newer data or prune its edges, even when Discogs reverted the edit in between. A
changed record with no `dump_version` cannot overwrite a versioned node either: it is skipped,
logged as a warning and counted in the health response's `unversioned_changes_skipped`.
Records dead-lettered by a producer older than v0.6.0 carry no version and, against nodes no
versioned record has touched yet, still overwrite what they find, so replay those before the
next dump of that entity loads. Replay rather than purge (see removed-record marking below).
DLQs are capped by broker policy and drop their oldest messages first, so act on them soon.

**Removed-record marking waits for an empty DLQ.** A record whose new copy was dead-lettered
is not stamped for its dump, so it would look absent from it. The `removed_record_marking`
step therefore marks nothing for a type whose `.dlq` is not empty: it logs a warning with the
type and the DLQ count and moves on, and it fails (and is retried) when the queue cannot be
read. The check reads the broker, so it holds across restarts and for dead letters the
service never saw (a delivery limit, a body that would not parse). Old leftovers block
marking until someone clears them. **Replay the DLQ, do not purge it:** a replayed copy is
stamped and clears any removed mark an earlier release (v0.11.0) set on it, even when its
content is unchanged, while a purged record stays absent from the dump and is marked removed
by the next maintenance run. A type skipped for one dump is marked by the next dump that
completes with an empty DLQ; maintenance is not re-run for a version it already stamped.

## Operations

Health is exposed at `http://localhost:8001/health` (the role port; `HEALTH_PORT` overrides it) and reports starting, healthy, or
unhealthy state plus active consumers, completed entity types, message counts, and the
current task. Only `healthy` answers HTTP 200; `starting` and `unhealthy` answer 503.

- `starting` lasts until Neo4j has answered the startup query and RabbitMQ has accepted all
  four consumers. A service whose startup is still retrying either backend is never `healthy`;
  if the retries run out, the process exits non-zero.
- `unhealthy` means one of: the batch engine holds records in transient Neo4j backoff (in
  per-message mode, a record was requeued behind the outage backoff and no write has succeeded
  since); the broker connection is down, including while aio-pika reconnects it; consumers died
  with work left; or consumer recovery is pending.
- `dependencies` names each backend's state: `neo4j` is `unverified`, `ok`, or `backoff`, and
  `rabbitmq` is `unverified`, `connected`, `down`, or `closed`. `closed` is the deliberate idle
  state after every type has finished and the connection was shut on purpose; it stays
  `healthy`. `neo4j_backoff` lists the entity types the batch engine is holding in backoff.
- `unversioned_changes_skipped` counts, per node label since the process started, changed
  records the version gate held back because they carry no `dump_version` while the graph
  holds a versioned copy. Each batch that holds one back also logs a warning. Every record
  from discogs-ingestion v0.6.0 or later is stamped, so a count that keeps rising means a
  producer stopped stamping the field and the graph is no longer taking its changes. It does
  not change `status`.
- A type counts as in backoff only while it still holds records, queued or in a retry write.
  Once its held records have all left (written, dead-lettered, or returned to RabbitMQ),
  nothing is waiting on Neo4j, and health follows the next write.

Telemetry is pushed using OTLP/HTTP-protobuf. This service exposes no Prometheus `/metrics`
route.

During an outage, watch RabbitMQ queue and dead-letter depth, the health response,
structured logs (`/logs/discogs-graph-enricher.log` in the container, or the path in
`LOG_FILE`; console only if the file cannot be opened), and:

- `groovemap.pipeline.batch.flush.duration`
- `groovemap.pipeline.consumers.active`
- `groovemap.pipeline.reconnects`
- `db.client.operation.duration`
- `groovemap.runtime.event_loop.lag`

Database stopping, restart, credentials, capacity, and service orchestration belong to
the deployment repository. Validate failure behavior only in a disposable environment;
the default repository suite uses mocked boundaries.

```bash
uv run pytest tests/test_batch_processor.py tests/test_graphinator.py \
  tests/test_shutdown_delivery_churn.py
just check
```
