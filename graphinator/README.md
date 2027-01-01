# discogs-graph-enricher service reference

This package contains the GrooveMap Neo4j consumer owned by
`groovemap-music/discogs-graph-enricher`. `graphinator` remains the Python import
package and is not the deployed service or image name. See the repository
[documentation index](../docs/README.md) for resilience, completion, indexing, and
performance guidance.

It consumes versioned Discogs catalog events from RabbitMQ and stores their music
entities and relationships in Neo4j.

## Overview

The `discogs-graph-enricher` service:

- Consumes parsed Discogs data from RabbitMQ queues
- Creates nodes and relationships in Neo4j graph database
- Models complex music industry relationships
- Implements efficient batch processing
- Provides deduplication using SHA256 hashes, and never lets an older copy of a record overwrite a newer one

```mermaid
flowchart TD
    Q1[artists queue] --> C[discogs-graph-enricher]
    Q2[labels queue] --> C
    Q3[masters queue] --> C
    Q4[releases queue] --> C
    C --> B[bounded per-type batches]
    B --> N[(Neo4j)]
    X[extraction_complete] --> D[drain and maintenance]
    D --> B
    D --> N
```

## Architecture

- **Language**: Python 3.14
- **Database**: Neo4j 2026 (calendar versioning)
- **Message Broker**: RabbitMQ 4.x (quorum queues)
- **Health Port**: 8001 (role port; override with `HEALTH_PORT`)
- **Processing**: Batch transactions for performance

## Configuration

Environment variables:

```bash
# Neo4j connection (NEO4J_HOST, NEO4J_USERNAME, and NEO4J_PASSWORD are required;
# credentials also support _FILE variants for Docker secrets)
NEO4J_HOST=neo4j                    # Bare host (wrapped as bolt://host:NEO4J_PORT) or a full URI
NEO4J_PORT=7687                     # Used only when NEO4J_HOST is a bare host (default: 7687)
NEO4J_USERNAME=neo4j
NEO4J_PASSWORD=groovemap
NEO4J_TLS_ENABLED=false             # Encrypt Bolt traffic (default: false). true/1/yes/on or false/0/no/off, any case; unset or blank keeps the default; anything else stops start-up
NEO4J_TLS_VERIFY=true               # Verify the server certificate when TLS is on (default: true). Same accepted values

# RabbitMQ (credentials also support _FILE variants for Docker secrets)
RABBITMQ_USERNAME=groovemap         # Default: groovemap
RABBITMQ_PASSWORD=groovemap         # Default: groovemap
RABBITMQ_HOST=rabbitmq              # Default: rabbitmq
RABBITMQ_PORT=5672                  # Default: 5672
DISCOGS_EXCHANGE_PREFIX=groovemap-discogs  # Exchange and queue name prefix (default: groovemap-discogs; changing it renames wire queues)

# Startup
STARTUP_DELAY=5                     # Seconds to wait for dependent services before connecting (default: 5)

# Consumer Management (Smart Connection Lifecycle)
CONSUMER_CANCEL_DELAY=300           # Seconds before canceling idle consumers (default: 5 min)
QUEUE_CHECK_INTERVAL=3600           # Seconds between queue checks when idle (default: 1 hr)
STUCK_CHECK_INTERVAL=30             # Seconds between stuck-state checks (default: 30)

# Idle Mode
STARTUP_IDLE_TIMEOUT=30             # Seconds after startup with no messages before idle mode (default: 30)
IDLE_LOG_INTERVAL=300               # Seconds between idle status logs (default: 300)

# Post-import maintenance
MAINTENANCE_TRANSACTION_TIMEOUT_SECONDS=  # Optional client transaction timeout per maintenance statement (default: unset, the server's db.transaction.timeout applies). Backstop only: the aggregate sweeps are keyed pages and checkpointed, so they do not depend on it.

# Logging
LOG_LEVEL=INFO                      # Logging level (default: INFO)
LOG_FILE=                           # Log file path override (default: /logs/discogs-graph-enricher.log; empty disables the file; console fallback with one warning if unwritable)
LOG_FILE_MAX_BYTES=104857600        # Bytes before the log file sink rotates (default: 100 MiB)
LOG_FILE_BACKUP_COUNT=5             # Rotated log files retained alongside the active one (default: 5)

# OpenTelemetry metrics and traces (standard OTEL vars only — no GrooveMap-specific ones)
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318  # Unset disables export (default: unset)
OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=                # Metrics-only endpoint override (default: falls back to OTEL_EXPORTER_OTLP_ENDPOINT)
OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=                 # Traces-only endpoint override (default: falls back to OTEL_EXPORTER_OTLP_ENDPOINT)
OTEL_METRICS_EXPORTER=otlp                          # otlp or none (default: otlp)
OTEL_TRACES_EXPORTER=otlp                           # otlp or none (default: otlp)
OTEL_TRACES_SAMPLER=parentbased_traceidratio        # Sampler name (default: parentbased_traceidratio)
OTEL_TRACES_SAMPLER_ARG=1.0                         # Sampling ratio (default: 1.0; production turns it down)
OTEL_METRIC_EXPORT_INTERVAL=15000                   # Push interval in milliseconds (default: SDK default, 60000)
OTEL_SERVICE_NAME=graphinator                        # Overrides the service.name resource attribute (default: graphinator)
OTEL_RESOURCE_ATTRIBUTES=service.namespace=groovemap,deployment.environment.name=dev  # Extra resource attributes (default: empty)

# Batch Processing (Enabled by Default)
NEO4J_BATCH_MODE=true               # true/1/yes/on or false/0/no/off (default: true; other values fail startup)
NEO4J_BATCH_SIZE=100                # Records per batch (default: 100)
NEO4J_BATCH_FLUSH_INTERVAL=5.0      # Seconds between automatic flushes (default: 5.0)
NEO4J_BATCH_MAX_HOLD_S=1500          # Seconds a delivery is held through a Neo4j outage before it returns to RabbitMQ (default: 1500)
NEO4J_BATCH_MAX_REQUEUES=60          # Returns to RabbitMQ before a held delivery is dead-lettered (default: 60)
NEO4J_BATCH_MAX_WRITE_S=120          # Seconds one Neo4j write may run before it is cancelled and retried (default: 120)

# Health
HEALTH_PORT=8001                    # Health server port (default: 8001; invalid values fail startup)
```

`NEO4J_BATCH_MODE` takes the shared boolean tokens, case-insensitive: `true`, `1`, `yes` or `on` selects batch processing, `false`, `0`, `no` or `off` the per-message path, and unset or blank means batch. Any other value is a configuration error that stops startup, so a typo cannot silently pick a write path. Both paths write the same graph: the per-message path runs the batch path's row builders and Cypher for a one-record batch.

The health server listens on **8001**, the health role port for every graph enricher. Set `HEALTH_PORT` (1-65535) to override it; the image `HEALTHCHECK` follows the same variable. A non-integer or out-of-range value is rejected at startup with a configuration error rather than falling back to 8001.

### Smart Connection Lifecycle

The graphinator implements intelligent RabbitMQ connection management:

- **Automatic Closure**: When all queues complete processing, the RabbitMQ connection is automatically closed
- **Periodic Checks**: Every `QUEUE_CHECK_INTERVAL` seconds, briefly connects to check all queues for new messages
- **Auto-Reconnection**: When messages are detected, automatically reconnects and resumes processing
- **Silent When Idle**: Progress logging stops when all queues are complete to reduce log noise

This ensures minimal resource usage while maintaining responsiveness to new data.

### Batch Processing

The graphinator implements intelligent batch processing for optimal Neo4j write performance:

- **Automatic Batching**: Messages are collected into batches instead of being processed individually
- **Dual Triggers**: Batches flush when reaching size limit (`NEO4J_BATCH_SIZE`) OR time interval (`NEO4J_BATCH_FLUSH_INTERVAL`)
- **Graceful Shutdown**: New deliveries stop before pending batches are drained
- **Bounded Concurrency**: At most two entity types flush concurrently, while
  same-entity flushes are serialized

**Configuration Examples:**

```bash
# High throughput (initial data load)
NEO4J_BATCH_SIZE=500
NEO4J_BATCH_FLUSH_INTERVAL=10.0

# Low latency (real-time updates)
NEO4J_BATCH_SIZE=10
NEO4J_BATCH_FLUSH_INTERVAL=1.0

# Disabled (per-message processing)
NEO4J_BATCH_MODE=false
```

See the [performance guide](../docs/performance-guide.md) for detailed tuning guidance.

## Graph Data Model

### Node Types

1. **Artist** - Musical artists

   - Properties: id, name, resource_url, releases_url, sha256, dump_version, last_seen_dump, removed_from_discogs, removed_in_dump, projection_version, release_count\*, label_count\*, primary_genre\*
   - Relationships: MEMBER_OF (to band), ALIAS_OF (to primary)
   - \*Pre-computed by `compute_artist_stats()` (see [Pre-Computed Node Properties](#-pre-computed-node-properties))

1. **Label** - Record labels

   - Properties: id, name, sha256, dump_version, last_seen_dump, removed_from_discogs, removed_in_dump, projection_version, release_count\*, artist_count\*, genre_count\*
   - Relationships: SUBLABEL_OF (to parent label), HAS_STYLE\* (to Style)
   - \*Pre-computed by `compute_genre_style_stats()` (see [Pre-Computed Node Properties](#-pre-computed-node-properties))

1. **Release** - Album/single releases

   - Properties: id, title, year, country, media_families, formats†, sha256, dump_version, last_seen_dump, removed_from_discogs, removed_in_dump, projection_version
   - Relationships: BY (to Artist), ON (to Label), DERIVED_FROM (to Master), IS (to Genre/Style), ISSUED_ON (to Medium), CREDITED_TO (to Company)
   - `country` is the release's country as Discogs states it ([ADR 0011][adr-0011]), backed by a range index. See [Company credits and release country](../docs/company-credits.md)
   - †`formats` is the deprecated raw Discogs format names, retained for one minor version; `media_families` is the canonical replacement ([ADR 0007][adr-0007]). See [Database schema: the media graph model](../docs/database-schema.md) for the full deprecation note.

1. **Master** - Master recordings

   - Properties: id, title, year, sha256, dump_version, last_seen_dump, removed_from_discogs, removed_in_dump, projection_version
   - Relationships: BY (to Artist), IS (to Genre/Style)

1. **Genre** - Musical genres

   - Properties: name, release_count\*, artist_count\*, label_count\*, style_count\*, first_year\*, release_years\*, release_year_counts\*
   - \*Pre-computed by `compute_genre_style_stats()` (see [Pre-Computed Node Properties](#-pre-computed-node-properties))

1. **Style** - Musical styles (sub-genres)

   - Properties: name, release_count\*, artist_count\*, label_count\*, genre_count\*, first_year\*, release_years\*, release_year_counts\*
   - Relationships: PART_OF (to Genre)
   - \*Pre-computed by `compute_genre_style_stats()` (see [Pre-Computed Node Properties](#-pre-computed-node-properties))

1. **Medium** - Canonical physical or digital media a release was issued on

   - Properties: id, family, label
   - Relationships: IN_FAMILY (to MediaFamily)
   - Ids and labels come from the vendored media taxonomy ([ADR 0007][adr-0007]), so `vinyl_12` means the same thing here as in the relational store and the API

1. **MediaFamily** - The family a medium belongs to (`vinyl`, `optical`, `digital`, ...)

   - Properties: name

1. **Company** - Companies credited on the physical article (pressing plants, cutting rooms, mastering houses, distributors, rights holders)

   - Properties: id, name
   - Relationships: CREDITED_TO (from Release, with `role`, `role_category`, and `source` properties)
   - `id` is the Discogs company id as a string, or a `name:`-prefixed derived id for a company Discogs gives no id ([ADR 0011][adr-0011]). The issuing label is not a company credit; it stays `(:Release)-[:ON]->(:Label)`. See [Company credits and release country](../docs/company-credits.md)

1. **Person** - Credited personnel (producers, engineers, mastering engineers, session musicians, designers, managers)

   - Properties: name, credit_count\*, credit_count\_\<category\>\* (one per credit category)
   - Relationships: CREDITED_ON (to Release, with `role` and `category` properties), SAME_AS (to Artist, when Discogs artist ID matches)
   - \*Pre-computed by `compute_person_credit_counts()` (see [Pre-Computed Node Properties](#-pre-computed-node-properties))

1. **User** - Authenticated Discogs users (created by API syncer, not graphinator)

   - Properties: id
   - Relationships: COLLECTED (to Release), WANTS (to Release)

### Relationship Types

#### Created by discogs-graph-enricher

- `BY` - Release or Master performed by an artist
- `ON` - Release on a label
- `DERIVED_FROM` - Release is a pressing of a master recording
- `IS` - Release or Master classified as a genre or style
- `MEMBER_OF` - Artist is member of a group/band
- `ALIAS_OF` - Artist is an alias of another artist
- `SUBLABEL_OF` - Label is a sublabel of a parent label
- `PART_OF` - Style belongs to a genre
- `ISSUED_ON` - Release was issued on a medium (properties: `qty`, `source`). `source` records which provider asserted the edge and is part of the merge pattern, so each catalog writes and prunes only its own edges and the MusicBrainz enricher's edges over the same Medium nodes are left intact
- `IN_FAMILY` - Medium belongs to a media family
- `CREDITED_ON` - Person credited on a release (properties: `role`, `category`). `role` is part of the merge pattern, so a person credited under two roles is two edges to one release; `category` is the shared `common.credit_roles.categorize_role()` bucket. A re-imported release prunes the `[person, role]` credits its new version no longer lists, so a credit Discogs removed stops counting
- `CREDITED_TO` - Release credited to a company that made the physical article (properties: `role`, `role_category`, `source`). `role` and `source` are both part of the merge pattern, so a company credited under two roles is two edges to one node and each catalog writes and prunes only its own edges
- `SAME_AS` - Person is the same entity as an Artist (linked via Discogs artist ID)

A re-imported artist or label prunes the `MEMBER_OF`, `ALIAS_OF` and `SUBLABEL_OF` edges its new version no longer lists, on its own side only: `members`, `groups`, `aliases`, `parentLabel` and `sublabels`. The producer leaves a list out of a record when it is empty, so a missing key means the same as an empty list. Discogs states a membership and a label hierarchy at both ends, so each end writes its own flag on the edge (`listed_by_group` and `listed_by_member` on `MEMBER_OF`, `listed_by_parent` and `listed_by_child` on `SUBLABEL_OF`) and a record clears only its own. The edge is deleted when no flag is left: it exists while at least one end's latest record lists it, in whichever order the two records arrive. `ALIAS_OF` has one asserting record, so it needs no flag. `MEMBER_OF` is shared with the MusicBrainz enricher: an edge MusicBrainz claims (`source = 'musicbrainz'`) is never deleted here. When the last Discogs end drops it, it is marked `mb_created`, so MusicBrainz can delete it when it withdraws it too, and a Discogs write that asserts a membership removes `mb_created`. Readers match these edges by type; the flags are bookkeeping and no reader needs them.

#### Created by API Syncer

- `COLLECTED` - User has this release in their collection
- `WANTS` - User wants this release

### Canonical Media Projection

> 📖 For the authoritative description of the media graph model — including the
> source-scoped re-processing prune, the legacy fallback for events without `media`,
> and the `Release.formats` deprecation — see
> [Database schema: the media graph model](../docs/database-schema.md).

Every releases event carries an additive `media` block ([ADR 0007][adr-0007]). Both the single-record
and the batched write path run the same two Cypher statements from
`graphinator/media_projection.py`, so the two paths cannot drift apart:

1. A prune that deletes this release's `ISSUED_ON` edges whose target medium the new
   version of the record no longer asserts. It is scoped to `rel.source = "discogs"`, and
   it runs even when a release asserts no media at all — the empty keep-list is how the
   "all media removed" correction is applied.
1. A `MERGE` that creates the `Medium` and `MediaFamily` nodes, the `IN_FAMILY` edge, and
   the `ISSUED_ON` edge, then sets `qty` on it.

`source` is part of the `ISSUED_ON` merge pattern rather than a property set afterwards.
Medium nodes are shared across catalogs, so a release both this service and the
MusicBrainz enricher know about carries one edge per provider to the same node. Merging
on the medium alone would match whichever edge already existed and overwrite the other
catalog's assertion.

Two entries resolving to the same canonical medium become one edge whose `qty` is their
sum, because `ISSUED_ON` is keyed on (release, medium, source). A release whose formats
are all unmapped gets no edges and an empty `media_families`.

Events from a pre-cutover producer carry no `media` block. Rather than leave those
releases with a `formats` property and no medium edges, the service derives a best-effort
block from the raw format names and their descriptors with
`common.media.legacy_format_names_to_media`. That fallback reads flat names instead of
re-implementing the producer's mapping rules: this service is a consumer of the taxonomy,
not a second implementation of it.

### Canonical Company Credit Projection

> 📖 For the authoritative description of the company-credit graph model — including the
> derived id for a company Discogs gives no id, the pair-keyed prune, and why a record
> carrying no canonical block is left alone — see
> [Company credits and release country](../docs/company-credits.md).

Every releases event from a post-cutover producer carries an additive `companies` block
([ADR 0011][adr-0011]). Both the single-record and the batched write path run the same two
Cypher statements from `graphinator/company_projection.py`, so the two paths cannot drift
apart:

1. A prune that deletes this release's `CREDITED_TO` edges whose `[company id, role]` pair
   the new version of the record no longer asserts. It is scoped to
   `e.source = "discogs"`, and it runs for a release asserting an empty block — the empty
   keep-list is how the "all company credits removed" correction is applied.
1. A `MERGE` that creates the `Company` node and the `CREDITED_TO` edge, then sets
   `role_category` on it.

The keep-list is pairs rather than bare company ids because `role` is part of the merge
pattern: a plant that also distributed the record has two edges to one node, and dropping
one of those roles upstream has to delete exactly that edge.

Neither statement runs for a record that carries no canonical block — a pre-cutover event,
or one whose `companies` key still holds the raw Discogs list. Such a record is silent
about company credits rather than asserting it has none, and pruning on that silence would
delete credits a post-cutover event already wrote. Unlike media, there is no best-effort
fallback: the producer's role mapping is fixed by conformance fixtures, and re-deriving it
here would make this service a second implementation of it.

`Release.country` is written alongside, from the event's raw `country` string, in both
paths and in both the `ON CREATE` and `ON MATCH` branches of the single-record write.

## Processing Logic

### Queue Consumption

```python
# Consumes from four queues, named groovemap-discogs-graphinator-{entity}
DATA_TYPES = ["artists", "labels", "masters", "releases"]
```

### Transaction Management

- Uses explicit transactions for data integrity
- Batch processing for performance
- Automatic rollback on errors
- Connection pooling for efficiency

### Deduplication and ordering

- SHA256 hash stored on each node
- Skip processing if hash already exists
- A record without a `sha256` string, which the catalog-events v1 event schema
  requires, is dead-lettered: the gate has nothing to compare, and it would
  otherwise read as already up to date and be acknowledged without a write.
- Ensures idempotent operations
- `dump_version` (the YYYYMMDD dump a record was extracted from; discogs-ingestion
  v0.6.0 and later stamp it on every record, and the pinned catalog-events contract
  declares it, optional) stored on each node as the dump it was written from, beside
  `last_seen_dump`, the newest dump that delivered it. A copy older than the newer of
  the two is skipped and acknowledged, so a dead-letter replay or a delivery held
  across dumps cannot overwrite newer data or prune its edges, even after Discogs
  reverted an edit (h1, h2, then h1 unchanged: a replayed h2 is skipped). A record
  without `dump_version` keeps the hash gate, but cannot overwrite a node a versioned
  record wrote or confirmed; a changed one held back that way is logged as a warning
  and counted in `/health` (`unversioned_changes_skipped`). An unchanged node written
  before versions existed is only stamped. A malformed `dump_version` is dead-lettered.
- Within one batch, only one copy per id is written: the newest version, then the last
  delivered. Writing both would set the node from one copy and keep the edges of both.
- `projection_version` (the `PROJECTION_VERSION` in `graphinator/record_version.py` of
  the code that wrote the node) stored on each node. The hash covers the record's
  content, not the projection, so without it a fix to what the projection writes (an
  edge it now prunes, a stub name it now sets) never reached a record Discogs had not
  edited since. A node written by an older projection, or before the field existed,
  counts as changed: the next delivery of the record re-projects it even when its
  `sha256` is unchanged. The dump-version rules above still come first.
- **Raise `PROJECTION_VERSION` in any change that alters the nodes, properties or edges
  written for unchanged content.** The next import then re-projects every record once
  (the write cost of a full load, logged as "Re-projecting unchanged records an older
  projection wrote"), and later imports skip unchanged records again. The first import
  after version 1 shipped re-projects every node written before it. Version 2 gives
  `MEMBER_OF` and `SUBLABEL_OF` their per-end flags (above) and writes every reference id as
  text. The first import after the upgrade re-projects every artist, label, master and
  release once. An edge written before the flags carries none: the end that lists it sets
  its flag when re-projected, and an end that does not list it deletes it unless the other
  end's flag is set, so after both ends are re-projected, in either order, the edge is there
  exactly when one of them lists it. A reference an older version wrote under an integer id
  became a second node beside the real one: the re-projected release, artist or label
  prunes its edges to it, and the stub cleanup (above) deletes it once it has none, in the
  same import. A stub still holding an edge a record outside the dump left behind is kept.

### 🧹 Post-Extraction Cleanup

After all queues have been consumed, the graphinator performs cleanup and enrichment steps:

1. **Batch Queue Flushing** — Any remaining messages in batch queues are flushed to ensure no data is left unprocessed
1. **Stub Node Cleanup** — Removes Artist, Label, Master, and Release nodes that have no `sha256` property and no relationships, which are created as side effects of `MERGE` operations when referenced entities (e.g., artists, labels) haven't been ingested yet. A stub that still has edges is kept so a later dump can fill it in place
1. **Sentinel Master Cleanup** — Deletes the `(:Master {id: "0"})` node a graph loaded before the Discogs "no master" sentinel fix may still carry; a no-op on graphs built since
1. **Aggregate Stats Computation** — Runs `compute_genre_style_stats()` to pre-compute node properties (see below)
1. **Artist Stats** — Runs `compute_artist_stats()` to pre-compute each Artist's counts and primary genre (see below)
1. **Person Credit Counts** — Runs `compute_person_credit_counts()` to recount every Person's credits (see below)

> **Removed records are marked, never deleted.** Every delivered record, hash-skipped or not, is stamped `last_seen_dump`. The `removed_record_marking` maintenance step then sets `removed_from_discogs = true` and `removed_in_dump` on written Artist, Label, Master and Release nodes last seen in an older dump. It runs only once a dump is complete (all four `extraction_complete` signals and drained queues), skips a type none of whose records carry this dump's version, and a type whose `.dlq` is not empty is skipped with a warning (a dead-lettered record would look removed; replay the DLQ, do not purge it), and a record that reappears is unmarked on delivery. Statistics still count marked nodes. Readers should filter `removed_from_discogs`; that is a follow-up for readers, not done here.

### 📊 Pre-Computed Node Properties

After graph import of releases, the graphinator runs `compute_genre_style_stats()`, `compute_artist_stats()` and `compute_person_credit_counts()` to set aggregate properties directly on nodes. These pre-computed stats avoid expensive traversal queries at API request time.

**Genre nodes:**

| Property        | Description                                            |
| --------------- | ------------------------------------------------------ |
| `release_count` | Number of releases classified as this genre            |
| `artist_count`  | Number of distinct artists with releases in this genre |
| `label_count`   | Number of distinct labels with releases in this genre  |
| `style_count`   | Number of styles associated with this genre            |
| `first_year`    | Earliest release year for this genre                   |
| `release_years`, `release_year_counts` | Releases per year (see [Genre/Style release series](#genrestyle-release-series)) |

**Style nodes:**

| Property        | Description                                            |
| --------------- | ------------------------------------------------------ |
| `release_count` | Number of releases classified as this style            |
| `artist_count`  | Number of distinct artists with releases in this style |
| `label_count`   | Number of distinct labels with releases in this style  |
| `genre_count`   | Number of genres associated with this style            |
| `first_year`    | Earliest release year for this style                   |
| `release_years`, `release_year_counts` | Releases per year (see [Genre/Style release series](#genrestyle-release-series)) |

#### Genre/Style release series

The per-year release counts of every Genre and Style, which catalog-api's genre and style trends read instead of walking every release of the node (20.7M db hits and 3.9 s for Rock on the production host, against about 3 db hits for two properties). Two parallel integer lists:

| Property              | Type             | Content                                                                 |
| --------------------- | ---------------- | ----------------------------------------------------------------------- |
| `release_years`       | `LIST<INTEGER>`  | Every year with at least one of the node's releases, ascending, each `> 0` |
| `release_year_counts` | `LIST<INTEGER>`  | The number of the node's releases in the year at the same index         |

- The two lists always have the same length. `release_years[i]` pairs with `release_year_counts[i]`.
- A year with no releases is absent, not `0`. A reader that wants a continuous axis fills the gaps.
- A release with no `year`, or `year <= 0`, is left out of the series but counted in `release_count`, so `sum(release_year_counts) <= release_count`.
- Masters are not counted: only `(:Release)-[:IS]->` edges.
- A node with no dated release has two empty lists, and no `first_year`.
- `first_year` equals `release_years[0]`. All four properties (`release_count`, the two lists, `first_year`) are written in one statement, so they describe the same graph.

The series equals catalog-api's live traversal (`trends_genre` / `trends_style`: the node's releases, `year IS NOT NULL AND year > 0`, grouped by year, ordered by year). `tests/integration/test_real_neo4j_writes.py` runs that traversal verbatim against the stored series. To turn the series back into the rows the live query returns:

```cypher
MATCH (g:Genre {name: $name})
WHERE g.release_years IS NOT NULL
UNWIND range(0, size(g.release_years) - 1) AS i
RETURN g.release_years[i] AS year, g.release_year_counts[i] AS count
ORDER BY year
```

**Reading it safely.** `release_years` absent means the node has not been swept by code that writes the series (a graph stamped before `stats_version` 2, or the very first pass still running): fall back to the live traversal. The series is current for the whole graph once the newest `ExtractionCompletion` node has `maintained_at` and `stats_version >= 2` (see below). A deploy that raises `stats_version` refreshes the stats of the newest dump at start-up, Genre and Style included, so the series appears without waiting for the next dump. Like every stored stat, it can be one dump old while a new dump is importing.

**Label nodes:**

| Property        | Description                                            |
| --------------- | ------------------------------------------------------ |
| `release_count` | Number of releases on this label                       |
| `artist_count`  | Number of distinct artists on this label               |
| `genre_count`   | Number of distinct genres across this label's releases |
| `first_year`, `last_year`, `years_active`, `total_releases`, `peak_decade` | Longevity (see [Label longevity](#label-longevity)) |
| `longevity_rank` | The label's place in catalog-api's longevity ranking (see [Label longevity](#label-longevity)) |

#### Label longevity

Five integer properties on every Label, which catalog-api's `/api/insights/label-longevity` and the label page read instead of two traversals of every release of the label (1.2 s server time for Not On Label, id 1818, 762,594 releases):

| Property         | Content                                                                                               |
| ---------------- | ----------------------------------------------------------------------------------------------------- |
| `first_year`     | The earliest `year` among the label's releases with `year > 0`                                        |
| `last_year`      | The latest such year                                                                                  |
| `years_active`   | `last_year - first_year + 1`                                                                          |
| `total_releases` | The number of the label's releases with `year > 0` (not `release_count`, which counts every release) |
| `peak_decade`    | The decade, `(year / 10) * 10` in integer division, with the most dated releases; a tie goes to the earliest decade |

The definitions are those of catalog-api's `_LABEL_LONGEVITY_CYPHER` (`api/queries/insights_neo4j_queries.py`): `(r:Release)-[:ON]->(l)`, `r.year > 0`, Masters not counted. These five are written on every label, placeholders and unnamed stubs included; catalog-api's placeholder rule applies only to `longevity_rank`, below.

- A label with no dated release has `total_releases = 0` and no `first_year`, `last_year`, `years_active` or `peak_decade`. catalog-api's `total_releases > 0` filter drops it either way.
- Scalars rather than a per-year series: the label page needs only these five, and a series on 2.43M labels would be stored for nearly nobody's benefit.
- All of them are written in the same statement as `release_count`, from one walk of the label's releases grouped by year, so they describe the same graph. Each is written only when it differs.

**Longevity rank.** `longevity_rank` is the label's place, 1 to M, in catalog-api's label-longevity ranking, so graph-explorer can show "#N of M" on any label without ranking 2.43M labels per request. M, the number of ranked labels, is `label_longevity_rank_of` on the dump's `ExtractionCompletion` node (the one `maintained_at` and `stats_version` are on), not on each label, where one more ranked label would rewrite them all.

- **Ranked:** a label with a name, `total_releases > 0`, and not a placeholder by catalog-api's rule (`PLACEHOLDER_LABEL_IDS`, `PLACEHOLDER_LABEL_NAME` and `REAL_LABELS_NAMED_LIKE_PLACEHOLDERS`, carried in `graphinator/label_longevity_rank.py`). Every other label has no `longevity_rank`, and a label that stops qualifying loses it.
- **Order:** `years_active` descending, then `total_releases` descending, then `l.id` ascending as a string (so `'10'` ranks before `'9'`), exactly as `_LABEL_LONGEVITY_CYPHER` orders. The rank is ordinal: no gaps and no shared places, so `longevity_rank = N` is the Nth row `/api/insights/label-longevity` returns with placeholders left out.
- **When:** a global ranking cannot come from the keyed Label pages, so it runs once after the last Label page and before `stats_version` is stamped. One statement reads the ranked labels in order; a rank is written only when it changed, in batches of 10,000 per transaction, so a rerun on unchanged data writes nothing.
- **Pinned rule:** `contracts/label-placeholders/v1/source.json` pins the placeholder constants to a catalog-api commit, and `just check` fails when the module's differ from it. `just contract-upstream` compares the pin with catalog-api on GitHub at that commit and on `main`. When catalog-api changes its rule, change the constants, re-pin, and bump `STATS_VERSION`.
- Finding the label with a given rank, or listing the top N by rank, needs a range index on `Label.longevity_rank`, which belongs to `database-schema`. Reading one label's rank needs none.

**Reading it safely.** `total_releases` absent means the label has not been swept by code that writes longevity (a graph stamped before `stats_version` 3, or the pass still running): fall back to the live traversal. It is current for the whole graph once the newest `ExtractionCompletion` node has `maintained_at` and `stats_version >= 3`. A deploy that raises `stats_version` refreshes the newest dump at start-up, so the fields appear without waiting for the next dump. Like every stored stat, they can be one dump old while a new dump is importing. `longevity_rank` and `label_longevity_rank_of` need `stats_version >= 4` on that same node: below it, a label's rank may be absent or describe older stats, so rank live.

**Label style counts** — `(:Label)-[:HAS_STYLE {release_count}]->(:Style)`, one edge per style of the label's releases with no cap on styles. `release_count` is the number of the label's releases in that style. It is an edge rather than list properties so a reader can go from a style to the labels carrying it without scanning every Label. A label with no styles has no edges, and an edge for a style the label has lost is deleted by the next pass. The edges are derived from `ON` and `IS`, so they never keep an otherwise orphaned stub Label alive.

**Artist nodes** — `compute_artist_stats()`, read by Explore and `/api/network/cluster`:

| Property        | Description                                                                                                                                |
| --------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `release_count` | Number of distinct releases `BY` the artist; Masters are not counted                                                                       |
| `label_count`   | Number of distinct labels those releases are `ON`                                                                                          |
| `primary_genre` | The Genre on the most of those releases, every release counted; a tie goes to the alphabetically first name; absent when there is no genre |

Every Artist is computed the same way, with no cap and no sampling, so a placeholder such as Various (id 194, 1.36M releases) gets exact values too. An artist with no releases reads `0` for both counts.

**Reading these safely.** There is no placeholder value. On an Artist, `release_count` is written on every artist in the same transaction as `primary_genre`, so:

| `release_count` | `primary_genre` | Meaning                                  |
| --------------- | --------------- | ---------------------------------------- |
| present         | present         | The artist's primary genre               |
| present         | absent          | Computed: the artist has no genre        |
| absent          | absent          | Not reached yet: compute it live         |

`HAS_STYLE` has no per-label stamp. Its completeness marker is `stats_version` on the newest `ExtractionCompletion` node, the same node `maintained_at` is on. Read that node and no other, and trust the edges only when it has `maintained_at` and `stats_version >= 1`; otherwise compute live:

```cypher
MATCH (m:ExtractionCompletion)
RETURN m.stats_version AS stats_version, m.maintained_at IS NOT NULL AS maintained
ORDER BY coalesce(m.created_at, datetime({epochMillis: 0})) DESC
LIMIT 1
```

`stats_version` is written only after every genre, style, label and artist has been swept, and never after a failed or stopped sweep. A new dump's node withdraws the marker until that dump's own pass. Once the marker is set, a label with no edges has no styles. As with every stored stat, the edges can be one dump old between the start of an import and that dump's first `extraction_complete`, when its node appears.

A dump stamped before these stats existed gets them from a refresh at the next start, with no manual step. See [Stats refresh on a stamped dump](../docs/file-completion-tracking.md#stats-refresh-on-a-stamped-dump-stats_version).

**Person nodes** — `compute_person_credit_counts()`, read by the catalog-api role leaderboard and backed by the `person_credit_count*` range indexes in `database-schema`:

| Property                  | Description                                                                         |
| ------------------------- | ----------------------------------------------------------------------------------- |
| `credit_count`            | Number of distinct releases the person is `CREDITED_ON`, across every category      |
| `credit_count_<category>` | Number of distinct releases the person is `CREDITED_ON` with that `category`        |

There is one `credit_count_<category>` per category in the shared `common.credit_roles.ALL_CATEGORIES` vocabulary (`production`, `engineering`, `mastering`, `session`, `design`, `management`, `other`); the list is imported, not copied. Counts are per release, not per edge: a person credited as both Producer and Executive Producer on one release counts it once in `credit_count_production`, and a person who produced and mixed one release counts it once in `credit_count` and once in each of the two categories, so `credit_count` is not the sum of the categories.

Every property is written on every Person on every pass, and a category the person no longer has reads `0` — the property is never left absent or at its old value. A person whose credits were all removed keeps its node and reads `0` everywhere. The recount is a full one rather than incremental, so it reflects credits removed since the last import as well as those added, and is batched `PERSON_CREDIT_COUNT_BATCH_SIZE` (1000) people per inner transaction with the same halve-and-retry treatment under transaction-memory pressure as stub cleanup.

## Development

### Running locally

```bash
mise install
just setup
uv run discogs-graph-enricher
```

### Running Tests

```bash
# Run the repository checks
just --summary
just source-check
just check

# Run specific test
uv run pytest tests/test_graphinator.py -v
```

## Docker

Build and inspect the repository-owned image:

```bash
just image
docker image inspect discogs-graph-enricher:local
```

The release image is `ghcr.io/groovemap-music/discogs-graph-enricher`. Runtime
composition is owned by the `deployment` repository.

## Performance and query ownership

This service owns batch coordination and Discogs write projection. See the
[graph-writer performance guide](../docs/performance-guide.md) and
[Neo4j write-query design](../docs/query-performance-optimizations.md). Public API
read-query performance belongs to
[`catalog-api`](https://github.com/groovemap-music/catalog-api/blob/main/docs/performance-guide.md),
and index creation belongs to
[`database-schema`](https://github.com/groovemap-music/database-schema).

## Monitoring

- Health endpoint at `http://localhost:8001/health`
- Structured JSON logging to the console and, where writable, `/logs/discogs-graph-enricher.log` (override with `LOG_FILE`)
- OpenTelemetry metrics and traces pushed to a collector (see below); no `/metrics` scrape route
- Error tracking with detailed messages

### OpenTelemetry metrics

The service calls `common.telemetry.setup_telemetry("graphinator")` right after
`setup_logging`, `common.telemetry.start_event_loop_monitor()` from the loop `main()` runs on,
and `shutdown_telemetry()` on shutdown. With `OTEL_EXPORTER_OTLP_ENDPOINT` unset (the
default), telemetry installs no-op providers for both signals and the service behaves exactly
as it would without the `otel` extra — nothing is recorded, nothing is exported, startup is
unaffected. The two signals are independent: `OTEL_TRACES_EXPORTER=none` leaves metrics
flowing with no spans created. Both are pushed over OTLP/HTTP-protobuf; the service exposes no
Prometheus scrape endpoint (the health server's `/metrics` route stays disabled).

Domain instruments, recorded from the per-message handler (non-batch mode) and the batch
processor (`NEO4J_BATCH_MODE=true`, the default):

| Metric | Instrument | Attributes | Recorded by |
| --- | --- | --- | --- |
| `groovemap.pipeline.messages` | counter | `source=discogs`, `entity`, `outcome=processed\|skipped\|failed` | the per-message handler |
| `groovemap.pipeline.message.duration` | histogram, s | `source`, `entity` | the per-message handler |
| `groovemap.pipeline.batch.size` | histogram, `{items}` | `store=neo4j`, `entity`, `outcome=processed\|failed` | local `Neo4jBatchObserver` around `common.batch.AsyncBatchEngine` |
| `groovemap.pipeline.batch.flush.duration` | histogram, s | `store`, `entity`, `outcome` | local `Neo4jBatchObserver` around `common.batch.AsyncBatchEngine` |
| `groovemap.pipeline.consumers.active` | up-down counter | `source=discogs` | consumer start/stop across `main`, `_recover_consumers`, `cancel_all_consumers`, and `schedule_consumer_cancellation` |

`entity` is one of `artist`, `label`, `master`, `release`.

One more instrument is recorded locally because this service acks/nacks RabbitMQ
deliveries itself instead of going through `common.rabbitmq_resilient.process_message_with_retry`:

| Metric | Attributes |
| --- | --- |
| `messaging.client.consumed.messages` | `messaging.system=rabbitmq`, `messaging.destination.name`, `messaging.operation.name=process`, `error.type` on failure |

Everything else in the shared runtime conventions comes from the `groovemap-runtime`
wrappers already in use once telemetry is configured — no code here calls them directly:

| Metric | Emitted by |
| --- | --- |
| `db.client.operation.duration` | `AsyncResilientNeo4jDriver.session()`, on every `graph.session(...)` use |
| `groovemap.pipeline.reconnects` | `AsyncResilientRabbitMQ`, on each RabbitMQ reconnect |

`db.client.operation.duration` is in seconds, with the runtime's explicit bucket boundaries
from 0.1 ms to 60 s. It times the whole `graph.session(...)` block, not one statement, so a
session held longer than 60 s counts in the `+Inf` bucket. Data recorded with an earlier
`groovemap-runtime` pin used OpenTelemetry's default boundaries (first bounds 0, 5 and 10), so
nearly every observation fell in the first 0-5 s bucket and its percentiles are not
meaningful. Do not compute a percentile over a time range that spans the upgrade. These
boundaries do not apply to the `groovemap.pipeline.message.duration` and `groovemap.pipeline.batch.flush.duration` histograms. Those are recorded by this service with the same 0.1 ms to 60 s bounds, extended with 120 s, 300 s and 600 s so that a long Neo4j write lands in a finite bucket.

### Runtime metrics

`setup_telemetry` installs `opentelemetry-instrumentation-system-metrics` with the
process-scoped subset, so the service reports its own resource use without a line of code
here. No `system.*` host metric is collected — node-exporter owns the host.

| Instrument | Kind, unit | Attributes |
| --- | --- | --- |
| `process.cpu.time` | observable counter, s | `type=user\|system` |
| `process.cpu.utilization` | observable gauge, ratio | none |
| `process.memory.usage` | observable up-down counter, By | none |
| `process.memory.virtual` | observable up-down counter, By | none |
| `process.thread.count` | observable up-down counter | none |
| `process.open_file_descriptor.count` | observable up-down counter | none |
| `process.context_switches` | observable counter | `type=involuntary\|voluntary` |
| `cpython.gc.collections` | observable counter | `generation`, `cpython.gc.generation` |
| `groovemap.runtime.event_loop.lag` | histogram, s | none |

`groovemap.runtime.event_loop.lag` is the one that needs a call:
`start_event_loop_monitor()` runs in `main()` immediately after `setup_telemetry`, sampling
the loop every second. Every consumer, batch flush, and maintenance task shares that loop, so
it is the signal that explains a pipeline slowing down while Neo4j and RabbitMQ both look
healthy.

### Spans

Tracing follows the same env-var contract as metrics and shares
`OTEL_EXPORTER_OTLP_ENDPOINT`. W3C TraceContext propagation means a record's whole path —
`discogs-ingestion` reading the export, publishing to RabbitMQ, this service writing it into
Neo4j — is one trace.

| Span | Kind | Attributes | Opened by |
| --- | --- | --- | --- |
| `process {queue}` | `CONSUMER` | `messaging.system=rabbitmq`, `messaging.destination.name`, `messaging.operation.name=process`, `error.type` on failure | the per-message handler, from the `traceparent` in the AMQP headers |
| `flush neo4j {entity}` | `INTERNAL` | `db.system.name=neo4j`, `groovemap.entity`, `outcome=processed\|failed`, `error.type` on failure | local `Neo4jBatchObserver`, via `common.tracing.flush_span` |
| `{db.operation.name} neo4j` | `CLIENT` | `db.system.name`, `db.operation.name`, `error.type` on failure | `AsyncResilientNeo4jDriver`, nested under whichever span above is open |

The CONSUMER span is opened locally for the same reason
`messaging.client.consumed.messages` is: this service settles its own deliveries instead of
going through `common.rabbitmq_resilient.process_message_with_retry`, which is what would
otherwise open it. A message whose headers carry no readable `traceparent` starts a new trace
rather than failing the delivery.

A batch flush happens long after the deliveries it covers have been acknowledged, so each
pending message carries its delivery span's context and the flush span links back to at most
64 of them — a ten-thousand-record batch would otherwise carry ten thousand links into the
collector. Span names stay low-cardinality: the queue name comes from the consumer tag, never
a routing key, and no span carries a record id, a Cypher statement, or an exception payload.
A failure sets status `ERROR` with `error.type` and nothing else. Per-span call counts and
durations are derived by the collector's `spanmetrics` connector, never emitted here.

See [`docs/observability.md`](https://github.com/groovemap-music/deployment/blob/main/docs/observability.md)
in the `deployment` repository for the full cross-service metric catalog and dashboards.

## Error Handling

- Graceful handling of malformed messages
- Transaction rollback on failures
- Transient database failures use bounded retry and safe re-enqueue behavior
- A record Neo4j refuses is dead-lettered alone; the healthy records batched with it are written
- Shutdown cancels consumers before unsettled deliveries can be requeued
- Comprehensive exception logging

[adr-0007]: https://github.com/groovemap-music/design/blob/main/docs/adr/0007-canonical-media-taxonomy.md
[adr-0011]: https://github.com/groovemap-music/design/blob/main/docs/adr/0011-catalog-identifiers-and-manufacturing-credits.md
