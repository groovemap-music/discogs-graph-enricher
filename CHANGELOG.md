# Changelog

All notable changes to this repository will be recorded here by Commitizen from
Conventional Commits.

## v0.11.3 (2027-01-01)

### Release notes

#### Before you upgrade

- **Check `NEO4J_TLS_ENABLED` and `NEO4J_TLS_VERIFY` before redeploying.** The runtime now reads both strictly: `true`, `1`, `yes`, `on` and `false`, `0`, `no`, `off` in any case, and unset or blank keeps the default (TLS off, verify on). `NEO4J_TLS_ENABLED=on` used to be ignored and left Bolt in plaintext; it now turns TLS on, so Neo4j must accept encrypted Bolt. Any other value, such as `enable`, stops the service at start-up with an error naming the variable.
- **The first import after this release re-projects every artist, label, master and release once.** `PROJECTION_VERSION` is 2, so records Discogs has not edited are written again, with all their prunes: the write cost of a full load, logged as "Re-projecting unchanged records an older projection wrote". Later imports skip unchanged records again.
- **Order of deployment.** Run discogs-ingestion v0.6.1 or later: v0.6.0 and later stamp `dump_version` on every record, which this service relies on, and `DISCOGS_RELOAD_VERSION` (a re-import) needs v0.6.1. The run-keyed latch uses the `started_at` it has sent since v0.5.0. Deploy this release before or together with catalog-api v0.21.0, which hides records marked `removed_from_discogs`.
- **Coming from before v0.11.2?** Also follow the v0.11.2 and v0.11.1 sections below: use discogs-ingestion v0.6.0 or later, replay dead letters and never purge them, and expect the first load to rewrite every record.
- **musicbrainz-graph-enricher can keep running beside this release.** This service never deletes a `MEMBER_OF` edge that carries `source = 'musicbrainz'`: when the last Discogs end drops it, it marks it `mb_created`, so the MusicBrainz enricher can delete it when it withdraws it too, and a Discogs write that asserts a membership removes the mark. The released musicbrainz-graph-enricher v0.8.0 does not read the new flags, and the mark it does read, `mb_created`, is set and removed as before.
- **`MEMBER_OF` and `SUBLABEL_OF` edges carry which end lists them.** A membership or label hierarchy exists while at least one end's latest record lists it, and a record with no `members`, `groups`, `parentLabel` or `sublabels` key withdraws its own end, as discogs-ingestion leaves an empty list out. Existing edges get their flags during that import. Readers match these edges by type and need no change.
- **The MusicBrainz enricher pins this service's `MEMBER_OF` statements.** Re-pinning them (`scripts/pin-discogs-memberships.py` in musicbrainz-graph-enricher, from the commit that ships this release) is part of that service's own next release and does not hold this one up.
- **Nodes an older version wrote under an integer reference id are cleaned up by the same import.** Their edges are pruned when the records that referenced them are re-projected, and the stub cleanup then deletes the empty nodes.
- **A second import of the same dump version runs post-import maintenance once, after its own four markers.** The version's `ExtractionCompletion` node now records the run it describes (the marker's `started_at`, sent by discogs-ingestion since v0.5.0). The first marker of a newer run resets that node in place: signals start over and `maintained_at`, `stats_version` and the other stamps are cleared, so catalog-api computes live until the new run is stamped. A re-import (`DISCOGS_RELOAD_VERSION`) therefore refreshes stub cleanup, removed marking and statistics whether or not the first import was stamped, and a late marker of an older run is ignored. Maintenance checkpoints are keyed `<version>#<started_at>@stats-<N>` for a run with a `started_at`. Unfinished latch data from before this release is inherited only by a run that started before it. See [Re-importing a dump version](docs/file-completion-tracking.md#re-importing-a-dump-version).

#### Fixes

- **A long Neo4j outage no longer crashes the retry delay or strands messages.** The shared runtime (`groovemap-runtime` 0.3.3, was 0.1.0) doubled the retry delay on every failure in a row and overflowed at the 1025th, so `run_delivery` left the message unsettled and the batch engine dropped its batch. Now the delay stays at its cap however long the outage lasts, and a failing wait callback requeues the message without pacing. Redeploy to pick it up.

### Fix

- **projection**: one node per Discogs id, memberships kept by either end, removed catno cleared
- **latch**: key the extraction latch by run so a same-version re-import runs maintenance once
- **deps**: pin groovemap-runtime v0.3.3 so a long outage no longer strands messages
- **deps**: update urllib3 to 2.8.1, which fixes four security problems in 2.8.0 (among them CVE-2026-141414)

## v0.11.2 (2026-12-27)

### Release notes

#### Before you upgrade

- **Use discogs-ingestion v0.6.0 or later.** Those releases stamp `dump_version` on every data event, and this release relies on it. A replayed or late copy from an older dump no longer replaces newer data, including when an edit was reverted and then restored: the copy is compared with the newest dump that confirmed the record. A changed record that arrives without `dump_version` is held back rather than written. It is logged as a warning and counted in `/health` as `unversioned_changes_skipped`. A rising count means the producer has stopped stamping `dump_version`, so check the producer before anything else.
- **The v0.11.1 deployment notes still apply.** Deploy this release before or together with catalog-api v0.21.0. Replay dead letters and never purge them. The full notes are in the v0.11.1 section below, under "Before you upgrade".
- **A dead-letter count the broker does not report is retried, not read as empty.** Removed-record marking waits for a count it can read, so an unreadable count delays marking. It no longer marks records removed as though the dead-letter queue were empty.

### Fix

- **projection**: never let a replayed older record replace newer graph data
- **maintenance**: read a dead-letter count the broker does not report as unknown
- **contracts**: pin catalog-events from discogs-ingestion v0.6.1, which declares dump_version

## v0.11.1 (2026-12-27)

### Release notes

#### Before you upgrade

- **Deploy this release before or together with catalog-api v0.21.0.** That catalog-api release leaves records marked `removed_from_discogs` out of graph reads. With discogs-graph-enricher v0.11.0 still running, a record whose new copy failed to load is wrongly marked removed, and catalog-api v0.21.0 then hides it from those reads.
- **Replay dead letters; never purge them.** A replayed copy is stamped and clears a `removed_from_discogs` mark that v0.11.0 set on it, even when its content is unchanged. A purged record stays absent from the dump, and the next complete dump that finds the DLQ empty marks it removed.
- **Dead letters block removed-record marking for their type.** While a type's `.dlq` holds messages, nothing of that type is marked: the step logs a warning with the type and the DLQ count and moves on. An unreadable broker fails the step, and the step is retried. Leftover dead letters from before the upgrade block marking until they are replayed. A type skipped for one dump is marked by the next dump that completes with an empty DLQ.
- **The first Discogs load after upgrading from a release before v0.11.0 rewrites every record of the dump that the graph already holds.** Nodes written before v0.11.0 carry no `projection_version`, so the projection gate re-projects them even when their content is unchanged. Expect that load to take as long as a full load.
- **Known limit:** a dump version that already completed (`DISCOGS_RELOAD_VERSION` in discogs-ingestion) does not run post-import maintenance again, so removed-record marking does not run for it. `_is_extraction_maintained` skips a version that is already stamped.

#### Other changes

- The dead-letter depth check opens its own short-lived broker connection, so it does not disturb the consumer's idle state.
- `docs/database-resilience.md` and the graphinator README now describe removed-record marking and say replay, not purge.

### Fix

- **types**: satisfy mypy on the DLQ depth read
- **maintenance**: read the DLQ over its own connection, not the service's
- **maintenance**: say replay, not purge, and test the DLQ depth read on real RabbitMQ
- **maintenance**: never mark records removed while a type's DLQ holds dead letters

## v0.11.0 (2026-12-25)

### Release notes

#### Breaking changes

These changes need action from existing deployments and readers. Each item says what to do.

- **The service will not start without the Neo4j key constraints.** At startup it checks that the ten uniqueness constraints its `MERGE`s rely on exist: `id` on `Artist`, `Label`, `Master`, `Release`, `Medium` and `Company`, and `name` on `Genre`, `Style`, `MediaFamily` and `Person`. Before you upgrade, run the `database-schema` initializer against the same Neo4j; the pinned list is in `contracts/neo4j-schema/v1/constraints.json`. A database missing any of them exits with `Neo4j schema incomplete: missing ...`, naming each one.
- **`NEO4J_BATCH_MODE` accepts only the shared boolean tokens.** `true`, `1`, `yes` or `on` selects batch mode, and `false`, `0`, `no` or `off` selects the per-message path (case-insensitive); unset or blank means batch. Any other value stops startup. Before, only `true` selected batch mode, so `1`, `yes` and `on` ran the per-message path. If a deployment sets one of those to get per-message writes, change it to `false`.
- **A malformed or out-of-range numeric setting stops startup.** The integer settings must be whole numbers at or above their minimum: `STARTUP_DELAY`, `CONSUMER_CANCEL_DELAY`, `QUEUE_CHECK_INTERVAL`, `MARKER_CHECK_INTERVAL`, `STUCK_CHECK_INTERVAL`, `STARTUP_IDLE_TIMEOUT`, `IDLE_LOG_INTERVAL`, `NEO4J_BATCH_SIZE` (at least 1) and `NEO4J_BATCH_MAX_REQUEUES`. The seconds settings (`NEO4J_BATCH_FLUSH_INTERVAL`, `NEO4J_BATCH_MAX_HOLD_S` and `NEO4J_BATCH_MAX_WRITE_S`) must be finite numbers of 0 or more. The error names the setting. Fix the value; a blank value means the default. Negative values, which used to load, are now refused.
- **Records Discogs removed are marked, never deleted, and readers must filter them.** After a complete dump, the Artist, Label, Master and Release nodes that the dump no longer contains get `removed_from_discogs = true` and `removed_in_dump`. A record that returns is unmarked. Nothing is deleted for that. Filter out nodes with `removed_from_discogs = true` in every query and statistic that should not count them. Until you do, marked nodes still appear in queries and still count.
- **Artist and label edges that a re-import no longer lists are deleted.** When an artist or label is re-imported, the service deletes its own `MEMBER_OF`, `ALIAS_OF` and `SUBLABEL_OF` edges that the new version no longer lists. A `MEMBER_OF` edge that MusicBrainz claims is kept. If you cache these edges, re-read them after an import.

#### Other changes

- `just demo` runs the service end to end against throwaway, loopback-only Neo4j and RabbitMQ containers, publishes the contract fixture events and prints the resulting graph. It needs Docker.
- `/health` reports `starting` until Neo4j and RabbitMQ have each been verified. It reports `unhealthy` during a Neo4j write backoff or a broker outage; before, it reported `healthy` through both.
- The JSON codec is now `meteorjson`, replacing `orjson` 3.13.0, which has the advisories PYSEC-2026-4403 to PYSEC-2026-4406 and no fixed release. The image installs exactly the wheels `uv.lock` pins.

### Feat

- **demo**: add just demo to run the service end to end and show the graph
- **graphinator**: mark records Discogs removed, never delete them

### Fix

- **test**: read the real latch in the stats refresh integration tests
- **test**: start each integration test from an empty graph
- **security**: reject a bare carriage return in workflow files
- **build**: ship only tracked files in the sdist
- **graphinator**: reject a malformed number in a setting at startup, naming it
- **projection**: re-project unchanged records an older projection wrote
- **graphinator**: write both paths through one set of row builders and parse NEO4J_BATCH_MODE strictly
- **startup**: refuse to start without the Neo4j key constraints the MERGE keys rely on
- **health**: report starting until Neo4j and RabbitMQ are verified, unhealthy on backoff or broker loss
- **graphinator**: dead-letter a record that carries no sha256
- **graphinator**: dead-letter only the record Neo4j refuses, not its batch
- **graphinator**: withdraw artist and label relationships Discogs removed
- **packaging**: pin patched runtime and install exact locked wheels
- **security**: install patched JSON codec from locked hashes
- **graphinator**: stop an older copy of a record overwriting a newer one

### Refactor

- **graphinator**: move the extraction latch into its own module with one state object

## v0.10.1 (2026-12-07)

### Release notes

Shutdown is more reliable. On SIGTERM or SIGINT the signal handler now only records the request, so a signal that arrives during a stdout write no longer fails with "reentrant call inside <stdout>". The process still drains and exits gracefully, and the "Received signal" log line is written from the main loop instead. No configuration or deployment change is needed. This release publishes no new runtime dependency versions. This release publishes the discogs-graph-enricher image as a multi-platform image index covering linux/amd64 and linux/arm64, so one reference serves both architectures. Operators should pin the index digest, not a single-platform digest, in their deployment configuration.

### Fix

- **shutdown**: keep the signal handler free of I/O

## v0.10.0 (2026-12-01)

### Release notes

This release publishes the discogs-graph-enricher image as a multi-platform image index covering linux/amd64 and linux/arm64, so one reference serves both architectures. Operators should pin the index digest, not a single-platform digest, in their deployment configuration. The release workflow now also attests that index.

### Fix

- **image**: keep buildx discoverable in the isolated docker config
- **telemetry**: give pipeline duration histograms seconds-scale buckets
- **deps**: move groovemap-runtime to 8a2060f for seconds-scale db.client.operation.duration buckets

## v0.9.0 (2026-11-10)

### Release notes

After the last label_stats page and before the dump's stats_version is stamped, a new rank phase numbers every real label by catalog-api's label-longevity order: years_active desc, total_releases desc, then l.id as a string. Eligibility is the same as catalog-api's: a name, at least one dated release, and not a placeholder. Each label's rank is stored as `l.longevity_rank` (1..M). M is stored once, on the dump's ExtractionCompletion node, as `label_longevity_rank_of`. A label that is no longer eligible has its rank removed. Only changed ranks are written, in 10k-label transactions, so a rerun on unchanged stats writes nothing. STATS_VERSION is 4, so the first start after deploy runs one full stats sweep plus the rank phase (benchmarked locally at about 42 s for the first write and 5 s for a rerun, at the production host's label count). The rank read holds about 420 MB of Neo4j transaction memory and must finish inside the transaction timeout. The placeholder constants are pinned to catalog-api by a contract check. catalog-api will serve the rank once its node_label change ships. No database-schema dependency.

### Feat

- **stats**: store each real label's longevity rank and the ranked count

## v0.8.0 (2026-11-09)

### Release notes

Label nodes gain stored longevity fields computed in the existing label_stats walk: first_year, last_year, years_active, total_releases (dated releases, year > 0) and peak_decade (earliest decade on a tie), matching catalog-api's /api/insights/label-longevity definitions; a label with no dated release stores total_releases = 0 and none of the others. Documented in graphinator/README.md under "Label longevity". STATS_VERSION is 3, so the first start after deploy runs one full stats sweep; catalog-api reads the stored fields once the newest ExtractionCompletion has stats_version >= 3 and falls back to a live traversal otherwise. The label_stats step reads about 4-5% more (an estimated 15-25 s on a 165 s step); the overall sweep stays shorter than before v0.7.0. No schema dependency.

### Feat

- **stats**: store label longevity on Label

## v0.7.0 (2026-11-09)

### Release notes

Genre and Style nodes gain `release_years` and `release_year_counts`, parallel lists of releases per year (documented in `graphinator/README.md`, "Genre/Style release series"). The separate `first_year` statement is folded into the `release_count` walk, and paged maintenance steps keep `started_at` in their checkpoints and log `duration_seconds`. `STATS_VERSION` is now 2, so the first start after deploy runs one full stats sweep (Genre/Style/Label, then Artist), about 4-5 minutes of Neo4j reads on the reference catalog (261 s read-side, down from 305 s). No schema dependency.

### Feat

- **stats**: store per-year release series on Genre and Style

### Fix

- **release**: keep breaking changes below 1.0 with major_version_zero

## v0.6.2 (2026-11-06)

### Release notes

No schema change. A parked extraction_complete is now delivered within about a second, and `/health` lists `awaiting_extraction_complete`. Batch holds and writes are bounded through a long Neo4j outage.

### Fix

- **consumers**: deliver extraction_complete parked on a cancelled consumer
- **batch**: bound writes and size capacity from the engine's hold fixes
- **batch**: bound batch holds through a long Neo4j outage

## v0.6.1 (2026-11-05)

### Fix

- **person-names**: strip padding from a credit name before it keys a Person
- **redelivery**: stop malformed records hot-looping and bound every requeue
- **markers**: keep the consumer attached while a marker waits out a failure
- **markers**: pace end-of-type markers through a Neo4j failure and bound them

## v0.6.0 (2026-11-05)

### Operator notes

- **First start writes to Neo4j and needs operator go-ahead.** The first start after this deploy runs
  the `STATS_VERSION` 1 refresh on its own, with no manual step. Estimated on the production host: about 12 minutes and
  about 0.8 GB of store growth. Deploy it after the Discogs load has finished, and only with operator
  go-ahead. See `docs/file-completion-tracking.md`.
- **Publish nothing to graphinator's queues during the refresh.** An arriving catalog message stops the
  refresh between pages, and nothing retries it until the next restart or the next dump's pass.
- **Batch engine fix.** `groovemap-runtime` is pinned to `ecde48b`, which stops one busy queue starving
  every other queue's periodic flush and the memory growth that followed from it. The pin also carries
  the other runtime commits since the previous pin.

### Feat

- **maintenance**: refresh stats on a dump stamped by older code
- **maintenance**: precompute artist stats and label style counts

### Fix

- **projection**: bound Person names to what the unique index can hold

### Perf

- **maintenance**: compute Genre and Style counts with fewer traversals
- **projection**: prune a release batch's BY, ON, DERIVED_FROM and IS edges in one statement
- **projection**: merge each distinct Genre, Style and PART_OF pair once per batch
- **maintenance**: skip unchanged writes in Label and Person sweeps

## v0.5.0 (2026-11-04)

### Feat

- **graphinator**: stamp ExtractionCompletion.maintained_at when post-import maintenance completes

### Fix

- **docs**: export stub names with psql -At so quotes and backslashes stay valid JSON
- **graph**: name Artist and Label stubs from the release that references them
- **maintenance**: page and checkpoint the aggregate sweeps so they finish on the full graph

## v0.4.0 (2026-11-01)

### Feat

- **maintenance**: precompute per-category Person credit counts
- **graphinator**: read health port from HEALTH_PORT, default 8001

### Fix

- **graphinator**: preserve concurrent extraction signals durably
- **deps**: upgrade msgpack past CVE-2026-114613
- **graphinator**: exit 1 when startup gives up
- **deps**: upgrade filelock to 4.2.1 past CVE-2026-112940
- **deps**: upgrade certifi and opentelemetry-api past PYSEC-2026-4320 and CVE-2026-114603
- **graphinator**: treat master_id "0" as no master in every projection path
- **deps**: update urllib3 to 2.8.0 (#8)
- **consumers**: bound confirmed cancels and rearm extraction state

## v0.3.0 (2026-09-15)

### Feat

- **graph**: project companies, credit edges, and release country
- **batch**: adopt the shared Discogs runtime
- **telemetry**: trace deliveries and batch flushes, and sample loop lag

### Fix

- **ci**: accept commitizen's no-eligible-commits bump-preview state
- **deps**: bump python to 3.14.7-slim and dockerfile frontend to 1.27 (#1)
- **media**: preserve format qty in the legacy formats fallback

### Refactor

- **ci**: normalize validation recipes
- **batch**: isolate entity projections
- **graph**: separate entity projection

## v0.2.0 (2026-09-04)

### Feat

- **graph**: project canonical media as Medium and MediaFamily nodes
- **telemetry**: adopt common.telemetry and record pipeline metrics

### Fix

- **ci**: use public python libraries

### Refactor

- **graphinator**: adapt queue naming to the promoted single-source contract

## v0.1.1 (2026-08-31)

### Fix

- **ci**: accept release-boundary bump states and use Commitizen's supported files-only option

## v0.1.0 (2026-08-31)

The v0.1.0 workflow failed before publishing artifacts or images. The tag is
retained as an immutable record of that release attempt.
