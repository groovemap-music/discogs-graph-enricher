# discogs-graph-enricher

`discogs-graph-enricher` is the GrooveMap service that consumes versioned Discogs
catalog events and projects them into Neo4j. It owns the Discogs-derived artist,
label, master, release, genre, style, media, and credit nodes and the relationships
between them. It does not download Discogs exports or serve the public API.

```mermaid
flowchart LR
    ING[discogs-ingestion] -->|groovemap-discogs.* events| RMQ[(RabbitMQ)]
    RMQ --> DGE[discogs-graph-enricher]
    DGE -->|idempotent batch writes| NEO[(Neo4j)]
    DGE -->|health :8001 and structured logs| OPS[operators]
```

## Quick start

Audience: engineers working on this service. Operators should start from the image
described under [Operations](#operations).

```bash
mise install          # pinned Python, uv, just, gitleaks
just setup            # install locked dependencies
just check            # full local gate; needs no RabbitMQ or Neo4j

# Initialize Neo4j once with the pinned database-schema (see below), then run the consumer
# against a reachable RabbitMQ and that Neo4j
RABBITMQ_HOST=localhost NEO4J_HOST=localhost \
  NEO4J_USERNAME=neo4j NEO4J_PASSWORD=groovemap \
  uv run discogs-graph-enricher
curl http://localhost:8001/health
```

The service does not create Neo4j schema. Before the first start, run the
[`database-schema`](https://github.com/groovemap-music/database-schema) initializer (its
`database-schema` command) against the same Neo4j. At startup the service checks that the key
uniqueness constraints its `MERGE`s rely on exist (`Artist`, `Label`, `Master`, `Release`, `Medium`,
`Company` on `id`; `Genre`, `Style`, `MediaFamily`, `Person` on `name`) and exits with
`Neo4j schema incomplete: missing ...` naming any that do not. Without them, concurrent flushes could create
duplicate nodes. The pinned list is in
[`contracts/neo4j-schema/v1/constraints.json`](contracts/neo4j-schema/v1/constraints.json).

`NEO4J_HOST`, `NEO4J_USERNAME`, and `NEO4J_PASSWORD` are required. RabbitMQ defaults to
host `rabbitmq`, port `5672`, user `groovemap`, and password `groovemap`; override the
`RABBITMQ_*` variables for a local broker. RabbitMQ's built-in `guest` user only accepts
loopback connections, so a stock broker needs a matching user, or set `RABBITMQ_USERNAME`
and `RABBITMQ_PASSWORD` to existing credentials:

```bash
rabbitmqctl add_user groovemap groovemap
rabbitmqctl set_permissions -p / groovemap ".*" ".*" ".*"
```

See the
[configuration reference](graphinator/README.md#configuration) for all settings.

### See it work

```bash
just demo             # needs Docker and the pinned neo4j and rabbitmq images
```

`just demo` starts a throwaway Neo4j and RabbitMQ (the images `just test-integration` pins, on
loopback only, removed on exit), applies the pinned schema, runs the service, publishes the
`groovemap.catalog-events` contract's fixture events (an artist, label, master and release, each
followed by its `file_complete`), and prints the node counts by label and what the fixture release
links to. The events normally come from `discogs-ingestion`; this stands in for it.

## Inputs and outputs

The service consumes the `artists`, `labels`, `masters`, and `releases` queues from
the promoted [`groovemap.catalog-events` v1 contract](contracts/catalog-events/v1/contract.json).
Each data event must match the contract's promoted
[event schema](contracts/catalog-events/v1/schemas/event.schema.json), which requires
`id` and `sha256`; a record missing either is dead-lettered.
It also handles `file_complete` and `extraction_complete` control messages. Exchange
and queue names are generated from that contract rather than duplicated in application
code.

Neo4j writes follow the promoted
[`groovemap.persistence` compatibility contract](contracts/persistence/v1/compatibility.json).
Record hashes make repeated deliveries idempotent. Once every queue has reported
completion for the same extraction version, the service flushes pending batches,
removes unresolved stub nodes, and refreshes aggregate graph statistics.

### Records Discogs removes are marked, not deleted

Nothing is ever deleted for being absent from a dump. Every record the service receives,
including ones the hash check skips, gets `last_seen_dump` set to its dump version. When a
dump is complete (all four `extraction_complete` signals arrived and the queues drained),
post-import maintenance sets `removed_from_discogs = true` and `removed_in_dump` on written
nodes last seen in an older dump. A partial or failed dump never marks anything, and a record
that returns in a later dump has the mark cleared. Marking relies on `dump_version`, which
discogs-ingestion v0.6.0 and later stamp on every record and the pinned catalog-events
contract declares: a type with no record stamped for the dump is not marked at all.

Readers must filter on `removed_from_discogs`: that follow-up is theirs, and until it is done
marked nodes still appear in queries, and merged or deleted releases still count in every
statistic.

### Replayed and reordered records never replace newer data

Each node records the dump it was written from and the newest dump that delivered it. A
copy from an older dump (a dead-letter replay, a delivery held across dumps) is skipped and
acknowledged, edges included. A changed record that carries no `dump_version` cannot replace
a versioned node either; the service logs a warning and counts it in `/health`
(`unversioned_changes_skipped`), since it means a producer stopped stamping the field.

### Retained technical identifiers

Some identifiers intentionally remain stable across the repository extraction:

- `graphinator` is the Python import package, the v1 catalog-contract consumer key,
  and the default OpenTelemetry `service.name` retained for compatibility. The
  consumer key preserves durable queue names such as
  `groovemap-discogs-graphinator-artists`; renaming those queues requires a coordinated
  contract migration so in-flight messages are not stranded. It is not the service,
  image, health identity, log identity, or ephemeral RabbitMQ consumer tag.
- `groovemap-discogs` is the versioned AMQP exchange prefix shared with
  `discogs-ingestion`.

## Telemetry

The service pushes OpenTelemetry metrics and traces to a collector over OTLP/HTTP-protobuf and
serves no Prometheus scrape route. Configuration is standard OpenTelemetry environment
variables only; with `OTEL_EXPORTER_OTLP_ENDPOINT` unset nothing is recorded and nothing is
exported. Domain metrics cover per-message and per-batch pipeline work, the process's own CPU,
memory, threads, and garbage collection arrive with the runtime instrumentation, and event-loop
lag is sampled once a second. Each delivery is processed inside a `process {queue}` CONSUMER
span joined to the trace `discogs-ingestion` started, and each Neo4j batch flush is a
`flush neo4j {entity}` span linked to the deliveries it wrote. See the
[service reference](graphinator/README.md#opentelemetry-metrics) for the instrument and span
catalog.

## Failure and drain behavior

- Transient Neo4j failures are retried with bounded backoff, and a record that keeps
  failing reaches the dead-letter queue at a stated bound.
- A record Neo4j refuses is isolated: each failed write halves the batch, down to the one
  failing record, and only that record is dead-lettered. The healthy records in the same
  batch are written and acknowledged. See
  [replaying a dead-letter queue](docs/database-resilience.md#replaying-a-dead-letter-queue)
  for getting dead letters back once the cause is fixed.
- Shutdown first cancels consumers, then drains or safely re-enqueues in-flight work;
  a delivery is never negatively acknowledged while its consumer is still subscribed.
- Pending batch writes are drained before the Neo4j driver closes. Detached
  post-import maintenance is cancelled on shutdown and can be repeated safely.
- Delivery settlement and Discogs batch lifecycle are shared through the immutable
  `groovemap-runtime` `common.delivery` and `common.batch` contracts. Fix lifecycle
  defects there once; keep Discogs normalization, Neo4j projection and exception
  mapping, telemetry, QoS, completion state, and maintenance in this repository.

The historical failure modes are guarded by the shutdown-delivery-churn, file-completion,
batch-drain, and transient-classification regression suites. See
[consumer cancellation](docs/consumer-cancellation.md),
[file completion tracking](docs/file-completion-tracking.md), and
[database resilience](docs/database-resilience.md) for the operating contracts.

## Operations

The container image is `ghcr.io/groovemap-music/discogs-graph-enricher`. The process
runs as a non-root user, writes structured logs under
`/logs/discogs-graph-enricher.log` in the container (set `LOG_FILE` to relocate the file or
leave it empty to disable it; when the file cannot be opened, as when running locally without
`/logs`, the service logs to the console with one warning), and exposes health on port `8001` (the graph-enricher health role port; set `HEALTH_PORT` to override, and an invalid value fails startup). Deployment owns
runtime composition and credentials; this repository owns the image and its application
contract.

This consumer makes no HTTP requests to Discogs and therefore emits no Discogs
`User-Agent`. Discogs HTTP identity belongs to the upstream `discogs-ingestion`
service. Application, image, health, and log identity here use GrooveMap and
`discogs-graph-enricher`; the retained telemetry default is documented above and can
be overridden with `OTEL_SERVICE_NAME`.

## Development

This service consumes `groovemap-runtime` from `groovemap-music/python-libraries`; the
lockfile records the reviewed immutable revision.

```bash
mise install
just setup
just --summary
just source-check
just check
just test-integration
just image
```

`just source-check` runs the locked Ruff formatter and linter plus promoted-contract
verification. `just check` adds types, coverage, secret scanning, package and install
checks, licenses, and a version-bump preview. It uses mocked Neo4j and RabbitMQ
boundaries and never opens a network connection. `just test-integration` requires Docker;
it starts a disposable, loopback-only Neo4j container, runs representative graph writes,
the multi-genre taxonomy and company-credit correction regressions, and the shared batch
engine's retry, poison-isolation, and shutdown-drain paths, and removes the container
and its data on exit. CI invokes this explicit integration tier on pull requests. Live load and
deployment checks remain separate. See the
[service reference](graphinator/README.md) for configuration and the graph data model.

Every repository the build fetches is public: `groovemap-music/python-libraries` (the
`groovemap-runtime` dependency) and `groovemap-music/automation` (the pinned CI workflows
and publication-hygiene script). Installing, building, and checking this service need no
GitHub credentials, and CI passes none for dependencies. The token rule applies to CI only:
if CI ever has to read a private cross-repository dependency, it authenticates with a
narrowly installed GitHub App and a short-lived token, never a personal access token.

## Contracts

- Catalog-event contract: v1, promoted byte-for-byte from `discogs-ingestion`.
- Persistence compatibility: v1, promoted from `database-schema`.
- Runtime attestation: `contracts/runtime/v1/source.json` records the immutable
  `groovemap-runtime` commit and tree that `pyproject.toml` pins.

`just source-check` verifies both promoted files and the generated Python binding by
SHA-256, and checks that the runtime attestation matches the `groovemap-runtime` source
pin and the persistence contract's tested baseline. There are no cross-repository
relative imports or generated writes.

## Release and license

This repository versions one service wheel and container image. Commitizen reads the PEP
621 version and uses annotated `v$version` tags. Dry runs do not tag, push, publish, or
release.

The current tree is MIT licensed by owner decision. Historical revisions retain their
then-applicable license.

## Documentation

See the [documentation index](docs/README.md) and the
[graphinator reference](graphinator/README.md) for the full graph data model,
including [the media graph model and the `Release.formats` deprecation](docs/database-schema.md)
and [company credits and release country](docs/company-credits.md).
