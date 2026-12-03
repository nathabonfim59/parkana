# Architecture

Parkana is a log store with a Loki-compatible HTTP API. Collectors push logs
to it as they would to Loki, over the Loki push API or OTLP; Parkana stores
them as Parquet files in a local directory or an S3-compatible object store,
and Grafana reads them through its built-in Loki datasource. Queries are LogQL,
compiled to DuckDB SQL over the Parquet files, plus a read-only SQL endpoint
over the same data.

It is one Go binary. The parts that would be separate services elsewhere
(ingester, querier, compactor) are roles of that binary, and they share
nothing in memory: they meet only in the object store, the catalog and over
HTTP. This page shows how the roles fit together and how a log line travels
in and out. The details are in [ingest](ingest.md), [storage](storage.md),
[catalog](catalog.md), [compactor](compactor.md) and [query](query/index.md).

## Roles

[`-roles`](configuration.md#roles-http-and-logging) chooses the roles a
process runs. The default `all` runs every implemented role in one process.

| role | does | serves |
|---|---|---|
| `ingester` | accepts pushes, writes the WAL, flushes local Parquet, uploads objects and adds them to the catalog | `POST /loki/api/v1/push`, `POST /v1/logs`, `GET /internal/ingest/tail` |
| `querier` | answers LogQL and SQL over the catalog's files, live tail | the Loki read API, `GET /loki/api/v1/tail`, `POST /api/v1/sql` |
| `compactor` | merges small files, applies retention, deletes unreferenced objects, builds missing sidecars | no routes |
| `scheduler` | reserved for materialized views; not implemented | no routes |

The scheduler has no implementation: a process that is asked to run it logs
`role not implemented yet; skipping` and runs the other roles. Every process
serves `/ready`, `/metrics` and `/loki/api/v1/status/buildinfo`; processes
with an ingester or a querier also serve the pipeline API
(`/api/v1/pipelines`). A Loki route whose role does not run in the process
answers 501, for example a push sent to a querier-only process.

## What roles share

Roles talk to each other only through:

- the object store, where the ingester and the compactor write Parquet files
  and sidecars and the querier reads them;
- the catalog, where the ingester and the compactor record files, the querier
  lists them, and every role reads pipeline definitions;
- HTTP, for live tail: the querier subscribes to the ingesters'
  `/internal/ingest/tail`.

No role reads another role's memory. The querier does not see what the
ingester holds in memory or on local disk; that is why data is queryable only
after upload (see [visibility](ingest.md#visibility)). The same design lets the
roles run as separate processes, as long as every process opens the same
object store and the same catalog. A SQLite file can be shared by processes
on one machine; only the Postgres catalog, which is new in 1.2.0, can be shared
across machines, and a memory catalog lives in one process only. Two
processes with separate catalogs on one object store lose data: the
compactor deletes the objects its catalog does not list (see
[orphan collection](compactor.md#orphan-collection)). With split processes,
point each querier at every ingester with
[`-tail.ingester-urls`](configuration.md#live-tail).

```mermaid
flowchart LR
  accTitle: The three roles and what they share
  accDescr: Agents push to the ingester. The ingester and the compactor write the object store and the catalog; the querier reads both, gets new entries straight from the ingester for live tail, and answers Grafana. With `-roles=all` the three roles run in one process.
  %% icon agents=agent ingester=ingest compactor=compact querier=query store=store catalog=catalog grafana=metrics
  agents["Alloy, Promtail<br>OTel Collector"]:::ext
  ingester["ingester<br>WAL, memtable"]:::subject
  compactor["compactor"]
  querier["querier"]
  subgraph shared [shared storage]
    store[("object store<br>Parquet + sidecars")]
    catalog[("catalog<br>files, pipelines")]
  end
  grafana["Grafana<br>LogQL, SQL"]:::ext
  agents --> ingester
  ingester -.->|live tail| querier
  ingester --> store
  ingester --> catalog
  compactor --> store
  compactor --> catalog
  store --> querier
  catalog --> querier
  querier ==> grafana
```

## Ingest path

```mermaid
flowchart TD
  accTitle: Ingest path
  accDescr: A push is decoded and checked, rewritten by the ingest pipelines and appended to the tenant's WAL, which answers 204 and feeds live tail. Memtable generations become local Parquet, which is merged into an object with its search sidecar; the catalog row makes it queryable.
  %% icon push=download pipes=pipeline wal=logs ack=check tail=live mem=stream parquet=file store=store cat=catalog q=search
  push["push<br>/loki/api/v1/push, /v1/logs"]:::ext
  pipes["ingest pipelines<br>per stream"]
  wal["WAL<br>per tenant"]:::subject
  ack["204"]:::ext
  tail["live tail"]:::ext
  mem["memtable<br>generation"]
  parquet["local Parquet<br>stream and UTC hour"]
  store[("object store<br>data, then sidecar")]
  cat["catalog row"]
  q["queryable"]:::ext
  push -->|decode, limits| pipes
  pipes --> wal
  wal -->|fsync| ack
  wal -.-> tail
  wal --> mem
  mem -->|-ingest.flush-interval| parquet
  parquet -->|-ingest.upload-min| store
  store --> cat
  cat ==> q
```

The push is decoded and checked, then the ingest pipelines may rewrite or drop
entries and choose the stream. The entry goes to the tenant's WAL and memtable;
the 204 means the push survives a crash as [`-wal.sync`](configuration.md#wal)
promises. Generations become local Parquet files, and the uploader merges a
stream's files per hour into one object, puts its sidecar next to it and adds
it to the catalog. Every step is recorded in a manifest so a crash at any
point resumes without loss or duplicate keys. See [ingest](ingest.md).

## Query path

```mermaid
flowchart LR
  accTitle: Query path
  accDescr: A LogQL query is parsed in Go into a plan.Selection. The catalog lists the live files in the time range, which the label summaries and search sidecars prune. The files come from the object cache or straight from disk, DuckDB reads them, and the read pipelines and the remaining LogQL stages run in Go before the JSON answer.
  %% icon logql=search sel=table cat=catalog cache=download duck=store pipes=pipeline stages=code json=code
  logql["LogQL<br>query, query_range"]:::ext
  sel["plan.Selection<br>matchers, filters, range"]
  cat[("catalog<br>live files")]
  cache["object cache<br>or files in place"]
  duck["DuckDB<br>over Parquet"]:::subject
  pipes["read pipelines"]
  stages["LogQL stages<br>in Go"]
  json["JSON"]:::ext
  logql -->|parse| sel --> cat
  cat -->|prune| cache --> duck --> pipes --> stages ==> json
```

LogQL compiles to an internal plan, and the plan to DuckDB SQL: the parts
storage can answer (stream matchers, line filters, time range, order, limit,
count and byte buckets) run in DuckDB, the rest (parsers, label filters,
formatting, most metric functions) in Go. The SQL endpoint uses the same
storage path with its own sandboxed DuckDB per request. See [query](query/index.md)
and [SQL](query/sql.md).

## Compactor

The compactor merges the small files of each stream and UTC hour into files
of up to [`-compactor.target-size`](configuration.md#compactor), swaps them in
the catalog atomically, keeps the replaced objects for
`-compactor.delete-delay` so running queries finish, applies retention,
deletes objects the catalog does not reference and builds missing search
sidecars. Run it in exactly one process per catalog. See
[compactor](compactor.md).

## Live tail

Live tail does not go through storage. The querier holds the client's
WebSocket (`GET /loki/api/v1/tail`) and opens one NDJSON stream per ingester
on `GET /internal/ingest/tail`; each ingester sends the lines it acknowledges,
and the querier filters them with the LogQL query and forwards them. A tail
therefore shows lines seconds after the push, while queries see them only
after upload. See [live tail](query/tail.md).

## Tenancy

Parkana is single tenant. `X-Scope-OrgID` must be absent or `default`;
any other value answers 401, and `-multi-tenant` stops startup with
`-multi-tenant is not supported yet`. The tenant is still part of every path
and key: WAL directories (`<data.dir>/wal/default/`), local Parquet
(`<data.dir>/parquet/default/`), object keys (`default/logs/...`), catalog
rows and cache keys all carry it, so turning multi-tenancy on later needs no
data migration.

## Durability model

Parkana does not replicate data. An acknowledged push is in the WAL on the
ingester's disk (fsynced with `-wal.sync=always`) until it is uploaded; after
that, the object store's durability applies. Everything Parkana reports as
durable on local disk is fsynced together with the directories that make it
reachable. Keep `-data.dir` on a persistent disk.
