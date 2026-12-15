# LogQL and Grafana compatibility

This page records what Grafana sends to a Loki-compatible datasource, what
Parkana answers, and how the comparison corpus proves it.

Status for release 1.0.0: on the release commit the 112-entry Loki comparison
(`scripts/e2e-phase2.sh --full`, against Loki 3.7.9) is 112/112 equal, and the
OTLP comparison (`scripts/e2e-phase4-otlp.sh --full`) is 49/49 equal for every
transport. Each row below keeps its own evidence status; no row claims
compatibility beyond what its evidence covers. Log queries select
`[start, end)` like Loki: a line stamped exactly at `end` is not returned.

Live tail has its own page, [Live tail](tail.md). The comparison corpus, the
evidence of each run and the primary sources are in
[Loki comparison](../development/loki-comparison.md). Which query shapes
prune files, and which read every file of a stream, is in
[Query best practices](best-practices.md).

## Status vocabulary

| Status | Meaning |
|---|---|
| Source-verified | The exact request shape was read in the pinned primary source. This is evidence about the client, not proof that Parkana answers it correctly. |
| Engine-tested | Implemented and covered by unit/integration tests in the engine; not yet proven equal in a live run. A feature may have been exercised live with known divergences. |
| Live-verified | The same request was answered by both Loki and Parkana with equal semantics. Applies only to the paths a run exercised; Grafana-rendered captures are supporting evidence recorded separately. |
| Planned | Accepted design, implementation and tests still outstanding. |
| Deferred | Recognized LogQL syntax that must return `400` with a clear unsupported message (`plan.ErrUnsupported`). |

Target stack:

- Grafana **13.3.0**.
- External Loki datasource plugin **grafana/grafana-loki-datasource v13.2.5**
  (published 2026-10-29), installed synchronously with plugin auto-update
  disabled. Each e2e run must record the runtime plugin version from Grafana's
  plugin API next to the Grafana version.
- Loki **3.7.9** remains the side-by-side comparison baseline.

Grafana core no longer bundles the Loki datasource implementation; core points
at the external plugin (`public/app/features/loki-helpers/README.md` in
Grafana 13.3.0). Request shapes therefore come from the plugin tag, not from
Grafana core.

## How a request reaches Loki

Two plugin paths produce HTTP requests:

1. Data queries (`query_range`, `query`) go through the Grafana backend
   plugin. `makeDataRequest` builds them in
   [`pkg/loki/api.go#L46-L107`](https://github.com/grafana/grafana-loki-datasource/blob/v13.2.5/pkg/loki/api.go#L46-L107).
2. Metadata and browser queries (`labels`, `label/<name>/values`, `series`) are
   frontend resource calls. The backend prefixes the relative path with
   `/loki/api/v1/`
   ([`pkg/loki/loki.go#L127-L171`](https://github.com/grafana/grafana-loki-datasource/blob/v13.2.5/pkg/loki/loki.go#L127-L171)).

Only the parameters below reach Loki under the plugin's own names. The
plugin's `queryType`, `supportingQueryType`, `refId`, `maxLines` and `expr`
are query-model fields: they select an endpoint or a header. The dashboard
time range is not sent under a model name; it becomes `start`/`end` (range) or
`time` (instant).

### Shared data-query parameters

From `makeDataRequest` (`api.go#L46-L107`):

- `query`: the LogQL expression.
- `direction`: always sent. The backend defaults to `backward` when the query
  model has no direction
  ([`pkg/loki/parse_query.go#L85-L100`](https://github.com/grafana/grafana-loki-datasource/blob/v13.2.5/pkg/loki/parse_query.go#L85-L100)).
- `limit`: sent only when the model's `maxLines` is greater than zero. The
  plugin default is 1000
  ([`src/datasource.ts#L109-L110`](https://github.com/grafana/grafana-loki-datasource/blob/v13.2.5/src/datasource.ts#L109-L110),
  [`src/datasource.ts#L166`](https://github.com/grafana/grafana-loki-datasource/blob/v13.2.5/src/datasource.ts#L166));
  the normal data-query path fills it in
  ([`src/datasource.ts#L332-L343`](https://github.com/grafana/grafana-loki-datasource/blob/v13.2.5/src/datasource.ts#L332-L343)).
  Do not assume `limit` is present on every request: a request without
  `maxLines` sends none.
- `X-Loki-Response-Encoding-Flags: categorize-labels` is always set on data
  queries (`api.go#L107`).
- `X-Scope-OrgID` is set from Grafana's tenant metadata when present
  ([`api.go#L359-L384`](https://github.com/grafana/grafana-loki-datasource/blob/v13.2.5/pkg/loki/api.go#L359-L384)).
- `X-Query-Tags: Source=<value>` is set for supplementary queries. The logs
  volume value is `logvolhist`
  ([`api.go#L336-L357`](https://github.com/grafana/grafana-loki-datasource/blob/v13.2.5/pkg/loki/api.go#L336-L357)).

### Range queries

`GET /loki/api/v1/query_range` (`api.go#L66-L82`):

- `start` and `end`: decimal Unix **nanoseconds** (`UnixNano`).
- `step`: always sent, as integer milliseconds plus `ms`, for example
  `5000ms`. It is derived from the panel interval and time range; Loki ignores
  it for log-producing queries but the plugin sends it regardless. The corpus
  pins the equivalent duration forms `5s` and `1m`, which Loki parses
  identically.
- plus the shared `query`, `direction` and optional `limit`.

Concrete Explore logs request (bounds and step illustrative):

```text
GET /loki/api/v1/query_range?direction=backward&end=1793754000000000000&limit=1000&query=%7Bservice_name%3D%22api%22%7D&start=1793750400000000000&step=5s
X-Loki-Response-Encoding-Flags: categorize-labels
```

### Instant queries

`GET /loki/api/v1/query` (`api.go#L83-L87`):

- `time`: decimal Unix nanoseconds, taken from the query range end.
- plus `query`, `direction` and optional `limit`.
- **No** `start`, `end` or `step` is sent.

```text
GET /loki/api/v1/query?direction=backward&limit=1000&query=sum+by+%28level%29+%28count_over_time%28%7Bservice_name%3D%22corpus%22%7D%5B5m%5D%29%29&time=1793754000000000000
```

## Explore logs

A normal Explore logs pane is the range request above. The expression is the
user's selector plus optional pipeline; `direction`, `limit` and `step` are
added by the plugin. Parkana must accept the full request, apply the pipeline,
then order and limit globally as Loki does.

Corpus entries: `logs-base-api-range`, `logs-base-web-line-filter`,
`logs-job-only-legacy`, `logs-corpus-json-parser-filter`,
`logs-corpus-logfmt-line-filter`, `logs-corpus-plain-regexp`; all six
returned `EQUAL` in the integrated run (see
[Unverified and next evidence](../development/loki-comparison.md#unverified-and-next-evidence)).

## Logs volume histogram

The plugin's Explore histogram path is **not**
`/loki/api/v1/index/volume` in v13.2.5. It is a supplementary `query_range`
whose expression is a `count_over_time` metric query
([`src/datasource.ts#L238-L267`](https://github.com/grafana/grafana-loki-datasource/blob/v13.2.5/src/datasource.ts#L238-L267)):

```logql
sum by (level, detected_level) (count_over_time(<log expression> | drop __error__ [$__auto]))
```

Details that matter:

- `<log expression>` is the user's expression with comments removed.
- The plugin appends `| drop __error__`, interpolates the combined expression,
  then parses it and checks for Lezer syntax-error nodes (`isQueryWithError`).
  If the interpolated combined expression has no syntax-error node, it uses
  the appended form; if it has one, it keeps the original expression. This is
  a syntax-error check, not a check for existing `__error__` usage: a query
  that already filters `__error__` still gets the drop appended (which is
  harmless), while an unparsable expression does not
  ([`src/queryUtils.ts#L209-L216`](https://github.com/grafana/grafana-loki-datasource/blob/v13.2.5/src/queryUtils.ts#L209-L216),
  [`src/queryUtils.ts#L164-L176`](https://github.com/grafana/grafana-loki-datasource/blob/v13.2.5/src/queryUtils.ts#L164-L176)).
- `$__auto` is not a Loki variable. The plugin backend replaces it before the
  request: for a range query with the step duration (`stepText`), for an
  instant query with the range duration
  ([`pkg/loki/parse_query.go#L34-L55`](https://github.com/grafana/grafana-loki-datasource/blob/v13.2.5/pkg/loki/parse_query.go#L34-L55)).
  Because the histogram is a range query, `$__auto` equals the formatted
  `step`. The captured request used intervalMs 60000 and the plugin backend
  logged `Step: 1m0s`, so `$__auto` became `[1m]`; the corpus pins `step=1m`
  and Loki never sees the variable.
- `queryType=range` selects `query_range`; `supportingQueryType=logsVolume`
  reaches Loki only as `X-Query-Tags: Source=logvolhist` (the value maps in
  [`api.go#L336-L357`](https://github.com/grafana/grafana-loki-datasource/blob/v13.2.5/pkg/loki/api.go#L336-L357)).
  Neither changes LogQL semantics.
- The request inherits `direction` from the original target; `limit` follows
  the shared rule (sent only when the model's `maxLines` is positive). The
  corpus pins `limit=1000` as a representative Explore value, not as a claim
  that every histogram request carries it.

Exact no-parser expression, with `service_name="api"`; bounds, `step` and
`limit` in the URL below are representative:

```logql
sum by (level, detected_level) (count_over_time({service_name="api"} | drop __error__[1m]))
```

```text
GET /loki/api/v1/query_range?direction=backward&end=1793754000000000000&limit=1000&query=sum+by+%28level%2C+detected_level%29+%28count_over_time%28%7Bservice_name%3D%22api%22%7D+%7C+drop+__error__%5B1m%5D%29%29&start=1793750400000000000&step=1m
X-Query-Tags: Source=logvolhist
X-Loki-Response-Encoding-Flags: categorize-labels
```

Parser-compatible variants (drop comes after the existing pipeline):

```logql
sum by (level, detected_level) (count_over_time({service_name="corpus", format="json"} | json | drop __error__ [1m]))
sum by (level, detected_level) (count_over_time({service_name="corpus", format="logfmt"} | logfmt | drop __error__ [1m]))
```

Grouping semantics to match Loki:

- Parkana 1.3.0 derives `detected_level` at query time for these
  histograms. An explicit empty level key leaves the derived label absent.
- `drop __error__` removes the `__error__` label **and clears the pipeline's
  internal error state** (`LabelsBuilder.ResetError`), but its `Process`
  always keeps the line: `return line, true`. So the row is retained and a
  parser-failed row still counts in the histogram. Drop suppresses the error
  that would otherwise fail a metric query; it does not exclude anything
  ([Loki `drop_labels.go#L29-L58`](https://github.com/grafana/loki/blob/v3.7.9/pkg/logql/log/drop_labels.go#L29-L58),
  [`labels.go#L254-L257`](https://github.com/grafana/loki/blob/v3.7.9/pkg/logql/log/labels.go#L254-L257)).
- To exclude failed rows, the expression itself must filter, for example
  `| __error__=""`; Grafana does not add that filter when it appends the drop.
- On the no-parser form there is no error label or error state to clear, so the
  drop cannot change membership. That makes the required
  `plan.Source.Aggregate` fast path valid; the engine must still match
  evaluating the pipeline with `Select`.
- When a parser runs, parser failures set `__error__`. A metric query that
  leaves the error state set fails instead of returning a partial result;
  Grafana's appended drop avoids that failure but keeps the failed rows in the
  counts. Dropping only keeps the error text out of the grouping labels.

Corpus entries: `grafana-histogram-api`, `grafana-histogram-corpus-json`,
`grafana-histogram-corpus-logfmt`. Live Grafana rendering against Loki 3.7.9
was captured (see [Unverified and next evidence](../development/loki-comparison.md#unverified-and-next-evidence)).
In the `c41c277` run all three returned the expected Parkana `400` because
the run predates the A7 metric implementation; on `a89e876` they answered
with correct values apart from a known retry overcount, and the millisecond
rounding and step alignment divergences are fixed in A9 with a live re-run
pending.

## Logs Drilldown discovery

Parkana 1.3.0 supports [Grafana Explore and Logs Drilldown](../grafana-drilldown.md)
on existing files. It derives levels at query time and samples recent logs
for field suggestions. No data rewrite is needed.

### How Parkana detects a level

Use a pipeline filter to select errors, or group a metric by the detected
level to count entries in each category.

```logql
{service_name="payments"} | detected_level="error"
sum by (detected_level) (count_over_time({service_name="payments"}[1m]))
```

Parkana derives `detected_level` as structured metadata when field discovery,
a pipeline stage or a grouping asks for it. Read pipelines run first. LogQL
filters, parsers and formatting stages see the derived value. A selector in
braces still matches only stored stream labels. A plain log query gains no
extra key, and `sum by (level)` groups only by `level`.

Parkana uses the first applicable source in this order.

1. Keep an indexed `detected_level` unchanged. Otherwise normalize an existing
   `detected_level` in structured metadata.
2. Check stream labels, then structured metadata. In each set, try `level`,
   `LEVEL`, `Level`, `log.level`, `severity`, `SEVERITY`, `Severity`,
   `SeverityText`, `lvl`, `LVL`, `Lvl`, `severity_text`, `Severity_Text` and
   `SEVERITY_TEXT`. The first present key wins, even if empty. An empty
   value at this step leaves the derived field absent.
3. Read a nonempty OTLP `severity_number` from structured metadata. Values
   1 through 24 map in groups of four to `trace`, `debug`, `info`, `warn`,
   `error` and `fatal`. Zero and values above 24 yield `unknown`. As in
   Loki 3.7.9, a negative integer yields `trace` and a parse failure yields
   `info`.
4. Look for a recognized level in a JSON string field at the top level
   or one object deeper, or in a logfmt field. If that fails, use the first
   standalone level word in the line. For example, `debug: retry` matches
   and `misc:error` does not. The fallback is `unknown`.

Normalization ignores case. It maps `trc`, `dbg`, `inf`, `information`,
`wrn`, `warning` and `err` to the corresponding full lowercase levels.
It also recognizes `critical`. An unrecognized explicit label or metadata
value keeps its spelling.

For a histogram over stored keys, DuckDB groups the raw values and Parkana
normalizes each group. Only groups without a level key or severity need a
second scan for line inference. The sampling limits below apply to discovery,
so the histogram still counts all matches.

### Labels and fields

`detected_labels` estimates distinct values per stream label in recent
[overlapping files](#label-names-label-values-and-series). It accepts an
optional selector. Parkana skips labels whose values are all numbers or
UUIDs, except flags containing only `0` or `1` and the labels `cluster`,
`namespace`, `instance` and `pod`.

`detected_fields` and `detected_field/{name}/values` require a log query.
They sample matching entries newest first, after read pipelines and the
requested LogQL stages. Parkana collects structured metadata and parsed
fields, tries each output line as a JSON object and falls back to logfmt.
It leaves out internal parser errors. A parsed key that collides with a
stream label gains the suffix `_extracted`.

Each field reports its name, type and distinct value count in the sample.
`parsers` is `null` for metadata alone. It can list both `json` and
`logfmt` when lines use different formats. A nested JSON key such as
`user.id` becomes `user_id` with `jsonPath` equal to `["user","id"]`.
Parkana tests each observed value for integer, float, boolean, duration,
byte size and finally string, in that order. For mixed types, the last
value examined determines the reported type. Value suggestions combine
metadata and parsed values, remove duplicates and format parsed byte sizes
in compact decimal units.

### Discovery limits

| Setting | Effect |
|---|---|
| `line_limit` | Sample the latest 100 matching entries by default. The maximum is the smaller of 5,000 and `-logql.max-entries`. |
| `limit` | Return up to 1,000 fields or values by default. Set a positive smaller number to reduce the result. `field_limit` is an alias when `limit` is empty. |
| `step` | Field requests require at least 1 ms and at most 11,000 whole intervals across the range. |
| Files | Each request considers up to 128 files or 512 MiB of stored objects, newest first. A single larger first file can use up to 2 GiB. |
| Sample size | Field discovery retains up to 16 MiB of lines, labels and metadata and counts up to 100,000 distinct field and value pairs. |
| Concurrency and time | Each querier runs two discovery requests at a time. The ten-second deadline includes waiting for a slot. A shorter `-querier.timeout` takes precedence. |

`detected_labels` returns at most 1,000 names. A sample can miss a rare field
or value. Narrow the range around a matching line. If the first file or
entry cannot fit the budget, the request returns HTTP 400.

A field chart runs a separate metric query. The default
[`-logql.max-series` limit](#metric-series-limits) is 500 series per
query. A field such as `trace_id` can appear in the sample while its chart
exceeds that limit. Drilldown may hide the chart. Filter by service or
level, shorten the time range, or group by a field with fewer values.

## Label names, label values and series

In Parkana 1.3.0, all three endpoints accept GET and form POST and
return `"data":[]` when no streams match. Parkana looks up labels in Parquet
files that overlap the requested time range. It expands ranges shorter than
a minute around their midpoint and includes both endpoint milliseconds.
This lets Grafana find a stream even when a row timestamp loses microseconds
in Explore. A label can appear even if its last line falls outside the range.
Log queries, index statistics and volume still evaluate individual rows.

Plugin source:
[`src/LanguageProvider.ts#L156-L199`](https://github.com/grafana/grafana-loki-datasource/blob/v13.2.5/src/LanguageProvider.ts#L156-L199),
[`src/LanguageProvider.ts#L213-L235`](https://github.com/grafana/grafana-loki-datasource/blob/v13.2.5/src/LanguageProvider.ts#L213-L235),
[`src/LanguageProvider.ts#L245-L255`](https://github.com/grafana/grafana-loki-datasource/blob/v13.2.5/src/LanguageProvider.ts#L245-L255),
[`src/LanguageProvider.ts#L408-L431`](https://github.com/grafana/grafana-loki-datasource/blob/v13.2.5/src/LanguageProvider.ts#L408-L431).

- Label names use `GET /loki/api/v1/labels` with `start`, `end` and, when a
  stream selector exists, `query=<selector>`.
- When the `lokiLabelNamesQueryApi` feature toggle is off and a selector is
  present, the client instead calls `GET /loki/api/v1/series` with
  `match[]=<selector>`, `start` and `end`, then derives names from the returned
  label sets. Both paths must work.
- Label values use
  `GET /loki/api/v1/label/<url-escaped-name>/values` with `start`, `end` and
  optional `query=<selector>`.
- Series is the only one that uses `match[]`:
  `GET /loki/api/v1/series?match[]=<selector>&start=<ns>&end=<ns>`. The corpus
  CLI turns an entry's `query` into the first `match[]` and keeps any extra
  `match[]` values from `params`.
- `labels` and `label/<name>/values` scope with `query`, never `match[]`.
- The empty selector `{}` is deliberately omitted by the client; never send
  `query={}`. LogQL stream selectors require at least one non-empty matcher.
- Time bounds come from `getTimeRangeParams`, which multiplies Grafana
  millisecond bounds by 1,000,000
  ([`src/datasource.ts#L503-L505`](https://github.com/grafana/grafana-loki-datasource/blob/v13.2.5/src/datasource.ts#L503-L505)).
  They are therefore always microsecond-aligned, but they are transmitted as
  decimal nanoseconds.
- The client filters `__aggregated_metric__`, `__tenant_id__` and
  `__stream_shard__` from label names itself; that is client behavior, not an
  endpoint contract.

Examples:

```text
GET /loki/api/v1/labels?end=1793754000000000000&query=%7Bservice_name%3D%22corpus%22%7D&start=1793750400000000000
GET /loki/api/v1/labels?end=1793754000000000000&start=1793750400000000000
GET /loki/api/v1/label/service_name/values?end=1793754000000000000&query=%7Bjob%3D%22corpus%22%7D&start=1793750400000000000
GET /loki/api/v1/series?end=1793754000000000000&match%5B%5D=%7Bservice_name%3D%22corpus%22%7D&start=1793750400000000000
```

Corpus entries: `grafana-labels-scoped`, `grafana-labels-unscoped`,
`grafana-label-values-service-name`, `grafana-label-values-format-scoped`,
`grafana-series-corpus`, `series-job-only-legacy`,
`series-multiple-selectors`; all returned `EQUAL` in the integrated run.

## Microsecond storage and strict comparison

Parkana stores timestamps as Parquet `TIMESTAMP(MICROS, UTC)`
(`internal/schema`). Loki pushes and Grafana transmits nanoseconds; Parkana
truncates to microseconds at ingest. Real nanosecond traffic therefore loses
sub-microsecond distinctions:

- Two entries whose timestamps differ only below 1 µs get the same stored
  timestamp. If line, complete labels and metadata also match they are
  identical stored rows and the `plan.Source` invariant below collapses
  them into one; if any of them differs, both rows are returned and only
  the order between equal timestamps is unspecified. Output timestamps
  remain decimal nanoseconds, as `microseconds * 1000`.
- Source selection is `From <= ts < Through` (half-open) while LogQL request
  bounds are inclusive; the engine translates them without inventing a
  timestamp.
- Grafana's metadata bounds are millisecond-derived (`ms * 1e6`), so they are
  already microsecond-aligned.

The comparison is strict by default:

- Every `pushgen` profile, including the default profile and the corpus
  profile, truncates its start time to `time.Microsecond` and advances in
  millisecond steps, so generated timestamps are microsecond-aligned and
  strict equality is meaningful.
- `lokicompare` defaults to `-timestamp-precision=exact`. The opt-in
  `-timestamp-precision=us` floors both sides onto the stored microsecond grid
  for real-world nanosecond traffic. It never applies silently.
- The default end-to-end comparison is strict. Do not weaken it to hide a
  precision bug.

`plan.Source` treats identical stored rows as one row: the same stored
timestamp plus the complete original labels, structured metadata and line.
The identity check runs before `Select` order/limit and before `Aggregate`
grouping, holds across files and promoted-label representations, and is a
`plan.Source` invariant with no flag, deliberately stronger than Loki's
active-head dedup. Push retries that would store the
same row twice are therefore idempotent. Two otherwise-identical events at
distinct nanoseconds that truncate to the same stored microsecond cannot be
distinguished and collapse; a different line, stream labels or metadata
keeps rows distinct.

## Upload and catalog visibility

A successful push is acknowledged after WAL durability, but that does not make
the row queryable immediately:

- Sealed memtables are written to local Parquet every
  `-ingest.flush-interval` (default 5s); memtables seal at
  `-ingest.memtable-max` (default 256 MiB).
- The uploader runs on `-ingest.upload-interval` (default 10s), and uploads
  when a partition reaches `-ingest.upload-min` (default 128 MiB) or a file is
  older than `-ingest.upload-max-age` (default 600s).
- The object is uploaded first, then its rows are added atomically to the
  catalog (`Catalog.AddFiles`). Only live catalog rows are queried. An object
  without a catalog row is invisible to readers.
- Compaction swaps files atomically: `Catalog.ReplaceFiles` marks the input
  rows deleted and lists the merged output in one transaction, so new
  `ListFiles` calls no longer return the inputs immediately. The old objects
  are removed only after the configured delete delay, which protects readers
  that already opened them.

Consequences for compatibility tests: push, then let the ingester flush,
upload and catalog before comparing (`lokicompare` and the e2e script must
wait for catalog-visible data). A newly pushed row may be visible in live tail
before `query_range` can see it. Parkana roles share nothing in process; the
querier never reads the ingester's WAL or memtable directly.

## Stats and volume

For `query` and `query_range`, Parkana 1.3.0 counts lines and
logical line bytes in `data.stats.summary`. Each storage scan contributes
the deduplicated rows it delivers after pushed filters and limits. Read
pipelines and LogQL can discard or rewrite those lines. A second scan for
line inference counts its reads again. The totals exclude labels, metadata
and Parquet overhead and do not measure network or disk traffic.

Parkana uses Loki 3.7.9 response shapes for the index endpoints. Volume responses use vector or matrix results, include `data.stats`, and encode sample timestamps as numeric Unix seconds.

`/loki/api/v1/index/stats` reports:

- `streams`: distinct matched stream label sets.
- `entries`: matched log rows.
- `bytes`: the sum of `len(line)` for matched rows, measured in bytes.
- `chunks`: Parquet files touched by the request.

`/loki/api/v1/index/volume` and `/loki/api/v1/index/volume_range` sum the same line bytes for the requested grouping. Label names and values, structured metadata, compression, and Parquet overhead do not contribute to this byte count. A bare `{}` selector groups by each full stream label set.

These values differ from Loki storage estimates. Loki derives statistics and volume from chunk metadata, including KiB-sized byte estimates and overlap estimates for partial chunks. Its chunks also have a different layout from Parquet files. Parkana computes row and line-byte totals directly; its chunks field counts Parquet objects. Loki can also collapse a bare volume selector to a single empty label set on its store path, while its ingester path retains full label sets. Parkana retains full label sets consistently. Numeric stats and volume totals therefore need storage-aware validation even when both stores contain the same log entries. The comparator follows that rule for all four stats counts: `streams`, `entries`, `bytes` and `chunks` are printed as LEFT/RIGHT estimates and never fail, while the documented non-negative integer shape is still required and `expect.stats` asserts exact RIGHT values.

Parkana partitions the millisecond-rounded volume range into adjacent windows: each non-final window includes its start and excludes the next boundary, and the final window includes the requested end. This differs from Loki 3.7.9, whose frontend inserts a one-millisecond split gap and truncates child request bounds to whole seconds before estimating volume. Parkana counts every matching stored row exactly once, so range bucket bytes sum to the instant volume over the same range when the result limit does not remove series. Response shapes and sample timestamps remain Loki-compatible: non-final samples use the boundary minus one millisecond, and the final sample uses the requested end.

Loki's `volume_range` result type is not tied to the number of request buckets: its frontend starts with a vector and switches to a matrix only when at least one result series has more than one sample (`pkg/querier/queryrange/volume.go`). One bucket is therefore a one-sample vector, and even multi-bucket requests can be vectors when each series appears in only one bucket. The comparator requires both sides to have the same result type; a vector must have exactly one sample per metric key, a matrix must contain at least one multi-sample series, and the empty result is always a vector (an empty matrix is rejected).

For a point range where start equals end, Parkana returns one final bucket at that timestamp, including when Loki would return no bucket because the point is step-aligned.

For aggregateBy=series, nonempty selectors group volumes by their matcher label names unless targetLabels is supplied; explicit targetLabels require a nonempty value for each target not already named in the selector, while bare {} without targets groups by the full labelset.

The comparator's optional RIGHT `expect` assertions use the same byte
definition: `bytes` is the sum of `len(line)` for matched rows and excludes
labels, structured metadata, compression and Parquet overhead.

The comparator keeps volume-range timestamp grids exact. The default e2e
corpus excludes a step-aligned point range (`start == end`) because Loki and
Parkana return different bucket sets for that case.

### Metric series limits

Parkana applies `-logql.max-series` (Loki's `JoinSampleVector` limit) to the
final response of a metric expression. Loki's query frontend can differ because
it maps an unshardable parent aggregation's child downstream: for
`stddev by (x) (count_over_time(...))` the frontend leaves `stddev`/`stdvar`
unsharded (`shardmapper.go` avoids their cross-shard merge), evaluates the
unreduced `count_over_time` child on a querier, and that querier applies its own
500-series limit to the child's intermediate cardinality. Parkana therefore
answers some queries that Loki rejects with `maximum number of series (500)
reached for a single query`. The corpus keeps such a comparison bounded by
adding a grouped child, `sum by (format, level) (count_over_time(...))`, so
both engines aggregate the child to a handful of series before the outer
`stddev`/`stdvar`; the outer aggregation still exercises the population
variance. This is a frontend-inner versus Parkana-final limit difference, not a
reason to weaken either engine's final limit.

## Feature matrix

Statuses follow the vocabulary above. *Live-verified* claims only the paths
the `c41c277` integrated run exercised plus live tail on `a89e876`;
*engine-tested* means implemented with unit/integration coverage and not
proven equal live; *pending* rows are not implemented.
The milestone column names the plan section that lands or landed the row.

### Syntax, parsers and filters

| Feature | Status | Milestone |
|---|---|---|
| Stream selectors, all matcher operators (`=`, `!=`, `=~`, `!~`), anchoring, missing label as `""` | Engine-tested; `=` and multi-matcher selectors live-verified | A1, A4 |
| Reject selectors whose matchers all match the empty string | Engine-tested; not exercised live | A1 |
| Line filters `|=`, `!=`, `|~`, `!~`, OR alternatives | Engine-tested; `|=` and `|~` live-verified | A2, A4 |
| `json` (including named paths), `logfmt` (`--strict`, `--keep-empty`, named extraction), `regexp` (named captures), `pattern` (`<_>` and named captures) | `json` named extraction live-verified; `logfmt`, `regexp` and `pattern` engine-tested | A5 |
| Label filters: string/numeric/duration/bytes with `and`/`or`/comma | Engine-tested; the numeric form is live-verified | A5 |
| `line_format`, `label_format`, `drop`, `keep` | Engine-tested | A6 |
| Template stages with the allowlist in [Template helpers](#template-helpers) | Engine-tested | A6 |
| `unwrap` and `duration_seconds`/`bytes` conversion | Engine-tested | A8b |
| Range functions: `count_over_time`, `rate`, `bytes_over_time`, `bytes_rate` | Engine-tested | A7 |
| Range functions: `sum_over_time`, `avg_over_time`, `min_over_time`, `max_over_time`, `stddev_over_time`, `stdvar_over_time`, `first_over_time`, `last_over_time`, `quantile_over_time`, `absent_over_time` | Engine-tested | A8b |
| Vector aggregations: `sum`, `avg`, `min`, `max`, `count`, `stddev`, `stdvar`, `topk`, `bottomk`, `sort`, `sort_desc`, with `by`/`without` | Engine-tested | A8a |
| `vector(NUMBER)`: a number literal only, not arbitrary expressions (Grafana's health check sends `vector(1)`) | Engine-tested | A9 |
| `offset` | Engine-tested | A7/A8b |
| Scalar literals, arithmetic, precedence, vector-scalar comparison with `bool`, and default identical-label one-to-one vector/vector arithmetic and comparison | Engine-tested | A9 |
| Nested vector aggregation, grouping, parenthesized precedence | Engine-tested | A2, A8a |

The `json` stage's known limits are documented in the
`internal/logql/parsers.go` package doc: object recursion is capped at 1000
levels; concatenated-root resynchronisation finds the next opener (brace or
bracket) rather than tracking byte levels; a quoted bracket-looking key such
as `"["` is always a literal object key, never an array index (the pinned
`EachKey` uses a string-prefix heuristic); an extraction whose sanitized
nested name is empty is skipped; and a parsed field named `__error__` or
`__error_details__` cannot emit Loki's duplicate labels, so the pipeline's
error state wins.

### Template helpers

`line_format` and `label_format` run Go text/templates with
`missingkey=zero`. The allowlist below is unit-tested in the engine; a live
Loki/Grafana comparison of these stages is **pending**, so the matrix status
stays engine-tested rather than live-verified.

Supported helpers, matching the pinned Loki 3.7.9
[`functionMap` and reserved functions](https://github.com/grafana/loki/blob/v3.7.9/pkg/logql/log/fmt.go#L24-L133):

- Reserved functions: `__line__` is the line at this stage; `__timestamp__` is
  the entry timestamp as a `time.Time` (Loki binds `time.Unix(0, tsNanos)`).
- Legacy uppercase helpers, subject first: `ToLower`, `ToUpper`, `TrimSpace`,
  `Trim`, `TrimLeft`, `TrimRight`, `TrimPrefix`, `TrimSuffix`, `Replace`.
- Loki formatter helpers: `regexReplaceAll`, `regexReplaceAllLiteral`, `count`
  (the regular expression is the first argument), `urlencode`, `urldecode`,
  `bytes`, `duration`, `duration_seconds`.
- Sprig helpers, operand first: `lower`, `upper`, `contains`,
  `hasPrefix`, `hasSuffix`, `trim` (whitespace), `trimPrefix`, `trimSuffix`,
  `replace` (all occurrences), `default` (fallback, value).
- Go template builtins, operators, pipelines and control flow, including
  `printf`, `eq`, `if`, `range` and `define`/`template`.

Argument order differs by spelling: uppercase `TrimPrefix`/`TrimSuffix` take
the subject first, while sprig `trimPrefix`/`trimSuffix` take the prefix or
suffix first; sprig `contains`/`hasPrefix`/`hasSuffix` likewise take the
operand first. `replace` is `replace old new src` (all occurrences); uppercase
`Replace` is `strings.Replace` and needs the count argument.

A helper outside this set is rejected at compilation with `400`
`plan.ErrUnsupported`, before the query reads any files. This includes the
deferred Loki and sprig numeric and date APIs (`now`, `date`, `toDate`,
`unixEpoch`, `alignLeft`, `alignRight`, `toDateInZone`, `unixToTime`, `add`,
`div`, and the like). A template grammar error, including one that appears
after a deferred helper, is a `400` `plan.ErrBadQuery` instead.

A template execution error, such as an invalid regular expression, records
`__error__="TemplateFormatErr"` plus `__error_details__`, keeps the row, and
leaves the original line or the label destination unchanged.

A9 request normalization (implemented, source- and unit-tested; a live
re-run is pending): for metric range queries only, a positive
sub-millisecond `step` is rejected with a clear `400`, a deliberate
divergence from the Loki frontend panic; otherwise `step` is truncated to
whole milliseconds and `start` is aligned down / `end` aligned up by the
pinned metric splitter's signed-remainder formula before windows and
recursion are computed. Instant and log queries keep their bounds
unchanged, metric sample timestamps are emitted on the millisecond grid,
and `offset` retains sub-millisecond precision after normalization.
Reference: the pinned Loki 3.7.9 metric splitter
([`splitters.go#L308-L318`](https://github.com/grafana/loki/blob/v3.7.9/pkg/querier/queryrange/splitters.go#L308-L318),
[`codec.go#L629`](https://github.com/grafana/loki/blob/v3.7.9/pkg/querier/queryrange/codec.go#L629)).

### Deferred with `ErrUnsupported`

These are recognized as valid LogQL families but out of the phase-2 MVP.
Parsing must not misreport them as supported, and evaluation must return a
clear `400` (`plan.ErrUnsupported`), not a wrong result:

- Recognized pipeline stages, functions and filter forms outside the MVP,
  including `unpack`, `decolorize`, `label_replace`, `rate_counter`,
  `approx_topk`, `variants(...)`, pattern line filters (`|>`, `!>`) and
  `ip()` matchers.
- Vector/vector operations that use `on`, `ignoring`, `group_left` or
  `group_right` modifiers, and the logical set operators `and`, `or` and
  `unless`. The default identical-label one-to-one arithmetic/comparison
  case, required by Grafana's `vector(1)+vector(1)` health query, is not
  deferred: it is implemented and unit-tested under A9, and the current
  binary answers it with `200`; a live Grafana re-run is not recorded (see
  [Unverified and next evidence](../development/loki-comparison.md#unverified-and-next-evidence)).
- Arbitrary undocumented template helpers (see
  [Template helpers](#template-helpers)).

Subquery syntax (a trailing `[range:step]`) and recording-rule grammar are
invalid grammar in Parkana and return a `400` `plan.ErrBadQuery`, not
`plan.ErrUnsupported`: Loki 3.7.9 does not parse them either.

Deferred cases are also listed in
[`unsupported-probes.json`](../../cmd/lokicompare/testdata/unsupported-probes.json):
10 RIGHT-only probe entries with the schema `name`/`query`/`endpoint`/
`params`/`expectedStatus`/`bodyContains`, hitting the raw `query` and
`query_range` endpoints and asserting a `400` status whose body contains
`unsupported`. It is a probe list, not a CLI corpus, and its RIGHT-only e2e
checks are pending. The default corpus's `expect.status` checks run against
both servers, so it covers only cases that are invalid on both sides.

### Endpoints

| Endpoint | Status | Owner |
|---|---|---|
| `GET /loki/api/v1/query` (metrics only), `/query_range` (logs and metrics) | Logs live-verified; metrics engine-tested, exercised live on `a89e876` with divergences since fixed and a re-run pending | A4-A9, part B |
| GET and POST `/loki/api/v1/labels`, `/loki/api/v1/label/{name}/values` and `/loki/api/v1/series` | GET verified in Grafana. Tests cover form POST, empty arrays and point windows. | part B and 1.3.0 context changes |
| GET `/loki/api/v1/drilldown-limits` | Verified in Logs Drilldown 3.4.0 | 1.3.0 |
| GET and POST `/loki/api/v1/detected_labels`, `/loki/api/v1/detected_fields` and `/loki/api/v1/detected_field/{name}/values` | [Sampled discovery](#logs-drilldown-discovery) verified in Grafana. Tests cover both methods. | 1.3.0 |
| GET and POST `/loki/api/v1/patterns` | Disabled. The querier returns 404 and Drilldown hides the tab. | 1.3.0 |
| `GET /loki/api/v1/tail` (WebSocket) | Implemented; source/unit/real-ingester integration tested and live-verified on Grafana Live sockets; no historical backfill | A11 |
| `GET /loki/api/v1/index/stats` | Implementation- and comparator-tested, live endpoint parity pending; semantic policy in [Stats and volume](#stats-and-volume) | part B |
| `GET /loki/api/v1/index/volume` and `/loki/api/v1/index/volume_range` | Implementation- and comparator-tested, live endpoint parity pending; semantic policy in [Stats and volume](#stats-and-volume) | part B |
| `/ready`, `/loki/api/v1/status/buildinfo` | Existing foundation | done |

The `stats` and index `volume` corpus entries follow the comparison policy
in [Stats and volume](#stats-and-volume).
