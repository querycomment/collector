# Datadog parity and production boundaries

This document defines what "Datadog parity" means for QueryComment Collector.
It is a behavioral target for database statement monitoring: cumulative query
counters, interval ranking, SQL obfuscation, and bounded execution-plan
collection. It is not wire compatibility with Datadog's proprietary Database
Monitoring intake, and it is not a promise that every Datadog integration
metric or tag exists under the same name.

The distribution is based on OpenTelemetry Collector and Collector Contrib
`v0.153.0`. Each database receiver wraps its upstream receiver for ordinary
instance metrics and adds the QueryComment statement runtime described here.
The added `*.stmt.*` metric definitions and database log signals are currently
marked development stability; the wrapped receiver's aggregate metrics signal
retains its upstream beta stability declaration.

## Compatibility summary

| Area | Supported | Boundary |
| --- | --- | --- |
| Instance metrics | The upstream `v0.153.0` PostgreSQL, MySQL, or SQL Server receiver runs with its normal metrics and validation. | OpenTelemetry names, attributes, defaults, and availability apply. This is not a copy of Datadog's full integration metric inventory. |
| Statement metrics | Cumulative counters and gauges from each engine's native statement-statistics view, selected using interval work. | QueryComment emits OpenTelemetry `*.stmt.*` metrics rather than Datadog DBM payloads. |
| Top-query plans | Sanitized `db.server.top_query` log events selected from the same query-statistics snapshot as the metrics. | Plans are opt-in, sparse, cache-controlled, emitted only when a logs pipeline is attached, and size-bounded before crossing the database driver boundary. |
| Query samples | Upstream `db.server.query_sample` logs remain available as an explicit opt-in. | The upstream top-query implementation is forcibly disabled. Query samples use a separate upstream scrape and may contain sensitive query text. |
| Raw server logs | Standalone filelog configurations cover selected common text formats. | They are intentionally unredacted and do not cover every Datadog log input or database log format. |

No Datadog API key, Datadog intake protocol, Datadog service check, or Datadog
agent process is required. The output is OpenTelemetry metrics and logs.

## Statement metric coverage

The wrapper always creates the upstream metrics receiver. When
`query_metrics.enabled` is true, it composes that receiver with the custom
statement runtime. The metric list below covers only the custom addition; see
the upstream receiver documentation at the pinned `v0.153.0` tag for ordinary
instance metrics.

The custom source columns cover the core per-statement counter sets identified
in the audited Datadog checks for all three engines, with several additional
capability-gated gauges. Parity is at the source-column, reset, normalization,
and interval-ranking layer; metric names and transport payloads intentionally
differ.

All monotonic statement sums are exported with cumulative temporality and a
series start timestamp. Counter decreases, plan creation changes, extension
resets, restarts, failovers, and cache eviction are treated as new baselines
rather than negative interval work.

### MySQL

Source: `performance_schema.events_statements_summary_by_digest`.

Identity and text:

- `query_id` is MySQL's native `DIGEST`.
- `query_text` is the normalized `DIGEST_TEXT`; it is not the concrete sampled
  statement used internally for `EXPLAIN`.
- `schema_name` is part of the series identity.

Metrics:

- Counts and time: `mysql.stmt.exec_count`, `mysql.stmt.run_time`,
  `mysql.stmt.lock_time`, `mysql.stmt.errors`, and `mysql.stmt.warnings`.
- Rows: `mysql.stmt.rows_examined`, `mysql.stmt.rows_sent`, and
  `mysql.stmt.rows_affected`.
- Temporary tables, indexes, joins, and sorts:
  `mysql.stmt.tmp_disk_tables`, `mysql.stmt.tmp_tables`,
  `mysql.stmt.no_index_used`, `mysql.stmt.no_good_index_used`,
  `mysql.stmt.select_full_join`, `mysql.stmt.select_full_range_join`,
  `mysql.stmt.select_range`, `mysql.stmt.select_range_check`,
  `mysql.stmt.select_scan`, `mysql.stmt.sort_merge_passes`,
  `mysql.stmt.sort_range`, `mysql.stmt.sort_rows`,
  `mysql.stmt.sort_scan`.
- Capability-gated gauges: `mysql.stmt.p95`, `mysql.stmt.p99`, and
  `mysql.stmt.max_total_memory`. They are emitted only when all required digest
  columns are present; this is normally MySQL 8.0.31 or later.

The scraper keeps the most recently seen bounded candidate set, updates state
for every candidate, ranks by the increase in total runtime since the previous
snapshot, and then applies `query_metrics.limit`. `candidate_limit` is at least
the output limit and is capped at 10,000. A digest outside that most-recent
candidate set cannot be interval-ranked until it re-enters the set.

Requirements and limits:

- `performance_schema` and the statements digest consumer must be enabled.
- A configured database is required by the custom scraper.
- Concrete `QUERY_SAMPLE_TEXT` is available on MySQL 8.0.3 and later, but the
  server-bounded `EXPLAIN FORMAT=JSON INTO` transport requires MySQL 8.1 or
  later. Older MySQL versions and MariaDB still receive statement metrics but
  do not receive custom plan logs.
- `EXPLAIN` requires permission to resolve and plan the sampled statement's
  referenced objects, in addition to permission to read Performance Schema.
  Scope optional `SELECT`/`SHOW VIEW` grants to the monitored application
  schemas; global `SELECT` is neither required nor recommended.
- Truncated, multi-statement, administrative, or otherwise unsupported
  statement samples are not explained.

### PostgreSQL

Source: `pg_stat_statements` in exactly one configured database.

Identity and text:

- The native `(queryid, dbid, userid)` tuple is used for snapshot state and
  selected-text lookup.
- Exported `query_id` is a stable 128-bit signature of locally obfuscated and
  normalized query text. It is deliberately not PostgreSQL's native `queryid`.
- `database_name` and `role_name` are part of the metric series identity.
- Custom `db.server.top_query` logs retain the native value as
  `postgresql.queryid` for correlation.

Metrics:

- Calls and rows: `postgresql.stmt.calls` and `postgresql.stmt.rows`.
- Execution time: `postgresql.stmt.total_exec_time`,
  `postgresql.stmt.mean_exec_time`, `postgresql.stmt.min_exec_time`,
  `postgresql.stmt.max_exec_time`, and `postgresql.stmt.stddev_exec_time`.
- Planning time, when the extension exposes the columns:
  `postgresql.stmt.total_plan_time`, `postgresql.stmt.mean_plan_time`,
  `postgresql.stmt.min_plan_time`, `postgresql.stmt.max_plan_time`, and
  `postgresql.stmt.stddev_plan_time`.
- Block I/O: `postgresql.stmt.blk_read_time`,
  `postgresql.stmt.blk_write_time`,
  `postgresql.stmt.shared_blks_hit`,
  `postgresql.stmt.shared_blks_read`,
  `postgresql.stmt.shared_blks_dirtied`,
  `postgresql.stmt.shared_blks_written`,
  `postgresql.stmt.local_blks_hit`,
  `postgresql.stmt.local_blks_read`,
  `postgresql.stmt.local_blks_dirtied`,
  `postgresql.stmt.local_blks_written`,
  `postgresql.stmt.temp_blks_read`, and
  `postgresql.stmt.temp_blks_written`.
- WAL, when exposed by the installed extension:
  `postgresql.stmt.wal_records`, `postgresql.stmt.wal_fpi`, and
  `postgresql.stmt.wal_bytes`.

The scraper discovers actual `pg_stat_statements` columns rather than inferring
extension capabilities from the PostgreSQL server version. A lightweight
counter snapshot excludes query text; after interval ranking, one batched lookup
retrieves text only for selected statements that are not already cached. A text
lookup or normalization failure preserves metric coverage with an empty text
and a safe signature derived from native identity, but disables plan collection
for that row.

The counter snapshot reads every eligible `pg_stat_statements` row so it can
rank interval work correctly. `pg_stat_statements.max` bounds the server-side
population; the collector's 100,000-entry state cap is applied after rows are
read. Very high-cardinality installations should tune the extension size and
collection interval with this full lightweight scan in mind.

Requirements and limits:

- `pg_stat_statements` must be preloaded, installed, and readable in the one
  configured database.
- Planning values depend on `pg_stat_statements.track_planning`; exposed
  columns can legitimately remain zero when server-side tracking is off.
- Plan generation requires enough privileges to parse and plan the original
  statement and can fail for parameter typing, object visibility, a changed
  search path, truncated text, multi-statements, or unsupported commands.
- Bounded plan transport uses the installed, trusted `plpgsql` language.
  Standard installations grant language `USAGE` to `PUBLIC`; hardened systems
  that revoke it must either leave plans disabled or explicitly grant that
  language to the collector role after review.
- Read-query plans need `USAGE` on referenced schemas and `SELECT` on referenced
  objects. Do not grant DML privileges merely to obtain plans; statements that
  lack object privileges continue to produce metrics and safely omit a plan.

### SQL Server and Azure SQL Database

Source: `sys.dm_exec_query_stats`, with statement text resolved through
`sys.dm_exec_sql_text`. Query Store is not used.

Identity and text:

- Native query hash, native query plan hash, database identity, and the cached
  plan creation epoch identify state.
- Exported `query_id` is a stable 128-bit signature of locally obfuscated and
  normalized statement text.
- `query_hash`, `query_plan_hash`, and `database_name` remain metric
  attributes.
- If normalization fails, the collector exports empty `query_text`, derives a
  safe signature from native cache identity, and makes the row ineligible for
  plan collection. Raw SQL is never used as a fallback.

Metrics:

- Executions and elapsed time: `sqlserver.stmt.execution_count`,
  `sqlserver.stmt.total_elapsed_time_ms`, and
  `sqlserver.stmt.avg_elapsed_time_ms`.
- CPU, CLR, and I/O: `sqlserver.stmt.total_worker_time_ms`,
  `sqlserver.stmt.total_clr_time_ms`,
  `sqlserver.stmt.total_physical_reads`,
  `sqlserver.stmt.total_logical_reads`, and
  `sqlserver.stmt.total_logical_writes`.
- Rows, parallelism, memory grants, columnstore, and spills:
  `sqlserver.stmt.total_rows`, `sqlserver.stmt.total_dop`,
  `sqlserver.stmt.total_grant_kb`,
  `sqlserver.stmt.total_used_grant_kb`,
  `sqlserver.stmt.total_ideal_grant_kb`,
  `sqlserver.stmt.total_reserved_threads`,
  `sqlserver.stmt.total_used_threads`,
  `sqlserver.stmt.total_columnstore_segment_reads`,
  `sqlserver.stmt.total_columnstore_segment_skips`, and
  `sqlserver.stmt.total_spills`. Columns unavailable on the connected engine
  version are omitted.

The server query aggregates the complete DMV group before applying its recent
activity window and bounded candidate limit. The collector updates state for
every returned candidate, ranks by interval elapsed-time increase, and applies
`query_metrics.limit`. The lookback is at least twice the collection interval
and expands after delayed scrapes. A recent group beyond `candidate_limit`
cannot be interval-ranked until it enters the returned candidate set.

Azure SQL Database is detected from `SERVERPROPERTY('EngineEdition')` only to
use database-scoped identity in the custom query. This does not disable the
wrapped upstream metrics scraper. Required DMV permissions vary by edition and
version: use `VIEW SERVER PERFORMANCE STATE` on SQL Server 2022 and later,
`VIEW SERVER STATE` on older SQL Server, or the applicable database-scoped
permission on Azure SQL Database. The wrapped upstream metrics scraper can have
additional permission requirements; validate both metric paths with the actual
contained user before deployment.

## One snapshot, two signals

The custom query runtime is shared by the metrics and logs factory methods for
one receiver component ID:

```text
native statement-statistics view
              |
              v
one cumulative-counter snapshot
              |
       update bounded state
       rank interval work
              |
       +------+------+
       |             |
       v             v
cumulative metrics   selected unseen plans
       |             |
metrics pipeline     db.server.top_query logs
```

This means plan selection does not run a second full statement-statistics scan.
PostgreSQL performs one narrow batched text lookup after selection, and all
engines perform separate bounded lookups to obtain a selected plan.

The custom runtime opens its own `database/sql` pool because the wrapped
upstream receiver does not expose its private connections. It uses the same
configured credentials, endpoint, database, and TLS policy, with at most two
open and one idle connection. The metrics and logs pipelines share this custom
pool, counter state, and plan caches. The upstream instance scraper and optional
query-sample scraper retain their own lifecycle and connections.

Production bounds are enforced before plan work:

- Statement state expires after one hour and is capped at 100,000 entries.
- Output is capped by `query_metrics.limit`, which defaults to 250 and cannot
  exceed 10,000. MySQL and SQL Server also bound the candidate set.
- Successful and failed plan lookups use bounded TTL caches. Defaults are 1,000
  entries for one hour and a five-minute failure TTL.
- At most 10 new plans are attempted per interval by default, with a hard
  configuration maximum of 100.
- Each lookup defaults to a two-second timeout and all plan work in a cycle to
  a ten-second timeout. Accepted and sanitized plans default to a 1 MiB limit;
  the hard configured maximum is 16 MiB.
- Query text is limited to 4 KiB in each engine's database projection.
  Oversized values are returned only as an empty/null value plus an oversized
  flag, retain safe native-derived metric identity, and are ineligible for
  plans.
- The first observation and every reset establish a baseline. A plan event is
  not produced until positive interval work is observable.
- With no logs consumer, the shared loop skips all plan lookups.

## Plan safety model

Plan collection never uses `ANALYZE` and never intentionally executes the
monitored statement:

- MySQL 8.1+ runs `EXPLAIN FORMAT=JSON INTO` a cleared session variable on a
  pinned connection in the recorded schema, then returns it only when the
  server-side byte check succeeds.
- PostgreSQL prepares the statement in a read-only transaction, substitutes
  `NULL` for positional parameters, selects a generic plan when supported, and
  runs `EXPLAIN (FORMAT JSON) EXECUTE` without `ANALYZE` inside a fixed
  PL/pgSQL block. That block opens a refcursor over either the bounded plan or
  `NULL` plus an oversized flag. A local statement timeout and rollback bound
  cleanup.
- SQL Server does not submit statement text at all. It performs a parameterized
  lookup of `sys.dm_exec_query_plan(plan_handle)` for the already cached plan.

Only a small allowlist of explainable statement verbs is considered. Empty,
truncated, multi-statement, oversized, or unparseable inputs fail closed. Plan
errors never fall back to raw query or raw plan data.

MySQL and PostgreSQL JSON plans are sanitized with Datadog's execution-plan
obfuscator. SQL Server ShowPlan XML is parsed with bounded depth and token
counts; DTD/entity declarations, directives, and extra roots fail closed. The
ordinary XML declaration is omitted, unexpected character data is redacted,
SQL-bearing ShowPlan attributes are obfuscated, only a known
structural/numeric/identifier attribute allowlist is preserved, unknown
attributes are redacted, comments are removed, and the raw plan is discarded
if sanitization fails.

All three engines apply `max_plan_bytes` before the result crosses the database
driver boundary. MySQL checks the captured session variable with
`OCTET_LENGTH`; PostgreSQL checks the plan text inside the PL/pgSQL capture block
before opening its result cursor; SQL Server checks `DATALENGTH` in the DMV
query. Oversized plans cross the wire only as `NULL` plus an oversized flag and
are never exported or cached. The database backend still constructs its raw
plan before applying this transport bound, so database-side plan memory is not
bounded by the collector setting. Plan collection remains disabled by default
because it requires extra database privileges and exports sensitive normalized
text, identifiers, and sanitized plan structure.

A successful plan is emitted as a `db.server.top_query` log only once per cache
TTL. The event includes normalized query text, the sanitized plan, a stable plan
signature, native identity attributes, and interval counter deltas. A plan
cache eviction, database restart, identity change, or TTL expiry can make it
eligible again. MySQL and PostgreSQL do not have a native plan hash in their
counter snapshots, so a changed plan for the same statement key is revisited no
sooner than cache expiry or eviction; SQL Server's native plan hash
distinguishes it.

The ready-to-run configurations attach their bounded exporter queues to the
file-storage extension so an accepted one-per-TTL event survives a collector
restart. `QC_STORAGE_DIR` selects the per-engine directory. Treat that volume
as sensitive telemetry storage: queued batches can contain normalized query
text, identifiers, and sanitized plans. The byte-sized queue defaults to
512 MiB and uses online rebound compaction. File-format overhead can make disk
use exceed the logical queue size, so enforce a volume quota and set
`QC_QUEUE_SIZE_BYTES` for the deployment's outage budget. Persistence protects
accepted batches across collector restarts. Retryable downstream failures have
no elapsed-time cutoff, so in-flight batches remain pending and new telemetry
accumulates in the bounded queue until delivery resumes. Permanent failures are
dropped immediately, and new telemetry can be rejected when the queue is full
or its storage is unavailable.

Engine-specific top-query attributes include:

- MySQL: digest, normalized digest text, schema, sanitized JSON plan and plan
  hash, interval execution count, and interval runtime.
- PostgreSQL: native query ID, normalized query text, database and role,
  sanitized JSON plan and plan hash, interval calls, and interval execution
  time.
- SQL Server: native query and plan hashes, normalized query text, database,
  sanitized ShowPlan XML and plan signature, interval executions and elapsed
  time, plus available interval CPU, I/O, row, and memory-grant counters.

## Structured query logs

### Custom top-query plans

Enable the statement runtime and plan collection, then reference the same
receiver in both pipelines:

```yaml
receivers:
  postgresql: # mysql and sqlserver use the same query_metrics shape
    # normal connection settings
    query_metrics:
      enabled: true
      limit: 250
      explain_plans:
        enabled: true
        max_per_interval: 10
        cache_size: 1000
        cache_ttl: 1h
        failure_cache_ttl: 5m
        query_timeout: 2s
        collection_timeout: 10s
        max_plan_bytes: 1048576

service:
  pipelines:
    metrics:
      receivers: [postgresql]
      exporters: [otlp]
    logs:
      receivers: [postgresql]
      exporters: [otlp]
```

MySQL and SQL Server additionally accept `query_metrics.candidate_limit`. It
must be at least `limit` and cannot exceed 10,000.

Do not rely on `events.db.server.top_query.enabled`. The factory always forces
the upstream top-query scraper off so an independent snapshot cannot race the
custom metrics state or expose its raw diagnostic paths. The custom plan stream
is controlled only by `query_metrics.explain_plans.enabled` and the presence of
a logs pipeline.

### Upstream query samples

Live query samples are separate from interval-ranked plans. They can be enabled
with the upstream event setting while keeping the receiver in a logs pipeline:

```yaml
receivers:
  postgresql: # the same event shape is available on mysql and sqlserver
    # normal connection settings
    events:
      db.server.query_sample:
        enabled: true
    query_sample_collection:
      max_rows_per_query: 100
```

The wrapper preserves this upstream signal and applies a safe logger to the
upstream component so collector diagnostics do not interpolate SQL-bearing
fields. That wrapper does not rewrite the telemetry event itself. A query
sample's `db.query.text`, session context, or MySQL query plan can contain
literals or other sensitive data. Treat the exported stream as sensitive,
restrict it to trusted destinations, and leave it disabled unless it is needed.

Query samples come from the upstream receiver's own scrape and are not the same
snapshot used for QueryComment statement metrics. Their database requirements,
attributes, row limits, and version behavior remain those of the pinned
upstream receiver.

## Raw server file logs

Raw database files are intentionally separate from structured receiver events:

| Configuration | Included formats | Known omissions |
| --- | --- | --- |
| `config/mysql-logs.yaml` | Common current and legacy error logs, general logs, standard slow logs, and a separate short slow-log path. | JSON error/audit/plugin formats, syslog/journald inputs, and arbitrary vendor prefixes are not parsed. |
| `config/postgresql-logs.yaml` | Common timestamped text logs, a suggested-prefix shape, and the fixed RDS-style prefix represented in the parser. | Custom `log_line_prefix` values need parser changes. CSV, JSON, journald, and syslog are not supported by this file. |
| `config/sqlserver-logs.yaml` | UTF-16LE SQL Server `ERRORLOG`, including multiline messages; the default path targets SQL Server on Linux. | Windows Event Log is not collected. Override the path and timezone where necessary. Other encodings require configuration changes. |

Each standalone config uses the filelog receiver with persistent file-storage
checkpoints and a persistent exporter queue, starts at the end of existing
files, and truncates an individual record at 1 MiB. The checkpoint data includes
the tracked path, metadata, and a fingerprint made from raw bytes at the start
of each file; the exporter queue can contain complete raw log records. Treat the
storage directory as sensitive database-log storage, give it its own durable
volume and least-privilege filesystem permissions, and set retention and disk
capacity controls appropriate for the byte-sized queue (512 MiB by default,
configured through `QC_QUEUE_SIZE_BYTES`). A persistent queue survives collector
restarts. Retryable downstream failures have no elapsed-time cutoff; permanent
failures are dropped immediately, and new records can still be rejected when
the configured queue capacity is exhausted or storage is unavailable.
`include_file_path` also exports the source filesystem path. Run a
file config separately or merge
its receiver, extension, processor, and logs pipeline into the main deployment
after resolving component names, storage namespaces, and paths.

> **Security warning:** these file pipelines intentionally preserve raw log
> bodies and extracted `db.query.text`. SQL literals, credentials accidentally
> written by applications, personal data, and engine diagnostics can therefore
> leave the host. They do not pass through the statement obfuscator or the safe
> collector-diagnostic logger. Do not enable them without an approved data
> handling policy, access-controlled and encrypted persistent storage,
> encrypted transport, and any required downstream redaction.

## Deliberate omissions

The implementation does not attempt to reproduce these Datadog-specific
surfaces:

- Datadog metric names, tags, proprietary DBM payload envelopes, service
  checks, internal agent telemetry, dashboards, monitors, and cloud metadata
  enrichment. Similar information may exist in the wrapped OpenTelemetry
  receiver under different semantic conventions.
- The complete Datadog instance-metric inventory. In particular, no additional
  Datadog-only MySQL collectors for vendor/cloud, group replication, Galera,
  schema or performance-schema detail, or custom queries are added here.
- PostgreSQL's Datadog-only relation/index/lock and bloat detail, function and
  SLRU collectors, wait-event and maintenance-progress families, buffercache,
  subscription detail, settings collection, and custom queries are not added
  as parity scrapers.
- SQL Server Datadog-only stored-procedure metrics and the extended database
  backup, file/table size, availability/replication, scheduler/task, and custom
  query collectors are not added as parity scrapers.
- Datadog's independent high-frequency statement sample/activity pipelines and
  their ingestion semantics. The optional query-sample logs here are the
  upstream OpenTelemetry receiver implementation.
- Query Store plan history, plan forcing, `EXPLAIN ANALYZE`, and execution of a
  monitored statement for plan collection.
- A guaranteed plan for every selected query. Permissions, unsupported syntax,
  absent or evicted cached text/plan, encrypted SQL Server text, old MySQL or
  MariaDB versions, cache TTLs, budgets, and timeouts can all suppress plans
  without suppressing safe metrics.
- Automatic parsing of raw log formats not listed in the preceding table.

These omissions are deliberate: the collector prioritizes a bounded statement
monitoring contract and safe plan discovery while leaving broad instance
telemetry to upstream OpenTelemetry components.

## Reference provenance

- OpenTelemetry Collector and Collector Contrib are pinned to `v0.153.0`; the
  corresponding Contrib release commit is
  `42f949127580c0d00088b785cd0b35842dc0ddb8`.
- SQL obfuscation and JSON execution-plan field handling are based on Datadog
  Agent commit `a047a8cd`, particularly `pkg/obfuscate/sql.go` and
  `pkg/obfuscate/obfuscate.go`. The downstream SQL Server XML layer uses that
  obfuscator for sensitive attributes. `DataDog/go-sqllexer v0.2.2` matches
  the reference revision.
- SQL Server statement collection is grounded in Datadog Integrations Core
  commit `d0c1f61c4c35c8cddeb65f662fc75e22794d1e13`, particularly
  `sqlserver/datadog_checks/sqlserver/statements.py`.

See [`UPSTREAM.md`](../UPSTREAM.md) for the dependency upgrade checklist and
[`sharing-metrics-and-logs.md`](sharing-metrics-and-logs.md) for the shared
receiver lifecycle design.
