# Sharing statement metrics and query-plan logs

This note describes the architecture implemented by the QueryComment MySQL,
PostgreSQL, and SQL Server receivers. Each receiver keeps its upstream
OpenTelemetry instance-metrics and optional query-sample components, while one
custom polling runtime turns a statement-statistics snapshot into cumulative
metrics and selected `db.server.top_query` plan logs.

The dependency details in this document match the repository's current pins:

- OpenTelemetry Collector components: `v1.59.0`
- OpenTelemetry Collector scraper and component-status modules: `v0.153.0`
- OpenTelemetry Collector Contrib database receivers: `v0.153.0`

For telemetry coverage and security boundaries rather than lifecycle design,
see [Datadog parity and production boundaries](datadog-parity.md).

## Collector fundamentals

The Collector moves telemetry through signal-specific pipelines:

```text
receiver -> processors -> exporter
```

Metrics are numeric measurements over time. Logs are individual events or
structured documents. A statement execution count is naturally a metric; a
sparse, potentially large execution plan is naturally a log record. A log
record does not need to originate in a text file.

The same configured receiver can appear in both pipelines:

```yaml
receivers:
  postgresql:
    # Connection and collection configuration.

service:
  pipelines:
    metrics:
      receivers: [postgresql]
      exporters: [otlp]
    logs:
      receivers: [postgresql]
      exporters: [otlp]
```

This does not automatically create one Go object. The service graph asks the
factory for each signal separately:

```text
metrics pipeline -> Factory.CreateMetrics(..., consumer.Metrics)
logs pipeline    -> Factory.CreateLogs(..., consumer.Logs)
```

The supplied consumer is the next component in that signal's pipeline. A
receiver calls `ConsumeMetrics` or `ConsumeLogs` synchronously to send data
downstream.

### Receivers and scrapers

A receiver is a running Collector component. A scraper is a convenience API for
periodically polling an external system. Scraper callbacks are signal-specific;
their effective signatures are:

```go
func(context.Context) (pmetric.Metrics, error)
func(context.Context) (plog.Logs, error)
```

One scraper callback therefore cannot return both signals. That API boundary
does not require two database queries: a normal component can own a collection
loop, build both pdata values from one internal result, and send each to an
explicitly registered consumer. `internal/querymetrics.PollingReceiver` is that
component in this repository.

## Upstream receiver behavior

The pinned upstream MySQL, PostgreSQL, and SQL Server receivers expose metrics
and logs factories. Their ordinary metrics, top-query logs, and query-sample
logs are implemented with signal-specific scraper instances and database
connections. This is reasonable upstream because the metric and log queries are
independent.

It is a poor fit for QueryComment's custom statement metrics. The statement
snapshot already contains the cumulative counters and identity needed to rank
top queries. Running a second top-query scan would duplicate database work,
counter state, and interval ranking, and could select a different set of rows.

Relevant pinned upstream sources:

- [MySQL receiver factory](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/v0.153.0/receiver/mysqlreceiver/factory.go)
- [MySQL receiver metadata](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/v0.153.0/receiver/mysqlreceiver/metadata.yaml)
- [PostgreSQL receiver factory](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/v0.153.0/receiver/postgresqlreceiver/factory.go)
- [SQL Server receiver factory](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/v0.153.0/receiver/sqlserverreceiver/factory.go)

Other upstream receivers establish the broader shared-component pattern:

- [Kubernetes cluster receiver](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/receiver/k8sclusterreceiver/factory.go)
- [OTLP receiver](https://github.com/open-telemetry/opentelemetry-collector/blob/main/receiver/otlpreceiver/factory.go)
- [Datadog receiver](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/receiver/datadogreceiver/factory.go)

Those components share watchers or servers across signal factories. The custom
database runtime applies the same architectural idea to a polling SQL snapshot.

## Implemented factory topology

All three QueryComment factories use the same topology.

```text
metrics pipeline
  -> CompositeMetrics
       1. pinned upstream metrics receiver
       2. metrics lease on custom PollingReceiver

logs pipeline
  -> CompositeLogs, when custom plans are enabled
       1. pinned upstream logs receiver
       2. logs lease on the same custom PollingReceiver

  -> pinned upstream logs receiver only, when custom plans are disabled
```

Whenever a metrics pipeline references the receiver, its metrics factory first
creates the upstream metrics receiver. The custom metrics lease is added only
when `query_metrics.enabled` is true.

The upstream logs receiver is also retained. Its
`events.db.server.top_query.enabled` value is forcibly set to false in a cloned
upstream config, making the custom runtime the only top-query producer. The
upstream `db.server.query_sample` event remains an explicit opt-in, and the
upstream logs component receives a logger wrapper that redacts SQL-bearing
diagnostic fields. The telemetry event itself is not rewritten by that logger.

When `query_metrics.explain_plans.enabled` is true, the logs factory adds a
lease on the custom runtime and registers its logs consumer. When it is false,
the logs path contains only the upstream logs component. Configuration
validation prevents explain plans from being enabled while query metrics are
disabled.

Consequences of this wiring include:

- Metrics-only deployments run the custom statement snapshot but perform no
  plan lookup, even if the explain-plan setting is true.
- Logs-only deployments can collect custom plans when query metrics and explain
  plans are enabled. The runtime still computes the metric pdata needed by its
  shared collection result, but discards it because no metrics consumer exists.
- Enabling upstream query samples does not create a second custom top-query
  producer. Query samples retain their upstream query and schedule.
- The same downstream consumer is passed independently to the upstream and
  custom components; the composite only coordinates lifecycle.

### Composite lifecycle

`CompositeMetrics` and `CompositeLogs` start children in declaration order, so
the upstream component starts before the custom lease. They stop children in
reverse order. If a child fails to start, the composite shuts down that failing
child and every previously started child in reverse order, joining cleanup
errors with the start error.

This rollback matters because a shared lease owns a consumer registration even
before it starts. Calling its shutdown path runs the registration's release
hook and prevents a failed service-graph build from leaking that consumer.

## One custom runtime per configuration generation

Each engine owns a process-wide shared map. Its key is a pair:

```text
receiver.Settings.ID + decoded *Config pointer
```

The component ID separates named receiver instances. The config pointer makes
the key specific to one decoded configuration generation: the metrics and logs
factory calls for that generation receive the same config object, while a
reload with the same component ID but a new config object cannot attach to an
older runtime that is still shutting down.

`LoadOrStore` creates the underlying `PollingReceiver` once for that key but
returns a distinct lifecycle lease to every factory call. Thus these are
different wrapper objects:

```text
metrics lease ----+
                  +---- one PollingReceiver
logs lease -------+
```

The underlying runtime opens its own bounded `database/sql` pool using the same
configured endpoint, database, credentials, and transport policy as the custom
receiver config. It cannot reuse the upstream receiver's private connection.
Each custom pool permits at most two open and one idle connection; MySQL and SQL
Server also apply a five-minute connection lifetime.

Metrics and logs share this custom pool, capability discovery, interval state,
query-text cache where applicable, successful-plan cache, failed-plan cache,
and polling loop. Upstream metrics and optional upstream query samples keep
their own runtimes and connections.

## Shared lifecycle leases

The design was inspired by the Apache-2.0 Collector helper at
`go.opentelemetry.io/collector/internal/sharedcomponent`, which cannot be
imported because of Go's `internal` package rule. The local
`internal/sharedcomponent` implementation retains the upstream copyright and
SPDX header but materially extends the lifecycle semantics.

It is not the old `sync.Once` shutdown model, and a shutdown from one signal
does not unconditionally stop the other signal. The implemented rules are:

- Every `LoadOrStore` call returns a new lease around one shared runtime.
- The first successfully started lease starts the underlying component. Later
  leases acquire it without calling its `Start` again.
- Every successfully started lease contributes one active reference. The
  underlying component stops only when the final active lease shuts down.
- An unstarted lease cannot decrement another lease's active reference or stop
  the runtime. It also does not keep the runtime alive after the last started
  lease is released.
- Repeated `Start` or `Shutdown` calls on one lease cannot acquire or release a
  second reference.
- A failed underlying `Start` is retained for leases that already reference
  that runtime. The failed runtime stops accepting new leases and is removed
  from the map so a later configuration build can create a replacement.
- The final shutdown error is retained for repeated calls, and the terminal
  runtime is removed from the map without allowing an old generation to remove
  a newer replacement.
- Component-status events are forwarded to the reporter associated with each
  active signal host. A small bounded history is replayed when another lease
  joins an already-started runtime.

### Lease-owned consumers

`PollingReceiver.AcquireMetricsConsumer` and `AcquireLogsConsumer` each allow
one consumer of that signal and return an idempotent unregister function. The
factory binds that function to its lease with `AddReleaseHook`.

Release hooks run once, in reverse registration order, before the lease drops
its active runtime reference. Releasing the logs lease therefore detaches the
logs consumer and causes future collection cycles to skip plan work while a
metrics lease can keep the runtime alive. A replacement logs lease may register
a new logs consumer on that still-running runtime.

Consumer registration closes fail-closed: after unregister returns, no future
delivery can call the old consumer. In-flight delivery receives a canceled
context and unregister waits for it to return before completing.

## Collection loop and signal delivery

`PollingReceiver` owns one goroutine. After the configured initial delay it
collects immediately, then polls at the receiver's collection interval. It
passes a boolean to the engine scraper indicating whether a logs consumer is
currently registered. That boolean is the authoritative switch for doing plan
work during the cycle.

A successful engine collection returns both pdata values together:

```go
type Signals struct {
    Metrics pmetric.Metrics
    Logs    plog.Logs
}
```

The engine-specific collection sequence is:

1. Read cumulative statement statistics once.
2. Update bounded state for every returned candidate.
3. Compute reset-safe interval deltas and select the configured top rows.
4. Normalize or obfuscate selected query text and build cumulative metrics.
5. If a logs consumer exists, identify selected unseen plans within the plan
   budget, retrieve and sanitize them, and build top-query logs.
6. Return both pdata values before either consumer is called.

PostgreSQL performs one narrow batched query-text lookup after ranking because
its lightweight counter snapshot omits text. Each engine performs additional
bounded plan work only for selected rows. This preserves one full
statement-statistics snapshot rather than claiming that the entire cycle is a
single SQL statement.

The polling receiver delivers metrics first and logs second. A consumer error
is logged and does not prevent delivery to the other signal after the failing
consumer returns. A database snapshot error produces neither output for that
cycle. Individual plan lookup, timeout, cache, or sanitization failures are
handled inside the scraper and do not fail successfully built metrics.

### Timeouts and shutdown

The outer custom snapshot honors the receiver's controller timeout when one is
configured. SQL Server uses one collection interval as the custom timeout when
the upstream controller timeout is unset. Explain-plan work also has its own
per-query and total-cycle timeouts.

Shutdown cancels the polling context and normally waits for the loop before
closing consumers and the database. If the caller's shutdown context expires,
the receiver records that wait error and proceeds with cleanup. Consumer
release cancels a separate delivery-lifetime context so a well-behaved
downstream consumer can stop promptly.

There is an important synchronous-delivery caveat: consumer calls run inline on
the polling goroutine, and unregister waits for any in-flight call. If a
downstream consumer ignores context cancellation and never returns, it can
delay subsequent scrapes, prevent the second signal from being delivered, and
hold lease or receiver shutdown beyond the requested shutdown deadline. The
database collection timeout does not bound downstream `Consume*` calls. There
is intentionally no internal unbounded queue or detached delivery goroutine;
the Collector pipeline is expected to honor cancellation and provide its own
bounded queueing where configured.

## Query-plan configuration and bounds

Custom plans use `query_metrics.explain_plans`, not the upstream
`events.db.server.top_query` or `top_query_collection` settings:

```yaml
receivers:
  mysql: # postgresql and sqlserver use the same explain_plans shape
    # Connection settings.
    query_metrics:
      enabled: true
      limit: 250
      candidate_limit: 10000 # MySQL and SQL Server only.
      explain_plans:
        enabled: true
        max_per_interval: 10
        cache_size: 1000
        cache_ttl: 1h
        failure_cache_ttl: 5m
        query_timeout: 2s
        collection_timeout: 10s
        max_plan_bytes: 1048576
```

The receiver factory default leaves `explain_plans.enabled` false. The shipped
`config/mysql.yaml`, `config/postgresql.yaml`, and `config/sqlserver.yaml`
explicitly set it from `QC_EXPLAIN_PLANS_ENABLED` with a deployment default of
false. A logs pipeline referencing the same receiver is still required before
plan work occurs.

The common production bounds are:

- `query_metrics.limit` defaults to 250 and has a hard maximum of 10,000.
- MySQL and SQL Server apply a bounded candidate limit before in-process
  interval selection. PostgreSQL reads the eligible lightweight counter rows
  and bounds retained state after the read.
- Statement state expires after one hour and is capped at 100,000 entries.
- Success and failure plan caches are separate, bounded, goroutine-free LRU/TTL
  caches. Expired entries are removed on access.
- Plan attempts default to 10 per interval and cannot exceed 100.
- The per-plan timeout defaults to two seconds; total plan work defaults to ten
  seconds.
- Accepted and sanitized plans default to a 1 MiB byte limit and cannot be
  configured above 16 MiB. All three engines enforce the raw-plan transport
  limit before returning the result to the driver; oversized plans cross as
  `NULL` plus an oversized flag. Database backends still construct their raw
  plans before applying that limit.
- Query text is capped at 4 KiB in each engine's SQL projection. Oversized text
  crosses the driver boundary only as an empty/null value plus an oversized
  flag, retains a safe native-derived metric identity, and is ineligible for
  plans.
- First observations and reset observations establish an interval baseline and
  do not produce plan events.

## Plan retrieval and sanitization

Plan logs use event name `db.server.top_query`. The sanitized plan is stored in
an engine-specific attribute such as `mysql.query_plan`,
`postgresql.query_plan`, or `sqlserver.query_plan`; the custom builder does not
put the plan in the log body.

The implementation does not currently declare this custom event through a
generated metadata `LogsBuilder`. `internal/querymetrics.BuildTopQueryLogs`
builds the common resource, scope, event name, timestamps, and typed attributes
directly because the three engines have different plan fields. Generated
metadata builders remain in use inside the pinned upstream log receivers.

Plans are sparse discovery events. A scraper attempts a plan only for a selected
row with positive interval work, after the first baseline, when no success or
failure cache entry suppresses it and the time/attempt budgets permit it.
Successful caches store only a plan signature, not the plan payload. Missing or
evicted plans and sanitizer failures do not fail metric collection.

Engine methods differ:

- MySQL 8.1+ uses a concrete bounded `QUERY_SAMPLE_TEXT`, runs
  `EXPLAIN FORMAT=JSON INTO` a cleared session variable on a pinned connection
  in the recorded schema, and selects it only after a server-side byte check.
  Digest and sample verbs must agree. Older MySQL and MariaDB safely omit plans.
- PostgreSQL uses a read-only transaction, prepares bounded raw text,
  substitutes `NULL` positional parameters, selects a generic plan where
  supported, and runs `EXPLAIN (FORMAT JSON) EXECUTE` without `ANALYZE` in a
  fixed PL/pgSQL block. The block applies the byte check before exposing a
  bounded refcursor result and requires `USAGE` on the trusted `plpgsql`
  language (granted to `PUBLIC` by default on standard installations).
- SQL Server never submits the monitored text. It performs a parameterized,
  server-size-bounded `sys.dm_exec_query_plan(plan_handle)` lookup.

MySQL and PostgreSQL JSON plans use Datadog's execution-plan obfuscator and fail
closed on empty, invalid, or oversized output.

SQL Server ShowPlan XML receives additional structural treatment:

- The root must be `ShowPlanXML`; multiple roots, incomplete XML, DTD/entity
  declarations, directives, and non-XML processing instructions fail closed.
- XML depth, token count, raw bytes, sanitized bytes, and parsing context are
  bounded.
- Known SQL-bearing attributes such as `StatementText`, `ScalarString`,
  `ConstValue`, and compiled/runtime parameter values are obfuscated.
- Only a structural/numeric/identifier attribute allowlist is preserved.
  Unknown attributes and unexpected character data are replaced with `?`.
- Comments are removed and the ordinary XML declaration is omitted.

No sanitizer failure falls back to raw SQL or a raw plan.

## Observability currently provided

The custom component forwards Collector component-status lifecycle events to
the hosts associated with its active leases. Collection and downstream consumer
errors are written to the receiver logger; plan failures use non-SQL identifiers
or static messages so diagnostic logs do not expose statement text.

The earlier proposal called for dedicated counters for collection operations,
cache hits, plan attempts, sanitizer failures, deadline exhaustion, and output
counts. Those self-telemetry metrics are not implemented. The emitted database
metrics/logs and normal Collector pipeline telemetry should not be confused with
receiver-internal instrumentation.

## Alternatives not used

### Independent custom metrics and logs scrapers

This is simple factory wiring but duplicates custom pools, statement scans,
counter state, and ranking. It also allows metrics and plans to describe
different snapshots.

### A logs scraper reading a metrics cache

This still requires cross-signal lifecycle state and introduces ordering
problems because two controllers have independent schedules. The shared polling
component makes ownership and scheduling explicit.

### Calling a logs consumer from a scraper callback

Injecting a logs consumer into a metrics scraper can work mechanically, but it
hides a second signal in a metrics-only callback contract and makes logs-only
operation, failure handling, and lifecycle cleanup obscure.

### Putting plans on metrics or using a metrics-to-logs connector

Plans are large non-numeric documents. Repeating them on every datapoint is
expensive, and a connector cannot retrieve a missing database plan without its
own database access. Sparse structured logs match the data better.

## Test coverage for the shared design

The repository has unit and race-oriented coverage for:

- concurrent `LoadOrStore`, one underlying runtime, and distinct leases;
- per-lease start/shutdown idempotence, start failures, replacement generations,
  reference-counted shutdown, and release hooks;
- independent metrics/logs consumer registration and replacement;
- cancellation and waiting for in-flight delivery;
- one collection result feeding both consumers and plan work being skipped
  without a logs consumer;
- initial delay, collection timeout, composite rollback, and reverse shutdown;
- candidate-state updates before output limiting, interval ranking, resets, and
  bounded state for all three database engines;
- plan budgets, caches, lookup failure isolation, and fail-closed sanitization.

Database SQL behavior is additionally covered with templates and mocked drivers.
Live integration tests remain necessary when changing permissions, database
versions, query planner behavior, or upstream receiver lifecycle assumptions.
