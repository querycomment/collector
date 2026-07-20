# QueryComment Collector

`querycommentcol` is a small OpenTelemetry Collector distribution for database
monitoring. It keeps the standard PostgreSQL, MySQL, and SQL Server receivers,
adds QueryComment statement metrics, and configures optional bounded query-plan
collection in the same section:

```yaml
query_metrics:
  enabled: true
```

The custom query scraper opens its own small, bounded database pool with the
same configured endpoint, credentials, and TLS settings. It shares that runtime
between the metrics and logs pipelines, but it cannot reuse the upstream
receiver's private connection. There is no second `sqlquery` receiver,
duplicated password in configuration, version-specific SQL block, or
customer-maintained metric mapping.

See [Datadog parity and production boundaries](docs/datadog-parity.md) for the
exact statement metrics, log streams, plan safety model, and deliberate
omissions.

## Why this repository exists

The official
[`opentelemetry-collector-contrib`](https://github.com/open-telemetry/opentelemetry-collector-contrib)
repository is the correct upstream. Its database receivers provide instance
metrics and now expose experimental top-query log events, but QueryComment's
query views consume cumulative statement metrics. The generic `sqlquery`
receiver can emit those metrics, but requires customers to own several hundred
lines of engine-specific SQL and mapping configuration.

This repository is a downstream OpenTelemetry distribution rather than a copy
of the entire contrib monorepo. The custom receiver factories wrap the upstream
receivers under their existing component names and add only the QueryComment
statement scraper. OCB then builds a binary containing those three receivers,
host metrics, the required processors, OTLP gRPC, debug output, and health
checks.

## Query sources

| Engine | Source | Query identity | Text handling |
| --- | --- | --- | --- |
| PostgreSQL | `pg_stat_statements` | Signature of normalized text | Obfuscated and normalized locally; native `queryid` is retained on top-query logs |
| MySQL | `performance_schema.events_statements_summary_by_digest` | `DIGEST` | MySQL `DIGEST_TEXT` |
| SQL Server / Azure SQL | `sys.dm_exec_query_stats` + `sys.dm_exec_sql_text` | Signature of normalized text | Obfuscated and normalized locally; native query and plan hashes remain attributes |

SQL Server follows the Datadog Agent's SQL safety boundary: raw cached-plan
text is passed through `go-sqllexer.ObfuscateAndNormalize` with the SQL Server
dialect before export. Literals, booleans, nulls, and positional parameters are
replaced, and aliases are retained to match Datadog's SQL Server defaults. If
normalization fails, the metric keeps a stable signature derived from native
cache identity, exports an empty query text, and is ineligible for plan
collection. Query Store is not required.

Azure SQL Database is detected from `SERVERPROPERTY('EngineEdition')` so the
custom statement scraper can use database-scoped identity. The wrapped upstream
instance-metrics receiver still starts normally on every edition; there is no
special Azure omission in the factory.

## Build

The project pins OpenTelemetry Collector `v0.153.0` and requires Go 1.25.

```bash
make test
make build
make validate
```

The binary is written to `dist/querycommentcol`. To build the container:

```bash
docker build -t querycomment/collector:dev .
```

Tagged releases publish `linux/amd64` and `linux/arm64` images to
`ghcr.io/querycomment/collector`. For example, run the SQL Server configuration
with:

```bash
docker run -d --restart unless-stopped --name querycomment-collector \
  -e SQLSERVER_DATASOURCE \
  -e QC_DATABASE_NAME \
  -e QC_INGEST_TOKEN \
  -e QC_QUERY_METRICS_ENABLED=true \
  -e QC_DB_SYSTEM=azuresql \
  ghcr.io/querycomment/collector:latest \
  --config /etc/querycommentcol/sqlserver.yaml
```

Omit `QC_DB_SYSTEM=azuresql` for full SQL Server. PostgreSQL uses `PG_HOST`,
`PG_PORT`, `PG_USER`, `PG_PASSWORD`, and `PG_DATABASE`; MySQL uses the matching
`MYSQL_*` variables. Their image commands select `postgresql.yaml` and
`mysql.yaml`, respectively.

## Configure

Ready-to-run configurations live in `config/`:

- `config/postgresql.yaml`
- `config/mysql.yaml`
- `config/sqlserver.yaml`

The separate `config/postgresql-logs.yaml`, `config/mysql-logs.yaml`, and
`config/sqlserver-logs.yaml` files collect raw server files. Those streams are
opt-in and intentionally unredacted; review the security warning in the
[parity guide](docs/datadog-parity.md#raw-server-file-logs) before enabling
them.

PostgreSQL uses its standard receiver connection fields:

```yaml
receivers:
  postgresql:
    endpoint: db.example.com:5432
    username: querycomment
    password: ${env:PG_PASSWORD}
    databases: [app]
    tls:
      insecure: false
      insecure_skip_verify: false
    query_metrics:
      enabled: true
```

MySQL uses its standard receiver connection fields:

```yaml
receivers:
  mysql:
    endpoint: db.example.com:3306
    username: querycomment
    password: ${env:MYSQL_PASSWORD}
    database: app
    tls:
      insecure: false
      insecure_skip_verify: false
    query_metrics:
      enabled: true
```

SQL Server uses the standard receiver datasource:

```yaml
receivers:
  sqlserver:
    datasource: ${env:SQLSERVER_DATASOURCE}
    query_metrics:
      enabled: true
```

For Azure SQL, a typical datasource is:

```text
sqlserver://querycomment:PASSWORD@server.database.windows.net:1433?database=app&encrypt=true&TrustServerCertificate=false
```

URL-encode special characters in URL-style datasource passwords.

The optional `query_metrics.limit` setting defaults to `250` and is capped at
`10000`. Statement metrics use the receiver's normal `collection_interval`.
Query-plan logs additionally require `query_metrics.explain_plans.enabled` and
a logs pipeline referencing the same receiver. The shipped configurations leave
plans disabled by default; set `QC_EXPLAIN_PLANS_ENABLED=true` after reviewing
the plan safety and transport bounds in the parity guide. Upstream query-sample
logs can also be enabled explicitly; upstream top-query collection is always
disabled in favor of the custom, interval-ranked implementation.

The shipped exporter queue is persisted under
`/var/lib/querycommentcol/storage/<engine>` in the container. Mount that path on
a durable, access-controlled volume, or override it with `QC_STORAGE_DIR`.
Queued telemetry can contain normalized query text and sanitized plans. The
byte-sized queue defaults to 512 MiB; set `QC_QUEUE_SIZE_BYTES` alongside an
enforced volume quota for the deployment's outage budget. Persistence protects
accepted batches across collector restarts. Retryable downstream failures have
no elapsed-time cutoff, so queued batches remain pending until delivery and an
orderly shutdown preserves in-flight retryable batches for restart. Permanent
failures are dropped immediately. This is not an unlimited delivery guarantee:
a full queue or unavailable storage can reject new telemetry.

## Database requirements

PostgreSQL:

```sql
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
CREATE USER querycomment WITH PASSWORD 'replace-with-strong-password';
GRANT pg_monitor TO querycomment;
```

Set `shared_preload_libraries = 'pg_stat_statements'` and restart PostgreSQL
before creating the extension if it is not already loaded. The receiver selects
the PostgreSQL 11-12, 13-16, or 17+ timing columns automatically.

`pg_monitor` includes `pg_read_all_stats`; granting both is unnecessary. Plan
collection also needs the ordinary privileges PostgreSQL checks for the sampled
statement. For read-query plans, grant only the monitored schemas and tables,
for example:

```sql
GRANT USAGE ON SCHEMA app TO querycomment;
GRANT SELECT ON ALL TABLES IN SCHEMA app TO querycomment;
```

The bounded plan-capture block uses the trusted `plpgsql` language. Standard
installations grant language `USAGE` to `PUBLIC`; if a hardened deployment has
revoked it, leave plans disabled or explicitly grant only that language after
review:

```sql
GRANT USAGE ON LANGUAGE plpgsql TO querycomment;
```

No write privilege is needed for metrics or read-query plans. Statements whose
object privileges are not granted remain metric-eligible but safely omit a
plan.

MySQL:

```sql
CREATE USER 'querycomment'@'%' IDENTIFIED BY 'replace-with-strong-password';
GRANT SELECT ON performance_schema.* TO 'querycomment'@'%';
GRANT PROCESS, REPLICATION CLIENT ON *.* TO 'querycomment'@'%';
FLUSH PRIVILEGES;
```

`performance_schema` and the `statements_digest` consumer must be enabled. The
receiver detects whether percentile, maximum-memory, and query-sample-text
digest columns exist and uses each capability only when supported.

Custom MySQL plans require MySQL 8.1 or later so the receiver can capture JSON
into a session variable and apply the byte limit before returning it. Older
MySQL versions and MariaDB continue to emit statement metrics but omit custom
plans.

Do not grant global `SELECT`. If MySQL plan collection is enabled, grant
`SELECT` and `SHOW VIEW` only on each monitored application schema whose read
queries may be planned, for example:

```sql
GRANT SELECT, SHOW VIEW ON app.* TO 'querycomment'@'%';
```

Statements that require broader object privileges remain metric-eligible but
will safely omit a plan.

SQL Server 2022 and later require `VIEW SERVER PERFORMANCE STATE`; older SQL
Server versions require `VIEW SERVER STATE`. Azure SQL Database uses a contained
user in each monitored database:

```sql
CREATE USER querycomment WITH PASSWORD = 'replace-with-strong-password';
GRANT CONNECT TO querycomment;
GRANT VIEW DATABASE STATE TO querycomment;
```

Plan-cache counters can reset when a plan is evicted, the service restarts, or a
database fails over. QueryComment treats them as restartable cumulative
counters.

## Development validation

`testdata/` contains debug-exporter configs. With the platform sample databases
running:

```bash
PG_HOST=127.0.0.1 PG_PORT=25432 PG_USER=postgres \
PG_PASSWORD=postgrespass PG_DATABASE=appdb PG_TLS_INSECURE=true \
./dist/querycommentcol --config testdata/postgresql.yaml

MYSQL_HOST=127.0.0.1 MYSQL_PORT=23306 MYSQL_USER=root \
MYSQL_PASSWORD=rootpass MYSQL_DATABASE=appdb MYSQL_TLS_INSECURE=true \
./dist/querycommentcol --config testdata/mysql.yaml

SQLSERVER_DATASOURCE='sqlserver://...' \
./dist/querycommentcol --config testdata/sqlserver.yaml
```

Never commit database passwords or QueryComment ingest tokens.
