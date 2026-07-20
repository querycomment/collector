# Upstream maintenance

The distribution is pinned to OpenTelemetry Collector and Collector Contrib
`v0.153.0`. The corresponding contrib release commit is
`42f949127580c0d00088b785cd0b35842dc0ddb8`.

The wrapped upstream packages are:

- `receiver/postgresqlreceiver`
- `receiver/mysqlreceiver`
- `receiver/sqlserverreceiver`

The QueryComment delta is intentionally focused:

1. Delegate ordinary instance scraping to each upstream receiver and retain its
   public configuration and validation surface, apart from documented
   downstream defaults such as the SQL Server collection interval.
2. Add the `query_metrics` section for output and candidate limits, statement
   metric selection, and bounded explain-plan collection.
3. Start a custom, bounded database pool that uses the same configured
   connection values. The upstream receiver's pool is private and is not
   reused.
4. Share one custom query-statistics runtime between metrics and logs so the
   same snapshot drives statement metrics and interval top-query plan
   selection.
5. Emit QueryComment's statement metric contract and sanitized
   `db.server.top_query` plan logs.
6. Retain the upstream `db.server.query_sample` pipeline as an explicit opt-in,
   with collector diagnostic logging wrapped to redact SQL-bearing fields.
   Always force the upstream `db.server.top_query` pipeline off; the custom
   runtime is its sole replacement.
7. Detect Azure SQL Database only to select the database-scoped custom
   statement query. The upstream instance scraper is started normally on every
   edition.

SQL obfuscation behavior is grounded in the Datadog Agent source at local commit
`a047a8cd`, specifically `pkg/obfuscate/sql.go` and
`pkg/obfuscate/obfuscate.go`. That implementation delegates
obfuscate-and-normalize mode to `DataDog/go-sqllexer`; this collector uses the
same package and SQL Server dialect directly.
The direct dependency is pinned to `go-sqllexer v0.2.2`, matching that local
Datadog Agent revision.

SQL Server statement collection is grounded in Datadog Integrations Core commit
`d0c1f61c4c35c8cddeb65f662fc75e22794d1e13`, specifically
`sqlserver/datadog_checks/sqlserver/statements.py`. The relevant behavior is a
large recent candidate set from `sys.dm_exec_query_stats`, in-process delta
ranking, plan-cache reset handling, and normalization before statement text is
exported. Query Store remains optional rather than being the default source.

The exact compatibility boundary, including ordinary metric families and raw
log formats that are intentionally not copied from Datadog, is maintained in
[`docs/datadog-parity.md`](docs/datadog-parity.md).

## Upgrade checklist

1. Read both Collector and Contrib release notes between the pinned and target
   versions.
2. Update all versions in `go.mod`, `builder-config.yaml`, `Makefile`, and
   `Dockerfile` together.
3. Compare each upstream receiver's `Config`, `createDefaultConfig`, and
   factory lifecycle with its QueryComment wrapper.
4. Review database compatibility and permission changes in all three upstream
   receiver READMEs.
5. Run `go mod tidy`, `go test ./...`, `make build`, and `make validate`.
6. Run the debug configs against PostgreSQL, MySQL, and SQL Server samples and
   confirm statement names, units, attributes, and cumulative temporality.
7. Inspect the generated `dist/components.go` to confirm no unexpected
   components entered the distribution.
