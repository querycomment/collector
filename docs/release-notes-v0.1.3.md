# QueryComment Collector v0.1.3

Release date: 2026-07-26

This release includes the productionization work from [PR #5](https://github.com/querycomment/collector/pull/5) and the SQL Server plan-cache improvements from [PR #3](https://github.com/querycomment/collector/pull/3).

## Highlights

- Added explain-plan log collection for MySQL, PostgreSQL, and SQL Server.
- Sanitized emitted plans and bounded plan collection with per-interval limits, timeouts, and success/failure caching.
- Shared the selected top-query state between metrics and explain-plan logs to avoid duplicate database polling.
- Added database resource metadata, including service identity and collector version.
- Added configurable query-metrics limits, lookback windows, explain-plan collection intervals, and candidate limits.
- Improved MySQL statement collection with version-aware query capabilities and bounded query text.
- Improved PostgreSQL statement collection across supported server versions.
- Improved SQL Server plan-cache collection by tracking statement offsets and plan handles, sharing query state, and avoiding redundant delta ranking.

## Packaging

- Added release validation for the generated collector.
- Added container and multi-architecture binary release packaging.
