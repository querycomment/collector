// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"database/sql"
	"regexp"
	"slices"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"

	"github.com/querycomment/collector/internal/querymetrics"
)

func TestNormalize(t *testing.T) {
	scraper := newSQLServerScraper(receiver.Settings{}, &Config{})

	got, ok := scraper.normalize(
		"SELECT * FROM [users] AS u /* access_token=super-secret */ WHERE [email] = 'secret@example.com' AND [id] = 42",
	)

	require.True(t, ok)
	require.NotContains(t, got, "secret@example.com")
	require.NotContains(t, got, "super-secret")
	require.NotContains(t, got, "access_token")
	require.NotContains(t, got, "42")
	require.Contains(t, got, "users")
	require.Contains(t, got, "?")
	require.Contains(t, got, "AS u")
}

func TestStartDetectsCapabilitiesOnce(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	require.NoError(t, err)
	mock.ExpectPing()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT CAST(SERVERPROPERTY('EngineEdition') AS int)")).
		WillReturnRows(sqlmock.NewRows([]string{"engine_edition"}).AddRow(5))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT TOP 0 * FROM sys.dm_exec_query_stats")).
		WillReturnRows(sqlmock.NewRows([]string{"execution_count", "total_elapsed_time", "total_rows"}))

	cfg := createDefaultConfig().(*Config)
	cfg.DataSource = "sqlserver://example"
	scraper := newSQLServerScraper(receiver.Settings{}, cfg)
	scraper.openDB = func(driver, dsn string) (*sql.DB, error) {
		require.Equal(t, "sqlserver", driver)
		require.Equal(t, "sqlserver://example", dsn)
		return db, nil
	}
	require.NoError(t, scraper.start(context.Background(), nil))
	require.True(t, scraper.azureSQL)
	require.Equal(t, []string{"execution_count", "total_elapsed_time", "total_rows"}, scraper.statementQuery.fields)
	require.NotContains(t, scraper.statementQuery.text, "sys.dm_exec_plan_attributes")
	require.Contains(t, scraper.statementQuery.text, "COALESCE(DB_NAME(st.dbid), DB_NAME())")
	mock.ExpectClose()
	require.NoError(t, scraper.shutdown(context.Background()))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestScrapeSQLServerStatements(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	fields := []string{
		"execution_count",
		"total_worker_time",
		"total_physical_reads",
		"total_logical_writes",
		"total_logical_reads",
		"total_clr_time",
		"total_elapsed_time",
		"total_rows",
		"total_grant_kb",
	}
	rows := sqlmock.NewRows(append([]string{
		"query_hash", "query_plan_hash", "statement_text", "database_name",
	}, fields...)).AddRow(
		[]byte{0xaa, 0xbb}, []byte{0xcc, 0xdd}, "SELECT * FROM users WHERE id = 42", "app",
		int64(5), int64(40_000), int64(10), int64(4), int64(100), int64(5_000),
		int64(100_000), int64(50), int64(1_024),
	)
	mock.ExpectQuery(regexp.QuoteMeta("WITH qstats AS (")).WillReturnRows(rows)

	scraper := newSQLServerScraper(receiver.Settings{
		BuildInfo: component.BuildInfo{Version: "0.1.1"},
	}, &Config{QueryMetrics: enabledQueryMetricsConfig(250)})
	scraper.db = db
	scraper.statementQuery = statementQueryFor("WITH qstats AS (", fields)
	metrics, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())

	executions := findSQLServerMetric(t, metrics, "sqlserver.stmt.execution_count")
	require.Equal(t, pmetric.MetricTypeSum, executions.Type())
	require.Empty(t, executions.Unit())
	require.True(t, executions.Sum().IsMonotonic())
	require.Equal(t, pmetric.AggregationTemporalityCumulative, executions.Sum().AggregationTemporality())
	point := executions.Sum().DataPoints().At(0)
	require.Equal(t, pmetric.NumberDataPointValueTypeInt, point.ValueType())
	require.Equal(t, int64(5), point.IntValue())
	require.NotZero(t, point.StartTimestamp())
	require.LessOrEqual(t, point.StartTimestamp(), point.Timestamp())
	require.NotZero(t, point.Timestamp())

	queryText, ok := point.Attributes().Get("query_text")
	require.True(t, ok)
	require.Equal(t, "SELECT * FROM users WHERE id = ?", queryText.Str())
	queryID, ok := point.Attributes().Get("query_id")
	require.True(t, ok)
	require.Equal(t, querymetrics.SQLSignature(queryText.Str()), queryID.Str())
	queryHash, ok := point.Attributes().Get("query_hash")
	require.True(t, ok)
	require.Equal(t, "aabb", queryHash.Str())
	queryPlanHash, ok := point.Attributes().Get("query_plan_hash")
	require.True(t, ok)
	require.Equal(t, "ccdd", queryPlanHash.Str())

	totalTime := findSQLServerMetric(t, metrics, "sqlserver.stmt.total_elapsed_time_ms")
	require.Equal(t, "ms", totalTime.Unit())
	require.Equal(t, float64(100), totalTime.Sum().DataPoints().At(0).DoubleValue())
	averageTime := findSQLServerMetric(t, metrics, "sqlserver.stmt.avg_elapsed_time_ms")
	require.Equal(t, float64(20), averageTime.Gauge().DataPoints().At(0).DoubleValue())
	clrTime := findSQLServerMetric(t, metrics, "sqlserver.stmt.total_clr_time_ms")
	require.Equal(t, float64(5), clrTime.Sum().DataPoints().At(0).DoubleValue())
	grant := findSQLServerMetric(t, metrics, "sqlserver.stmt.total_grant_kb")
	require.Equal(t, "KiBy", grant.Unit())
	require.Equal(t, int64(1_024), grant.Sum().DataPoints().At(0).IntValue())

	resourceAttributes := metrics.ResourceMetrics().At(0).Resource().Attributes()
	require.Equal(t, "sqlserver", resourceAttributes.AsRaw()["db.system"])
	require.Equal(t, "sqlserver", resourceAttributes.AsRaw()["db.system.name"])
	require.Equal(t, scraper.agentVersion, resourceAttributes.AsRaw()["qc_agent_version"])
}

func TestRankByElapsedTimeDelta(t *testing.T) {
	fields := []string{"total_elapsed_time"}
	scraper := newSQLServerScraper(receiver.Settings{}, &Config{QueryMetrics: enabledQueryMetricsConfig(1)})
	scraper.statementQuery = statementQueryFor("", fields)
	now := time.Now()

	first := []sqlServerStatementRow{
		statementRow("hash", "old-heavy", "app", 1_000),
		statementRow("hash", "new-work", "app", 100),
	}
	scraper.rankByElapsedTimeDelta(first, now)
	require.Equal(t, "old-heavy", string(first[0].rawQueryPlanHash))

	second := []sqlServerStatementRow{
		statementRow("hash", "old-heavy", "app", 1_001),
		statementRow("hash", "new-work", "app", 150),
	}
	scraper.rankByElapsedTimeDelta(second, now.Add(time.Minute))
	require.Equal(t, "new-work", string(second[0].rawQueryPlanHash))
}

func TestRankByElapsedTimeDeltaUsesNewValueAfterReset(t *testing.T) {
	fields := []string{"total_elapsed_time"}
	scraper := newSQLServerScraper(receiver.Settings{}, &Config{QueryMetrics: enabledQueryMetricsConfig(1)})
	scraper.statementQuery = statementQueryFor("", fields)
	now := time.Now().Truncate(time.Millisecond)
	first := statementRow("hash", "plan", "app", 1_000)
	scraper.rankByElapsedTimeDelta([]sqlServerStatementRow{first}, now)

	resetTime := now.Add(time.Minute)
	reset := statementRow("hash", "plan", "app", 20)
	scraper.rankByElapsedTimeDelta([]sqlServerStatementRow{reset}, resetTime)

	require.Equal(t, int64(20), scraper.state[reset.key()].totalElapsed)
}

func TestScrapeSkipsRowsThatFailNormalization(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	fields := []string{"execution_count", "total_elapsed_time"}
	rows := sqlmock.NewRows(append([]string{
		"query_hash", "query_plan_hash", "statement_text", "database_name",
	}, fields...)).
		AddRow([]byte{0x01}, []byte{0x02}, "/* comment only */", "app", int64(1), int64(9_000)).
		AddRow([]byte{0x03}, []byte{0x04}, "SELECT 1", "app", int64(1), int64(100))
	mock.ExpectQuery(regexp.QuoteMeta("WITH qstats AS (")).WillReturnRows(rows)

	scraper := newSQLServerScraper(receiver.Settings{}, &Config{QueryMetrics: enabledQueryMetricsConfig(2)})
	scraper.db = db
	scraper.statementQuery = statementQueryFor("WITH qstats AS (", fields)
	metrics, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())

	executions := findSQLServerMetric(t, metrics, "sqlserver.stmt.execution_count")
	require.Equal(t, 1, executions.Sum().DataPoints().Len())
	queryText, ok := executions.Sum().DataPoints().At(0).Attributes().Get("query_text")
	require.True(t, ok)
	require.Equal(t, "SELECT ?", queryText.Str())
}

func TestSQLServerQueryUsesDatadogPlanAttributeLookup(t *testing.T) {
	query, err := newSQLServerStatementQuery(allSQLServerStatementColumns(), false)
	require.NoError(t, err)
	require.Contains(t, query.text, "SELECT value")
	require.Contains(t, query.text, "FROM sys.dm_exec_plan_attributes(qs.plan_handle)")
	require.NotContains(t, query.text, "OUTER APPLY")
}

func TestSQLServerQuerySelectsEveryAvailableDatadogField(t *testing.T) {
	query, err := newSQLServerStatementQuery(allSQLServerStatementColumns(), true)
	require.NoError(t, err)
	for _, field := range sqlServerStatementFields {
		require.Contains(t, query.text, "qs."+field)
		require.Contains(t, query.text, "SUM("+field+") AS "+field)
	}
	require.Contains(t, query.text, "GROUP BY query_hash, query_plan_hash, database_name")
	require.NotContains(t, query.text, "last_elapsed_time_ms")
}

func TestSQLServerQueryOmitsUnavailableFields(t *testing.T) {
	query, err := newSQLServerStatementQuery(map[string]struct{}{
		"execution_count":    {},
		"total_elapsed_time": {},
	}, true)
	require.NoError(t, err)
	require.Equal(t, []string{"execution_count", "total_elapsed_time"}, query.fields)
	require.NotContains(t, query.text, "qs.total_rows")
	require.NotContains(t, query.text, "CAST(0")
}

func TestSQLServerQueryRequiresCoreColumns(t *testing.T) {
	_, err := newSQLServerStatementQuery(map[string]struct{}{"total_rows": {}}, true)
	require.ErrorContains(t, err, "missing execution_count or total_elapsed_time")
}

func TestConfigRequiresConnectionForQueryMetrics(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics.Enabled = true
	require.ErrorContains(t, cfg.Validate(), "query_metrics requires datasource")

	cfg.DataSource = "sqlserver://querycomment:test@localhost:1433?database=app"
	require.NoError(t, cfg.Validate())
}

func enabledQueryMetricsConfig(limit int) QueryMetricsConfig {
	cfg := defaultQueryMetricsConfig()
	cfg.Enabled = true
	cfg.Limit = limit
	return cfg
}

func allSQLServerStatementColumns() map[string]struct{} {
	columns := make(map[string]struct{}, len(sqlServerStatementFields))
	for _, field := range sqlServerStatementFields {
		columns[field] = struct{}{}
	}
	return columns
}

func statementQueryFor(text string, fields []string) sqlServerStatementQuery {
	return sqlServerStatementQuery{
		text:       text,
		fields:     fields,
		executions: slices.Index(fields, "execution_count"),
		elapsed:    slices.Index(fields, "total_elapsed_time"),
	}
}

func statementRow(queryHash, queryPlanHash, databaseName string, elapsed int64) sqlServerStatementRow {
	return sqlServerStatementRow{
		rawQueryHash:     []byte(queryHash),
		rawQueryPlanHash: []byte(queryPlanHash),
		databaseName:     databaseName,
		values:           []int64{elapsed},
	}
}

func findSQLServerMetric(t *testing.T, metrics pmetric.Metrics, name string) pmetric.Metric {
	t.Helper()
	all := metrics.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics()
	for i := 0; i < all.Len(); i++ {
		if all.At(i).Name() == name {
			return all.At(i)
		}
	}
	t.Fatalf("metric %q not found", name)
	return pmetric.Metric{}
}
