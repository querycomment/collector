// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"database/sql"
	"database/sql/driver"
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
	creationTime := time.Unix(100, 0)
	rows := sqlmock.NewRows(append([]string{
		"query_hash", "query_plan_hash", "plan_handle", "database_id", "statement_text", "query_text_oversized", "database_name", "creation_time",
	}, fields...)).AddRow(
		[]byte{0xaa, 0xbb}, []byte{0xcc, 0xdd}, []byte{0xee},
		int64(7), "SELECT * FROM users WHERE id = 42", false, "app", creationTime,
		int64(5), int64(40_000), int64(10), int64(4), int64(100), int64(5_000),
		int64(100_000), int64(50), int64(1_024),
	)
	mock.ExpectQuery(regexp.QuoteMeta("/* qc-agent */\nWITH qstats_source AS (")).
		WithArgs(
			sql.Named("candidate_limit", 1_000),
			sql.Named("lookback_seconds", 60),
			sql.Named("max_query_text_bytes", querymetrics.MaxQueryTextBytes),
		).
		WillReturnRows(rows)

	cfg := &Config{QueryMetrics: enabledQueryMetricsConfig(250)}
	cfg.ControllerConfig.CollectionInterval = 30 * time.Second
	scraper := newSQLServerScraper(receiver.Settings{
		BuildInfo: component.BuildInfo{Version: "0.1.1"},
	}, cfg)
	scraper.db = db
	scraper.statementQuery = statementQueryFor("/* qc-agent */\nWITH qstats_source AS (", fields)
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
	require.True(t, creationTime.Equal(point.StartTimestamp().AsTime()))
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

func TestScrapePreservesMetricsSafelyWhenNormalizationFails(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	fields := []string{"execution_count", "total_elapsed_time"}
	creationTime := time.Unix(100, 0)
	rows := sqlmock.NewRows(append([]string{
		"query_hash", "query_plan_hash", "plan_handle", "database_id", "statement_text", "query_text_oversized", "database_name", "creation_time",
	}, fields...)).
		AddRow([]byte{0x01}, []byte{0x02}, []byte{0x11}, int64(1), "/* comment only */", false, "app", creationTime, int64(1), int64(9_000)).
		AddRow([]byte{0x03}, []byte{0x04}, []byte{0x12}, int64(1), "SELECT 1", false, "app", creationTime, int64(1), int64(100))
	mock.ExpectQuery(regexp.QuoteMeta("/* qc-agent */\nWITH qstats_source AS (")).WillReturnRows(rows)

	scraper := newSQLServerScraper(receiver.Settings{}, &Config{QueryMetrics: enabledQueryMetricsConfig(2)})
	scraper.db = db
	scraper.statementQuery = statementQueryFor("/* qc-agent */\nWITH qstats_source AS (", fields)
	metrics, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())

	executions := findSQLServerMetric(t, metrics, "sqlserver.stmt.execution_count")
	require.Equal(t, 2, executions.Sum().DataPoints().Len())
	failedPoint := executions.Sum().DataPoints().At(0)
	queryText, ok := failedPoint.Attributes().Get("query_text")
	require.True(t, ok)
	require.Empty(t, queryText.Str())
	queryID, ok := failedPoint.Attributes().Get("query_id")
	require.True(t, ok)
	require.Equal(t,
		querymetrics.SQLSignature("sqlserver-native\x001\x00\x01\x00\x02"),
		queryID.Str(),
	)
	queryText, ok = executions.Sum().DataPoints().At(1).Attributes().Get("query_text")
	require.True(t, ok)
	require.Equal(t, "SELECT ?", queryText.Str())
}

func TestScrapeSQLServerOversizedTextPreservesNativeIdentityAndCachesFailure(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	fields := []string{"execution_count", "total_elapsed_time"}
	values := sqlServerRowValues(
		[]byte("q"), []byte("p"), []byte("handle"), "", "app", time.Unix(100, 0), 1, 1_000,
	)
	values[5] = true

	cfg := &Config{QueryMetrics: enabledQueryMetricsConfig(1)}
	cfg.ControllerConfig.CollectionInterval = time.Minute
	cfg.QueryMetrics.CandidateLimit = 1
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	scraper := newSQLServerScraper(receiver.Settings{}, cfg)
	scraper.db = db
	scraper.statementQuery = statementQueryFor("stats query", fields)
	expectSQLServerSnapshot(mock, fields, 1, values)

	signals, err := scraper.collect(context.Background(), true)
	require.NoError(t, err)
	point := findSQLServerMetric(t, signals.Metrics, "sqlserver.stmt.execution_count").Sum().DataPoints().At(0)
	require.Empty(t, point.Attributes().AsRaw()["query_text"])
	require.Equal(t,
		querymetrics.SQLSignature("sqlserver-native\x001\x00q\x00p"),
		point.Attributes().AsRaw()["query_id"],
	)
	cacheRow := sqlServerStatementRow{
		databaseID: 1, rawQueryHash: []byte("q"), rawQueryPlanHash: []byte("p"), planHandle: []byte("handle"),
	}
	_, cached := scraper.planFailureCache.Get(cacheRow.failurePlanCacheKey())
	require.True(t, cached)
	require.Zero(t, signals.Logs.LogRecordCount())

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCollectExpandsLookbackAfterDelayedScrape(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	fields := []string{"execution_count", "total_elapsed_time"}
	collectionTime := time.Unix(1_000, 0)
	mock.ExpectQuery(regexp.QuoteMeta("stats query")).
		WithArgs(
			sql.Named("candidate_limit", 1),
			sql.Named("lookback_seconds", 122),
			sql.Named("max_query_text_bytes", querymetrics.MaxQueryTextBytes),
		).
		WillReturnRows(sqlServerRows(fields))

	cfg := &Config{QueryMetrics: enabledQueryMetricsConfig(1)}
	cfg.QueryMetrics.CandidateLimit = 1
	cfg.ControllerConfig.CollectionInterval = 30 * time.Second
	scraper := newSQLServerScraper(receiver.Settings{}, cfg)
	scraper.db = db
	scraper.statementQuery = statementQueryFor("stats query", fields)
	scraper.lastCollection = collectionTime.Add(-121*time.Second - 100*time.Millisecond)
	scraper.now = func() time.Time { return collectionTime }

	_, err = scraper.collect(context.Background(), false)
	require.NoError(t, err)
	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCollectResetsCumulativeStartTimestampWhenCountersDecrease(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	fields := []string{"execution_count", "total_elapsed_time"}
	createdAt := time.Unix(100, 0)
	firstCollection := time.Unix(1_000, 0)
	secondCollection := firstCollection.Add(time.Minute)

	cfg := &Config{QueryMetrics: enabledQueryMetricsConfig(1)}
	cfg.QueryMetrics.CandidateLimit = 1
	cfg.ControllerConfig.CollectionInterval = time.Minute
	scraper := newSQLServerScraper(receiver.Settings{}, cfg)
	scraper.db = db
	scraper.statementQuery = statementQueryFor("stats query", fields)
	currentTime := firstCollection
	scraper.now = func() time.Time { return currentTime }

	expectSQLServerSnapshot(mock, fields, 1,
		sqlServerRowValues([]byte("q"), []byte("p"), []byte("handle"), "SELECT 1", "app", createdAt, 5, 100_000),
	)
	first, err := scraper.collect(context.Background(), false)
	require.NoError(t, err)
	firstPoint := findSQLServerMetric(t, first.Metrics, "sqlserver.stmt.execution_count").Sum().DataPoints().At(0)
	require.True(t, createdAt.Equal(firstPoint.StartTimestamp().AsTime()))

	currentTime = secondCollection
	expectSQLServerSnapshot(mock, fields, 1,
		sqlServerRowValues([]byte("q"), []byte("p"), []byte("handle"), "SELECT 2", "app", createdAt, 1, 10_000),
	)
	second, err := scraper.collect(context.Background(), false)
	require.NoError(t, err)
	require.Zero(t, second.Metrics.DataPointCount(), "the observed reset establishes a zero baseline")
	require.Equal(t, int64(1), scraper.state["1\x00q\x00p"].values[0])

	thirdCollection := secondCollection.Add(time.Minute)
	currentTime = thirdCollection
	expectSQLServerSnapshot(mock, fields, 1,
		sqlServerRowValues([]byte("q"), []byte("p"), []byte("handle"), "SELECT 3", "app", createdAt, 3, 30_000),
	)
	third, err := scraper.collect(context.Background(), false)
	require.NoError(t, err)
	thirdPoint := findSQLServerMetric(t, third.Metrics, "sqlserver.stmt.execution_count").Sum().DataPoints().At(0)
	require.Equal(t, int64(2), thirdPoint.IntValue(), "only counters after the observed reset are cumulative")
	require.True(t, secondCollection.Equal(thirdPoint.StartTimestamp().AsTime()))

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func enabledQueryMetricsConfig(limit int) QueryMetricsConfig {
	cfg := defaultQueryMetricsConfig()
	cfg.Enabled = true
	cfg.Limit = limit
	return cfg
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
	return statementRowWithExecutions(queryHash, queryPlanHash, databaseName, 1, elapsed)
}

func statementRowWithExecutions(queryHash, queryPlanHash, databaseName string, executions, elapsed int64) sqlServerStatementRow {
	return sqlServerStatementRow{
		rawQueryHash:     []byte(queryHash),
		rawQueryPlanHash: []byte(queryPlanHash),
		planHandle:       []byte("plan-" + queryPlanHash),
		databaseName:     databaseName,
		databaseID:       1,
		creationTime:     time.Unix(100, 0),
		values:           []int64{executions, elapsed},
	}
}

func sqlServerRows(fields []string) *sqlmock.Rows {
	return sqlmock.NewRows(append([]string{
		"query_hash",
		"query_plan_hash",
		"plan_handle",
		"database_id",
		"statement_text",
		"query_text_oversized",
		"database_name",
		"creation_time",
	}, fields...))
}

func sqlServerRowValues(
	queryHash, queryPlanHash, planHandle []byte,
	queryText, databaseName string,
	creationTime time.Time,
	values ...int64,
) []driver.Value {
	row := []driver.Value{queryHash, queryPlanHash, planHandle, int64(1), queryText, false, databaseName, creationTime}
	for _, value := range values {
		row = append(row, value)
	}
	return row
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
