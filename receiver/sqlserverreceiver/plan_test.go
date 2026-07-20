// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/querycomment/collector/internal/querymetrics"
)

func TestSQLServerPlanLookupIsParameterizedAndServerBounded(t *testing.T) {
	require.Contains(t, sqlServerPlanLookupQuery, "sys.dm_exec_query_plan(@plan_handle)")
	require.Contains(t, sqlServerPlanLookupQuery, "@max_plan_utf16_bytes")
	require.Contains(t, sqlServerPlanLookupQuery, "DATALENGTH")
	require.NotContains(t, sqlServerPlanLookupQuery, "db.query.text")
}

func TestCollectPlansUsesExactIntervalTopNAndUpdatesEveryCandidate(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	fields := []string{
		"execution_count",
		"total_worker_time",
		"total_physical_reads",
		"total_logical_writes",
		"total_logical_reads",
		"total_elapsed_time",
		"total_rows",
		"total_grant_kb",
	}
	cfg := &Config{QueryMetrics: enabledQueryMetricsConfig(1)}
	cfg.ControllerConfig.CollectionInterval = time.Minute
	cfg.QueryMetrics.CandidateLimit = 2
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	cfg.QueryMetrics.ExplainPlans.MaxPerInterval = 1
	scraper := newSQLServerScraper(receiver.Settings{
		BuildInfo: component.BuildInfo{Version: "test"},
	}, cfg)
	scraper.db = db
	scraper.statementQuery = statementQueryFor("stats query", fields)
	createdAt := time.Unix(100, 0)

	expectSQLServerSnapshot(mock, fields, 2,
		sqlServerRowValues([]byte("q1"), []byte("p1"), []byte("handle1"), "SELECT * FROM users WHERE id = 1", "app", createdAt,
			1, 100, 1, 1, 10, 1_000, 1, 4),
		sqlServerRowValues([]byte("q2"), []byte("p2"), []byte("handle2"), "SELECT * FROM orders WHERE id = 2", "app", createdAt,
			1, 200, 2, 2, 20, 2_000, 2, 8),
	)
	first, err := scraper.collect(context.Background(), true)
	require.NoError(t, err)
	require.Zero(t, first.Logs.LogRecordCount(), "first observation establishes the interval baseline")
	require.Len(t, scraper.state, 2)

	expectSQLServerSnapshot(mock, fields, 2,
		sqlServerRowValues([]byte("q1"), []byte("p1"), []byte("handle1"), "SELECT * FROM users WHERE id = 3", "app", createdAt,
			2, 110, 2, 2, 11, 1_100, 2, 5),
		sqlServerRowValues([]byte("q2"), []byte("p2"), []byte("handle2"), "SELECT * FROM orders WHERE id = 4", "app", createdAt,
			2, 700, 4, 5, 50, 7_000, 7, 16),
	)
	mock.ExpectQuery(regexp.QuoteMeta(sqlServerPlanLookupQuery)).
		WithArgs(
			sql.Named("plan_handle", []byte("handle2")),
			sql.Named("max_plan_utf16_bytes", cfg.QueryMetrics.ExplainPlans.MaxPlanBytes*2),
		).
		WillReturnRows(sqlmock.NewRows([]string{"query_plan"}).AddRow(
			"<ShowPlanXML><StmtSimple StatementText=\"SELECT * FROM orders WHERE id = 4\" /></ShowPlanXML>",
		))
	second, err := scraper.collect(context.Background(), true)
	require.NoError(t, err)
	require.Equal(t, 1, second.Logs.LogRecordCount())
	secondRecord := second.Logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
	require.Equal(t, "db.server.top_query", secondRecord.EventName())
	plan, ok := secondRecord.Attributes().Get("sqlserver.query_plan")
	require.True(t, ok)
	require.NotContains(t, plan.Str(), "id = 4")
	queryHash, ok := secondRecord.Attributes().Get("sqlserver.query_hash")
	require.True(t, ok)
	require.Equal(t, "7132", queryHash.Str(), "only q2, the interval top query, may be explained")
	queryText, ok := secondRecord.Attributes().Get("db.query.text")
	require.True(t, ok)
	require.NotContains(t, queryText.Str(), "id = 4")
	executions, ok := secondRecord.Attributes().Get("sqlserver.execution_count")
	require.True(t, ok)
	require.Equal(t, int64(1), executions.Int())
	elapsed, ok := secondRecord.Attributes().Get("sqlserver.total_elapsed_time")
	require.True(t, ok)
	require.InDelta(t, 0.005, elapsed.Double(), 0.000001)

	// q1 was outside the prior top N, but its baseline was still advanced. Its
	// next delta is therefore 1,000 rather than its 2,100 lifetime total.
	expectSQLServerSnapshot(mock, fields, 2,
		sqlServerRowValues([]byte("q1"), []byte("p1"), []byte("handle1"), "SELECT * FROM users WHERE id = 5", "app", createdAt,
			3, 1_110, 3, 3, 21, 2_100, 3, 6),
		sqlServerRowValues([]byte("q2"), []byte("p2"), []byte("handle2"), "SELECT * FROM orders WHERE id = 6", "app", createdAt,
			3, 701, 5, 6, 51, 7_001, 8, 17),
	)
	mock.ExpectQuery(regexp.QuoteMeta(sqlServerPlanLookupQuery)).
		WithArgs(
			sql.Named("plan_handle", []byte("handle1")),
			sql.Named("max_plan_utf16_bytes", cfg.QueryMetrics.ExplainPlans.MaxPlanBytes*2),
		).
		WillReturnRows(sqlmock.NewRows([]string{"query_plan"}).AddRow(
			"<ShowPlanXML><StmtSimple StatementText=\"SELECT * FROM users WHERE id = 5\" /></ShowPlanXML>",
		))
	third, err := scraper.collect(context.Background(), true)
	require.NoError(t, err)
	require.Equal(t, 1, third.Logs.LogRecordCount())

	// A success-cache hit suppresses both lookup and duplicate emission.
	expectSQLServerSnapshot(mock, fields, 2,
		sqlServerRowValues([]byte("q1"), []byte("p1"), []byte("handle1"), "SELECT * FROM users WHERE id = 7", "app", createdAt,
			4, 2_110, 4, 4, 31, 3_100, 4, 7),
		sqlServerRowValues([]byte("q2"), []byte("p2"), []byte("handle2"), "SELECT * FROM orders WHERE id = 8", "app", createdAt,
			4, 702, 6, 7, 52, 7_002, 9, 18),
	)
	fourth, err := scraper.collect(context.Background(), true)
	require.NoError(t, err)
	require.Zero(t, fourth.Logs.LogRecordCount())

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPlanFailureIsCachedAndNeverLogsRawPlan(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	core, observed := observer.New(zapcore.DebugLevel)
	logger := zap.New(core)
	cfg := &Config{QueryMetrics: enabledQueryMetricsConfig(1)}
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	cfg.QueryMetrics.ExplainPlans.MaxPerInterval = 1
	scraper := newSQLServerScraper(receiver.Settings{
		TelemetrySettings: component.TelemetrySettings{Logger: logger},
	}, cfg)
	scraper.db = db
	scraper.statementQuery = statementQueryFor("", []string{"execution_count", "total_elapsed_time"})
	scraper.obfuscatePlanAttribute = func(string) (string, error) {
		return "", errors.New("forced failure containing super-secret")
	}
	row := statementRowWithExecutions("query", "plan", "app", 2, 2_000)
	row.queryHash = "query-hash"
	row.queryPlanHash = "plan-hash"
	row.queryText = "SELECT ?"
	row.normalized = true
	row.deltas = []int64{1, 1_000}
	row.executionDelta = 1
	row.elapsedDelta = 1_000

	mock.ExpectQuery(regexp.QuoteMeta(sqlServerPlanLookupQuery)).
		WithArgs(
			sql.Named("plan_handle", row.planHandle),
			sql.Named("max_plan_utf16_bytes", cfg.QueryMetrics.ExplainPlans.MaxPlanBytes*2),
		).
		WillReturnRows(sqlmock.NewRows([]string{"query_plan"}).AddRow(
			"<ShowPlanXML><StmtSimple StatementText=\"SELECT 'super-secret'\" /></ShowPlanXML>",
		))
	logs := scraper.collectExplainPlans(context.Background(), []sqlServerStatementRow{row}, time.Now())
	require.Zero(t, logs.LogRecordCount())
	logs = scraper.collectExplainPlans(context.Background(), []sqlServerStatementRow{row}, time.Now())
	require.Zero(t, logs.LogRecordCount(), "failure cache must suppress an immediate retry")
	for _, entry := range observed.All() {
		require.NotContains(t, entry.Message, "super-secret")
		for _, field := range entry.Context {
			require.NotContains(t, field.String, "super-secret")
		}
	}

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestMissingOrEvictedPlanIsNonFatal(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	cfg := &Config{QueryMetrics: enabledQueryMetricsConfig(1)}
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	cfg.QueryMetrics.ExplainPlans.MaxPerInterval = 1
	scraper := newSQLServerScraper(receiver.Settings{}, cfg)
	scraper.db = db
	scraper.statementQuery = statementQueryFor("", []string{"execution_count", "total_elapsed_time"})
	row := activePlanRow("query", "plan", "evicted-handle")

	mock.ExpectQuery(regexp.QuoteMeta(sqlServerPlanLookupQuery)).
		WithArgs(
			sql.Named("plan_handle", row.planHandle),
			sql.Named("max_plan_utf16_bytes", cfg.QueryMetrics.ExplainPlans.MaxPlanBytes*2),
		).
		WillReturnRows(sqlmock.NewRows([]string{"query_plan"}).AddRow(nil))
	logs := scraper.collectExplainPlans(context.Background(), []sqlServerStatementRow{row}, time.Now())
	require.Zero(t, logs.LogRecordCount())

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestMetricsOnlyCollectionNeverLooksUpPlans(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	fields := []string{"execution_count", "total_elapsed_time"}
	cfg := &Config{QueryMetrics: enabledQueryMetricsConfig(1)}
	cfg.ControllerConfig.CollectionInterval = time.Minute
	cfg.QueryMetrics.CandidateLimit = 1
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	scraper := newSQLServerScraper(receiver.Settings{}, cfg)
	scraper.db = db
	scraper.statementQuery = statementQueryFor("stats query", fields)
	createdAt := time.Unix(100, 0)

	expectSQLServerSnapshot(mock, fields, 1,
		sqlServerRowValues([]byte("q"), []byte("p"), []byte("handle"), "SELECT 1", "app", createdAt, 1, 1_000),
	)
	_, err = scraper.collect(context.Background(), false)
	require.NoError(t, err)
	expectSQLServerSnapshot(mock, fields, 1,
		sqlServerRowValues([]byte("q"), []byte("p"), []byte("handle"), "SELECT 2", "app", createdAt, 2, 2_000),
	)
	signals, err := scraper.collect(context.Background(), false)
	require.NoError(t, err)
	require.Zero(t, signals.Logs.LogRecordCount())

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPlanCollectionHonorsAttemptAndTimeBudgets(t *testing.T) {
	t.Run("attempt budget", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		cfg := &Config{QueryMetrics: enabledQueryMetricsConfig(2)}
		cfg.QueryMetrics.ExplainPlans.Enabled = true
		cfg.QueryMetrics.ExplainPlans.MaxPerInterval = 1
		scraper := newSQLServerScraper(receiver.Settings{}, cfg)
		scraper.db = db
		scraper.statementQuery = statementQueryFor("", []string{"execution_count", "total_elapsed_time"})
		rows := []sqlServerStatementRow{
			activePlanRow("query-1", "plan-1", "handle-1"),
			activePlanRow("query-2", "plan-2", "handle-2"),
		}

		mock.ExpectQuery(regexp.QuoteMeta(sqlServerPlanLookupQuery)).
			WithArgs(
				sql.Named("plan_handle", []byte("handle-1")),
				sql.Named("max_plan_utf16_bytes", cfg.QueryMetrics.ExplainPlans.MaxPlanBytes*2),
			).
			WillReturnRows(sqlmock.NewRows([]string{"query_plan"}).AddRow(
				"<ShowPlanXML><StmtSimple StatementText=\"SELECT 1\" /></ShowPlanXML>",
			))
		logs := scraper.collectExplainPlans(context.Background(), rows, time.Now())
		require.Equal(t, 1, logs.LogRecordCount())

		mock.ExpectClose()
		require.NoError(t, db.Close())
		require.NoError(t, mock.ExpectationsWereMet(), "the second plan must not be queried")
	})

	t.Run("query timeout", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		cfg := &Config{QueryMetrics: enabledQueryMetricsConfig(1)}
		cfg.QueryMetrics.ExplainPlans.Enabled = true
		cfg.QueryMetrics.ExplainPlans.MaxPerInterval = 1
		cfg.QueryMetrics.ExplainPlans.QueryTimeout = 5 * time.Millisecond
		cfg.QueryMetrics.ExplainPlans.CollectionTimeout = 20 * time.Millisecond
		scraper := newSQLServerScraper(receiver.Settings{}, cfg)
		scraper.db = db
		scraper.statementQuery = statementQueryFor("", []string{"execution_count", "total_elapsed_time"})
		row := activePlanRow("query", "plan", "handle")

		mock.ExpectQuery(regexp.QuoteMeta(sqlServerPlanLookupQuery)).
			WithArgs(
				sql.Named("plan_handle", []byte("handle")),
				sql.Named("max_plan_utf16_bytes", cfg.QueryMetrics.ExplainPlans.MaxPlanBytes*2),
			).
			WillDelayFor(100 * time.Millisecond).
			WillReturnRows(sqlmock.NewRows([]string{"query_plan"}).AddRow(
				"<ShowPlanXML></ShowPlanXML>",
			))
		started := time.Now()
		logs := scraper.collectExplainPlans(context.Background(), []sqlServerStatementRow{row}, time.Now())
		require.Zero(t, logs.LogRecordCount())
		require.Less(t, time.Since(started), 100*time.Millisecond)

		mock.ExpectClose()
		require.NoError(t, db.Close())
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestPlanCacheKeysAreIsolatedAndUseHandleFallback(t *testing.T) {
	first := activePlanRow("query", "plan", "handle-1")
	second := activePlanRow("query", "plan", "handle-2")
	second.databaseID = 2
	second.databaseName = first.databaseName
	require.NotEqual(t, first.successPlanCacheKey(), second.successPlanCacheKey())

	first.rawQueryPlanHash = nil
	second = first
	second.planHandle = []byte("handle-2")
	require.NotEqual(t, first.successPlanCacheKey(), second.successPlanCacheKey())
	require.NotEqual(t, first.failurePlanCacheKey(), second.failurePlanCacheKey())
}

func activePlanRow(queryHash, planHash, handle string) sqlServerStatementRow {
	row := statementRowWithExecutions(queryHash, planHash, "app", 2, 2_000)
	row.planHandle = []byte(handle)
	row.queryHash = queryHash
	row.queryPlanHash = planHash
	row.queryText = "SELECT ?"
	row.normalized = true
	row.deltas = []int64{1, 1_000}
	row.executionDelta = 1
	row.elapsedDelta = 1_000
	return row
}

func expectSQLServerSnapshot(
	mock sqlmock.Sqlmock,
	fields []string,
	candidateLimit int,
	values ...[]driver.Value,
) {
	rows := sqlServerRows(fields)
	for _, value := range values {
		rows.AddRow(value...)
	}
	mock.ExpectQuery(regexp.QuoteMeta("stats query")).
		WithArgs(
			sql.Named("candidate_limit", candidateLimit),
			sql.Named("lookback_seconds", 120),
			sql.Named("max_query_text_bytes", querymetrics.MaxQueryTextBytes),
		).
		WillReturnRows(rows)
}
