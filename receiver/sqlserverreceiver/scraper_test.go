// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"database/sql"
	"regexp"
	"slices"
	"strings"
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
	scraper := newSQLServerScraper(receiver.Settings{}, &Config{}, nil, nil)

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

func TestStartDetectsStatementCapabilitiesOnce(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	mock.ExpectQuery(regexp.QuoteMeta("/* qc-agent */ SELECT TOP 0 * FROM sys.dm_exec_query_stats")).
		WillReturnRows(sqlmock.NewRows([]string{"execution_count", "total_elapsed_time", "total_rows"}))

	cfg := createDefaultConfig().(*Config)
	client := &sqlServerClient{db: db, azureSQL: true, engineEdition: 5}
	scraper := newSQLServerScraper(receiver.Settings{}, cfg, client, nil)
	require.NoError(t, scraper.start(context.Background(), nil))
	require.Equal(t, []string{"execution_count", "total_elapsed_time", "total_rows"}, scraper.statementQuery.fields)
	require.NotContains(t, scraper.statementQuery.text, "sys.dm_exec_plan_attributes")
	require.Contains(t, scraper.statementQuery.text, "DB_ID() AS database_id")
	require.Contains(t, scraper.statementQuery.text, "COALESCE(DB_NAME(), N'') AS database_name")
	mock.ExpectClose()
	require.NoError(t, db.Close())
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
	columns := append([]string{
		"query_hash", "query_plan_hash", "plan_handle", "statement_start_offset", "statement_end_offset",
		"database_id", "statement_text", "database_name",
	}, fields...)
	firstRows := sqlmock.NewRows(columns).AddRow(
		[]byte{0xaa, 0xbb}, []byte{0xcc, 0xdd}, []byte{0xee, 0xff}, int64(0), int64(-1),
		int64(7), "SELECT * FROM users WHERE id = 42", "app",
		int64(4), int64(30_000), int64(8), int64(3), int64(80), int64(4_000),
		int64(90_000), int64(40), int64(900),
	)
	secondRows := sqlmock.NewRows(columns).AddRow(
		[]byte{0xaa, 0xbb}, []byte{0xcc, 0xdd}, []byte{0xee, 0xff}, int64(0), int64(-1),
		int64(7), "SELECT * FROM users WHERE id = 42", "app",
		int64(5), int64(40_000), int64(10), int64(4), int64(100), int64(5_000),
		int64(100_000), int64(50), int64(1_024),
	)
	expectedQuery := regexp.QuoteMeta("/* qc-agent */\nWITH qstats_recent AS (")
	mock.ExpectQuery(expectedQuery).
		WithArgs(
			sql.Named("candidate_limit", 1_000),
			sql.Named("lookback_seconds", 60),
		).
		WillReturnRows(firstRows)
	mock.ExpectQuery(expectedQuery).
		WithArgs(
			sql.Named("candidate_limit", 1_000),
			sql.Named("lookback_seconds", 60),
		).
		WillReturnRows(secondRows)

	cfg := &Config{ServiceName: "sqlserver-primary", QueryMetrics: enabledQueryMetricsConfig(250)}
	cfg.ControllerConfig.CollectionInterval = 30 * time.Second
	statementStore := querymetrics.NewSnapshotStore[sqlServerStatementRow]()
	scraper := newSQLServerScraper(receiver.Settings{
		BuildInfo: component.BuildInfo{Version: "0.1.1"},
	}, cfg, &sqlServerClient{db: db}, statementStore)
	scraper.statementQuery = statementQueryFor("/* qc-agent */\nWITH qstats_recent AS (", fields)
	firstMetrics, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	require.Equal(t, 0, firstMetrics.MetricCount())
	require.Empty(t, statementStore.Load().Rows)

	metrics, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	snapshot := statementStore.Load()
	require.Len(t, snapshot.Rows, 1)
	require.Equal(t, "SELECT * FROM users WHERE id = ?", snapshot.Rows[0].queryText)
	require.Equal(t, querymetrics.SQLSignature(snapshot.Rows[0].queryText), snapshot.Rows[0].queryID)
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

}

func TestSQLServerStatementRowPreservesUnknownDatabaseID(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	mock.ExpectQuery("SELECT").WillReturnRows(sqlmock.NewRows([]string{
		"query_hash", "query_plan_hash", "plan_handle", "statement_start_offset", "statement_end_offset",
		"database_id", "statement_text", "database_name", "total_elapsed_time",
	}).AddRow(
		[]byte{0x01}, []byte{0x02}, []byte{0x03}, int64(4), int64(12), nil, "SELECT 1", "", int64(10),
	))

	rows, err := db.QueryContext(context.Background(), "SELECT")
	require.NoError(t, err)
	require.True(t, rows.Next())
	var row sqlServerStatementRow
	require.NoError(t, row.scan(rows, 1))
	require.False(t, row.databaseID.Valid)
	require.Equal(t, []byte{0x03}, row.planHandle)
	require.Equal(t, int64(4), row.statementStartOffset)
	require.Equal(t, int64(12), row.statementEndOffset)
	require.Empty(t, row.databaseName)
	require.NoError(t, rows.Close())
	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSQLServerStatementRowSeparatesUnknownDatabasesByPlanHandle(t *testing.T) {
	first := statementRow("query", "plan", "", 10)
	first.databaseID = sql.NullInt64{}
	first.planHandle = []byte("first")
	second := first
	second.planHandle = []byte("second")

	require.NotEqual(t, first.key(), second.key())
}

func TestSelectStatementRowsSeedsFirstScrape(t *testing.T) {
	fields := []string{"total_elapsed_time"}
	scraper := newSQLServerScraper(receiver.Settings{}, &Config{QueryMetrics: enabledQueryMetricsConfig(1)}, nil, nil)
	scraper.statementQuery = statementQueryFor("", fields)

	first := []sqlServerStatementRow{
		statementRow("hash", "old-heavy", "app", 1_000),
		statementRow("hash", "new-work", "app", 100),
	}
	require.Empty(t, scraper.selectStatementRows(first))
	require.Len(t, scraper.state, 2)

	second := []sqlServerStatementRow{
		statementRow("hash", "old-heavy", "app", 1_001),
		statementRow("hash", "new-work", "app", 150),
	}
	selected := scraper.selectStatementRows(second)
	require.Len(t, selected, 1)
	require.Equal(t, "new-work", string(selected[0].rawQueryPlanHash))
	require.Equal(t, int64(50), selected[0].elapsedDelta)
}

func TestSelectStatementRowsRanksWhenLimitsMatch(t *testing.T) {
	fields := []string{"total_elapsed_time"}
	cfg := &Config{QueryMetrics: enabledQueryMetricsConfig(2)}
	cfg.QueryMetrics.CandidateLimit = 2
	scraper := newSQLServerScraper(receiver.Settings{}, cfg, nil, nil)
	scraper.statementQuery = statementQueryFor("", fields)
	first := []sqlServerStatementRow{
		statementRow("hash", "larger-total", "app", 10_000),
		statementRow("hash", "recent-work", "app", 1),
	}
	require.Empty(t, scraper.selectStatementRows(first))

	second := []sqlServerStatementRow{
		statementRow("hash", "larger-total", "app", 10_001),
		statementRow("hash", "recent-work", "app", 101),
	}
	selected := scraper.selectStatementRows(second)

	require.Equal(t, "recent-work", string(selected[0].rawQueryPlanHash))
	require.Equal(t, "larger-total", string(selected[1].rawQueryPlanHash))
}

func TestSelectStatementRowsClampsShrunkenTotals(t *testing.T) {
	fields := []string{"total_elapsed_time"}
	scraper := newSQLServerScraper(receiver.Settings{}, &Config{QueryMetrics: enabledQueryMetricsConfig(2)}, nil, nil)
	scraper.statementQuery = statementQueryFor("", fields)

	first := []sqlServerStatementRow{
		statementRow("hash", "shrinking", "app", 10_000),
		statementRow("hash", "growing", "app", 100),
	}
	require.Empty(t, scraper.selectStatementRows(first))

	second := []sqlServerStatementRow{
		statementRow("hash", "shrinking", "app", 6_000),
		statementRow("hash", "growing", "app", 150),
	}
	shrinkingKey := second[0].key()
	selected := scraper.selectStatementRows(second)

	require.Len(t, selected, 1)
	require.Equal(t, "growing", string(selected[0].rawQueryPlanHash))
	require.Equal(t, int64(6_000), scraper.state[shrinkingKey].totalElapsed)
}

func TestSelectStatementRowsUsesStableKeyForTies(t *testing.T) {
	fields := []string{"total_elapsed_time"}
	scraper := newSQLServerScraper(receiver.Settings{}, &Config{QueryMetrics: enabledQueryMetricsConfig(2)}, nil, nil)
	scraper.statementQuery = statementQueryFor("", fields)
	require.Empty(t, scraper.selectStatementRows([]sqlServerStatementRow{
		statementRow("hash", "plan-b", "app", 10),
		statementRow("hash", "plan-a", "app", 20),
	}))

	selected := scraper.selectStatementRows([]sqlServerStatementRow{
		statementRow("hash", "plan-b", "app", 20),
		statementRow("hash", "plan-a", "app", 30),
	})

	require.Len(t, selected, 2)
	require.Equal(t, "plan-a", string(selected[0].rawQueryPlanHash))
	require.Equal(t, "plan-b", string(selected[1].rawQueryPlanHash))
}

func TestSelectStatementRowsBoundsStateToLatestCandidates(t *testing.T) {
	fields := []string{"total_elapsed_time"}
	scraper := newSQLServerScraper(receiver.Settings{}, &Config{QueryMetrics: enabledQueryMetricsConfig(2)}, nil, nil)
	scraper.statementQuery = statementQueryFor("", fields)
	first := []sqlServerStatementRow{
		statementRow("hash", "gone", "app", 10),
		statementRow("hash", "kept", "app", 20),
	}
	require.Empty(t, scraper.selectStatementRows(first))

	second := []sqlServerStatementRow{statementRow("hash", "kept", "app", 30)}
	require.Len(t, scraper.selectStatementRows(second), 1)
	require.Len(t, scraper.state, 1)
	_, ok := scraper.state[first[0].key()]
	require.False(t, ok)
}

func TestScrapePublishesOnlyRowsThatNormalize(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	fields := []string{"execution_count", "total_elapsed_time"}
	rows := sqlmock.NewRows(append([]string{
		"query_hash", "query_plan_hash", "plan_handle", "statement_start_offset", "statement_end_offset",
		"database_id", "statement_text", "database_name",
	}, fields...)).
		AddRow([]byte{0x01}, []byte{0x02}, []byte{0x11}, int64(0), int64(-1), int64(7), "/* comment only */", "app", int64(1), int64(9_000)).
		AddRow([]byte{0x03}, []byte{0x04}, []byte{0x12}, int64(0), int64(-1), int64(7), "SELECT 1", "app", int64(1), int64(100))
	mock.ExpectQuery(regexp.QuoteMeta("/* qc-agent */\nWITH qstats_recent AS (")).WillReturnRows(rows)

	statementStore := querymetrics.NewSnapshotStore[sqlServerStatementRow]()
	statementStore.Publish([]sqlServerStatementRow{{queryID: "existing"}}, time.Unix(1, 0))
	scraper := newSQLServerScraper(
		receiver.Settings{},
		&Config{QueryMetrics: enabledQueryMetricsConfig(2)},
		&sqlServerClient{db: db},
		statementStore,
	)
	scraper.statementQuery = statementQueryFor("/* qc-agent */\nWITH qstats_recent AS (", fields)
	commentRow := sqlServerStatementRow{
		rawQueryHash: []byte{0x01}, rawQueryPlanHash: []byte{0x02}, planHandle: []byte{0x11},
		databaseID: sql.NullInt64{Int64: 7, Valid: true},
	}
	validRow := sqlServerStatementRow{
		rawQueryHash: []byte{0x03}, rawQueryPlanHash: []byte{0x04}, planHandle: []byte{0x12},
		databaseID: sql.NullInt64{Int64: 7, Valid: true},
	}
	scraper.state[commentRow.key()] = sqlServerStatementState{totalElapsed: 8_000}
	scraper.state[validRow.key()] = sqlServerStatementState{totalElapsed: 50}
	metrics, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	snapshot := statementStore.Load()
	require.Len(t, snapshot.Rows, 1)
	require.Equal(t, querymetrics.SQLSignature("SELECT ?"), snapshot.Rows[0].queryID)
	require.Equal(t, "SELECT ?", snapshot.Rows[0].queryText)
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
	require.True(t, strings.HasPrefix(query.text, "/* qc-agent */\nWITH"))
	require.Contains(t, query.text, "SELECT value")
	require.Contains(t, query.text, "FROM sys.dm_exec_plan_attributes(qs.plan_handle)")
	require.NotContains(t, query.text, "OUTER APPLY")
	require.NotContains(t, query.text, "COALESCE(\n      TRY_CONVERT")
	require.NotContains(t, query.text, "DB_NAME(candidates.database_id), DB_NAME()")
	require.Contains(t, query.text, "COALESCE(DB_NAME(candidates.database_id), N'')")
}

func TestSQLServerQuerySelectsEveryAvailableDatadogField(t *testing.T) {
	query, err := newSQLServerStatementQuery(allSQLServerStatementColumns(), true)
	require.NoError(t, err)
	for _, field := range sqlServerStatementFields {
		require.Contains(t, query.text, "qs."+field)
		require.Contains(t, query.text, "SUM("+field+") AS "+field)
		require.Contains(t, query.text, "candidates."+field)
	}
	require.NotContains(t, query.text, "last_elapsed_time_ms")
}

func TestSQLServerQueryResolvesTextOnlyForCandidates(t *testing.T) {
	for name, azureSQL := range map[string]bool{"azure": true, "sqlserver": false} {
		t.Run(name, func(t *testing.T) {
			query, err := newSQLServerStatementQuery(allSQLServerStatementColumns(), azureSQL)
			require.NoError(t, err)
			text := query.text

			limitAt := strings.Index(text, "TOP (@candidate_limit)")
			require.GreaterOrEqual(t, limitAt, 0)
			require.Equal(t, 1, strings.Count(text, "dm_exec_sql_text"))
			require.Greater(t, strings.Index(text, "dm_exec_sql_text"), limitAt)
			require.Greater(t, strings.Index(text, "SUBSTRING"), limitAt)

			// Everything before the candidate stage stays free of statement text.
			aggregation := text[:strings.Index(text, "candidates AS (")]
			require.NotContains(t, aggregation, "statement_text")
			require.NotContains(t, aggregation, "dm_exec_sql_text")
			require.NotContains(t, aggregation, "SUBSTRING")
			require.NotContains(t, aggregation, "database_name")
		})
	}
}

func TestSQLServerQueryAppliesLookbackBeforeAggregation(t *testing.T) {
	query, err := newSQLServerStatementQuery(allSQLServerStatementColumns(), true)
	require.NoError(t, err)
	firstStage := query.text[:strings.Index(query.text, "qstats_grouped")]
	require.Contains(t, firstStage,
		"DATEADD(ms, qs.last_elapsed_time / 1000, qs.last_execution_time)")
	require.Contains(t, firstStage, "DATEADD(second, -@lookback_seconds, GETDATE())")
	require.NotContains(t, query.text, "HAVING")
}

func TestSQLServerQueryAggregatesOneCoherentRepresentativeTuple(t *testing.T) {
	query, err := newSQLServerStatementQuery(allSQLServerStatementColumns(), false)
	require.NoError(t, err)
	require.NotContains(t, query.text, "ROW_NUMBER()")
	require.NotContains(t, query.text, "representative_rank")
	require.Contains(t, query.text, "MAX(CONCAT(")
	require.Contains(t, query.text, "CONVERT(varchar(130), CONVERT(binary(64), plan_handle), 1)")
	require.Contains(t, query.text, "CONVERT(varchar(130), CONVERT(binary(64), sql_handle), 1)")
	require.Contains(t, query.text, "CONVERT(varchar(10), CONVERT(binary(4), statement_start_offset), 1)")
	require.Contains(t, query.text, "CONVERT(varchar(10), CONVERT(binary(4), statement_end_offset), 1)")
	require.Contains(t, query.text, "MAX(last_execution_time) AS last_execution_time")
	require.NotContains(t, query.text, "WHEN database_id IS NULL THEN plan_handle")
	require.Contains(t, query.text, "SUBSTRING(candidates.representative_tuple, 1, 130)")
	require.Contains(t, query.text, "SUBSTRING(candidates.representative_tuple, 131, 130)")
	require.Contains(t, query.text, "SUBSTRING(candidates.representative_tuple, 261, 10)")
	require.Contains(t, query.text, "SUBSTRING(candidates.representative_tuple, 271, 10)")
	require.Contains(t, query.text, ") AS representative(plan_handle, sql_handle, statement_start_offset, statement_end_offset)")
	require.Contains(t, query.text, "representative.plan_handle")
	require.Contains(t, query.text, "representative.statement_start_offset")
	require.Contains(t, query.text, "representative.statement_end_offset")
	require.NotContains(t, query.text, "MAX(plan_handle)")
	require.NotContains(t, query.text, "MAX(sql_handle)")
	require.NotContains(t, query.text, "MAX(statement_start_offset)")
	require.NotContains(t, query.text, "MAX(statement_end_offset)")
	// Each CTE is consumed exactly once (definition plus one reference), so SQL
	// Server does not need a second pass to recover the representative tuple.
	require.Equal(t, 2, strings.Count(query.text, "qstats_grouped"))
	require.Equal(t, 2, strings.Count(query.text, "qstats_recent"))
}

func TestSQLServerQueryFiltersUnusableTextAfterResolution(t *testing.T) {
	query, err := newSQLServerStatementQuery(allSQLServerStatementColumns(), true)
	require.NoError(t, err)
	require.Contains(t, query.text, "sql_text.encrypted = 0")
	require.Contains(t, query.text, "resolved.statement_text IS NOT NULL")
	require.Contains(t, query.text, "LTRIM(RTRIM(resolved.statement_text)) <> N''")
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
	cfg.ServiceName = "sqlserver-primary"
	cfg.QueryMetrics.Enabled = true
	require.ErrorContains(t, cfg.Validate(), "query_metrics requires datasource")

	cfg.DataSource = "sqlserver://querycomment:test@localhost:1433?database=app"
	require.NoError(t, cfg.Validate())
}

func TestConfigValidatesCandidateLimit(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.ServiceName = "sqlserver-primary"
	cfg.DataSource = "sqlserver://querycomment:test@localhost:1433?database=app"
	cfg.QueryMetrics.Enabled = true
	require.Equal(t, 1_000, cfg.QueryMetrics.CandidateLimit)
	require.NoError(t, cfg.Validate())

	cfg.QueryMetrics.CandidateLimit = 0
	require.ErrorContains(t, cfg.Validate(), "candidate_limit must be greater than zero")

	cfg.QueryMetrics.CandidateLimit = cfg.QueryMetrics.Limit - 1
	require.ErrorContains(t, cfg.Validate(), "must be at least query_metrics.limit")

	cfg.QueryMetrics.CandidateLimit = 10_001
	require.ErrorContains(t, cfg.Validate(), "must not exceed 10000")

	disabled := defaultQueryMetricsConfig()
	disabled.CandidateLimit = 0
	require.NoError(t, disabled.Validate())
}

func TestConfigRequiresServiceName(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.DataSource = "sqlserver://querycomment:test@localhost:1433?database=app"
	cfg.ServiceName = " "
	require.ErrorContains(t, cfg.Validate(), "service_name is required")

	cfg.ServiceName = "sqlserver-primary"
	require.NoError(t, cfg.Validate())
}

func TestDefaultConfigCollectsOncePerMinute(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	require.Equal(t, time.Minute, cfg.ControllerConfig.CollectionInterval)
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
		rawQueryHash:       []byte(queryHash),
		rawQueryPlanHash:   []byte(queryPlanHash),
		planHandle:         []byte("plan-handle"),
		statementEndOffset: -1,
		databaseID:         sql.NullInt64{Int64: 7, Valid: true},
		databaseName:       databaseName,
		values:             []int64{elapsed},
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
