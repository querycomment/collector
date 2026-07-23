// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	mysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"

	"github.com/querycomment/collector/internal/querymetrics"
)

func TestMySQLDSNUsesReceiverClient(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = "db.example.com:3306"
	cfg.Username = "querycomment"
	cfg.Password = configopaque.String("p@ss word")
	cfg.Database = "app"
	cfg.TLS.Insecure = true

	client := newMySQLClient(cfg)
	dsn, err := client.dsn(context.Background())
	require.NoError(t, err)
	parsed, err := mysql.ParseDSN(dsn)
	require.NoError(t, err)
	require.Equal(t, "querycomment", parsed.User)
	require.Equal(t, "p@ss word", parsed.Passwd)
	require.Equal(t, "app", parsed.DBName)
	require.False(t, parsed.ParseTime)
	require.Empty(t, parsed.TLSConfig)
}

func TestDefaultConfigDoesNotForceTLSInsecure(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	require.False(t, cfg.TLS.Insecure)
}

func TestConfigUnmarshalDefaultsTLSInsecureWhenTLSIsOmitted(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	err := confmap.NewFromStringMap(map[string]any{
		"endpoint": "db.example.com:3306",
		"username": "querycomment",
		"password": "p@ss word",
		"database": "app",
	}).Unmarshal(cfg)
	require.NoError(t, err)
	require.True(t, cfg.TLS.Insecure)
}

func TestMySQLStatementsQueryTemplate(t *testing.T) {
	standard := mysqlStatementsQuery(mysqlStatementCapabilities{}, 25, 2*time.Minute)
	require.True(t, strings.HasPrefix(standard, "/* qc-agent */\nSELECT"))
	require.Contains(t, standard, "COALESCE(NULLIF(DIGEST_TEXT, ''), DIGEST, '')")
	require.Contains(t, standard, "SUM_SORT_SCAN\nFROM performance_schema.events_statements_summary_by_digest")
	require.NotContains(t, standard, "QUANTILE_95")
	require.NotContains(t, standard, "DIGEST_TEXT NOT LIKE")
	require.Contains(t, standard, "LAST_SEEN >= NOW() - INTERVAL 120 SECOND")
	require.Contains(t, standard, "SCHEMA_NAME IS NOT NULL")
	require.Contains(t, standard, "LIMIT 25")

	extended := mysqlStatementsQuery(mysqlStatementCapabilities{digestExtendedColumns: true}, 25, 2*time.Minute)
	require.True(t, strings.HasPrefix(extended, "/* qc-agent */\nSELECT"))
	require.Contains(t, extended, "SUM_SORT_SCAN,\n  ROUND(QUANTILE_95 / 1000000000, 3)")
	require.Contains(t, extended, "MAX_TOTAL_MEMORY\nFROM performance_schema.events_statements_summary_by_digest")

	withSample := mysqlStatementsQuery(mysqlStatementCapabilities{querySampleTextColumn: true}, 25, 2*time.Minute)
	require.Contains(t, withSample, "COALESCE(QUERY_SAMPLE_TEXT, '')")
}

func TestMySQLVersionSupportsDigestExtendedColumns(t *testing.T) {
	for _, test := range []struct {
		version   string
		supported bool
	}{
		{version: "8.0.30", supported: false},
		{version: "8.0.31", supported: true},
		{version: "8.4.0", supported: true},
		{version: "9.0.1", supported: true},
		{version: "10.11.6-MariaDB", supported: false},
		{version: "unknown", supported: false},
	} {
		t.Run(test.version, func(t *testing.T) {
			require.Equal(t, test.supported, mysqlVersionSupportsDigestExtendedColumns(test.version))
		})
	}
}

func TestMySQLScraperStartBuildsStatementQueryShapeFromVersion(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.CandidateLimit = 25
	cfg.QueryMetrics.LookbackTime = 2 * time.Minute
	client := newMySQLClient(cfg)
	client.db = db
	client.version = "8.4.0"
	scraper := newMySQLScraper(
		receiver.Settings{},
		cfg,
		client,
		querymetrics.NewSnapshotStore[mySQLStatementRow](),
	)

	require.NoError(t, scraper.start(context.Background(), nil))
	require.True(t, scraper.statementCapabilities.digestExtendedColumns)
	require.True(t, scraper.statementCapabilities.querySampleTextColumn)
	require.Contains(t, scraper.statementsQuery, "COALESCE(QUERY_SAMPLE_TEXT, '')")

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestScrapeMySQLStatementsUsesCachedQueryShape(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	rows := sqlmock.NewRows([]string{
		"query_id", "query_text", "schema_name", "exec_count", "run_time", "lock_time",
		"rows_examined", "rows_sent", "rows_affected", "errors", "warnings",
		"tmp_disk_tables", "tmp_tables", "sort_merge_passes", "sort_rows",
		"no_index_used", "no_good_index_used", "select_full_join", "select_full_range_join",
		"select_range", "select_range_check", "select_scan", "sort_range", "sort_scan",
		"p95", "p99", "max_total_memory",
	}).AddRow(
		"AABB", "SELECT * FROM `users` WHERE `id` = ?", "app", int64(5), int64(100), int64(10),
		int64(50), int64(20), int64(2), int64(1), int64(3),
		int64(4), int64(5), int64(6), int64(7),
		int64(8), int64(9), int64(10), int64(11),
		int64(12), int64(13), int64(14), int64(15), int64(16),
		20.5, 30.5, int64(4096),
	)
	mock.ExpectQuery("(?s)FROM performance_schema.events_statements_summary_by_digest.*LIMIT 10000").WillReturnRows(rows)

	cfg := &Config{ServiceName: "mysql-primary", QueryMetrics: enabledQueryMetricsConfig(250)}
	client := newMySQLClient(cfg)
	statementStore := querymetrics.NewSnapshotStore[mySQLStatementRow]()
	scraper := newMySQLScraper(receiver.Settings{
		BuildInfo: component.BuildInfo{Version: "0.1.1"},
	}, cfg, client, statementStore)
	client.db = db
	scraper.statementCapabilities.digestExtendedColumns = true
	scraper.statementsQuery = mysqlStatementsQuery(
		scraper.statementCapabilities,
		scraper.cfg.QueryMetrics.CandidateLimit,
		scraper.cfg.QueryMetrics.LookbackTime,
	)
	scraper.statementState[mySQLStatementKey{schemaName: "app", queryID: "AABB"}] = mySQLStatementState{runTime: 50}
	metrics, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())

	executions := findMySQLMetric(t, metrics, "mysql.stmt.exec_count")
	require.Equal(t, pmetric.MetricTypeSum, executions.Type())
	require.Empty(t, executions.Unit())
	require.True(t, executions.Sum().IsMonotonic())
	require.Equal(t, pmetric.AggregationTemporalityCumulative, executions.Sum().AggregationTemporality())
	point := executions.Sum().DataPoints().At(0)
	require.Equal(t, pmetric.NumberDataPointValueTypeInt, point.ValueType())
	require.Equal(t, int64(5), point.IntValue())
	require.NotZero(t, point.Timestamp())
	require.NotZero(t, point.StartTimestamp())
	require.LessOrEqual(t, point.StartTimestamp(), point.Timestamp())
	require.Equal(t, map[string]any{
		"query_id": "AABB", "query_text": "SELECT * FROM `users` WHERE `id` = ?", "schema_name": "app",
	}, point.Attributes().AsRaw())

	p95 := findMySQLMetric(t, metrics, "mysql.stmt.p95")
	require.Equal(t, pmetric.MetricTypeGauge, p95.Type())
	require.Equal(t, "ms", p95.Unit())
	require.Equal(t, pmetric.NumberDataPointValueTypeDouble, p95.Gauge().DataPoints().At(0).ValueType())
	require.Equal(t, 20.5, p95.Gauge().DataPoints().At(0).DoubleValue())

	require.Equal(t, "github.com/querycomment/collector", metrics.ResourceMetrics().At(0).ScopeMetrics().At(0).Scope().Name())
}

func TestTopMySQLStatementsUsePositiveIntervalRunTimeAndUpdateEveryCandidate(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.Limit = 1
	cfg.QueryMetrics.CandidateLimit = 3
	scraper := newMySQLScraper(
		receiver.Settings{},
		cfg,
		newMySQLClient(cfg),
		querymetrics.NewSnapshotStore[mySQLStatementRow](),
	)

	first := []mySQLStatementRow{
		{queryID: "new-heavy", schemaName: "app", runTime: 10},
		{queryID: "old-heavy", schemaName: "app", runTime: 1_000},
		{queryID: "outside-top", schemaName: "app", runTime: 500},
	}
	selected := scraper.selectStatementRows(first)
	require.Empty(t, selected)
	require.Len(t, scraper.statementState, 3)

	second := []mySQLStatementRow{
		{queryID: "new-heavy", schemaName: "app", runTime: 510},
		{queryID: "old-heavy", schemaName: "app", runTime: 1_010},
		{queryID: "outside-top", schemaName: "app", runTime: 700},
	}
	selected = scraper.selectStatementRows(second)
	require.Equal(t, "new-heavy", selected[0].queryID)
	require.Equal(t, int64(500), selected[0].runTimeDelta)

	reset := []mySQLStatementRow{
		{queryID: "new-heavy", schemaName: "app", runTime: 1},
		{queryID: "old-heavy", schemaName: "app", runTime: 1_020},
	}
	selected = scraper.selectStatementRows(reset)
	require.Equal(t, "old-heavy", selected[0].queryID)
	require.Equal(t, int64(10), selected[0].runTimeDelta)
	require.Len(t, scraper.statementState, 2)
}

func TestScrapeMySQLStatementsPublishesSelectedRows(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	rows := sqlmock.NewRows([]string{
		"query_id", "query_text", "schema_name", "exec_count", "run_time", "lock_time",
		"rows_examined", "rows_sent", "rows_affected", "errors", "warnings",
		"tmp_disk_tables", "tmp_tables", "sort_merge_passes", "sort_rows",
		"no_index_used", "no_good_index_used", "select_full_join", "select_full_range_join",
		"select_range", "select_range_check", "select_scan", "sort_range", "sort_scan",
		"query_sample_text",
	}).AddRow(
		"AABB", "SELECT * FROM users WHERE id = ?", "app", int64(5), int64(100), int64(10),
		int64(50), int64(20), int64(2), int64(1), int64(3),
		int64(4), int64(5), int64(6), int64(7),
		int64(8), int64(9), int64(10), int64(11),
		int64(12), int64(13), int64(14), int64(15), int64(16),
		"SELECT * FROM users WHERE id = 7",
	)
	mock.ExpectQuery("(?s)FROM performance_schema.events_statements_summary_by_digest.*LIMIT 10000").WillReturnRows(rows)

	cfg := &Config{QueryMetrics: enabledQueryMetricsConfig(250)}
	client := newMySQLClient(cfg)
	statementStore := querymetrics.NewSnapshotStore[mySQLStatementRow]()
	scraper := newMySQLScraper(receiver.Settings{}, cfg, client, statementStore)
	client.db = db
	scraper.statementCapabilities.querySampleTextColumn = true
	scraper.statementsQuery = mysqlStatementsQuery(
		scraper.statementCapabilities,
		scraper.cfg.QueryMetrics.CandidateLimit,
		scraper.cfg.QueryMetrics.LookbackTime,
	)
	scraper.statementState[mySQLStatementKey{schemaName: "app", queryID: "AABB"}] = mySQLStatementState{runTime: 50}

	_, err = scraper.scrape(context.Background())
	require.NoError(t, err)

	snapshot := statementStore.Load()
	require.Len(t, snapshot.Rows, 1)
	require.Equal(t, "SELECT * FROM users WHERE id = 7", snapshot.Rows[0].querySampleText)
	require.NotZero(t, snapshot.CollectedAt)

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestScrapeMySQLStatementsAllowsNilStatementStore(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	rows := sqlmock.NewRows([]string{
		"query_id", "query_text", "schema_name", "exec_count", "run_time", "lock_time",
		"rows_examined", "rows_sent", "rows_affected", "errors", "warnings",
		"tmp_disk_tables", "tmp_tables", "sort_merge_passes", "sort_rows",
		"no_index_used", "no_good_index_used", "select_full_join", "select_full_range_join",
		"select_range", "select_range_check", "select_scan", "sort_range", "sort_scan",
	}).AddRow(
		"AABB", "SELECT 1", "app", int64(1), int64(100), int64(0),
		int64(0), int64(1), int64(0), int64(0), int64(0),
		int64(0), int64(0), int64(0), int64(0),
		int64(0), int64(0), int64(0), int64(0),
		int64(0), int64(0), int64(0), int64(0), int64(0),
	)
	mock.ExpectQuery("(?s)FROM performance_schema.events_statements_summary_by_digest.*LIMIT 10000").WillReturnRows(rows)

	cfg := &Config{QueryMetrics: enabledQueryMetricsConfig(250)}
	client := newMySQLClient(cfg)
	scraper := newMySQLScraper(receiver.Settings{}, cfg, client, nil)
	client.db = db
	scraper.statementsQuery = mysqlStatementsQuery(
		scraper.statementCapabilities,
		scraper.cfg.QueryMetrics.CandidateLimit,
		scraper.cfg.QueryMetrics.LookbackTime,
	)
	scraper.statementState[mySQLStatementKey{schemaName: "app", queryID: "AABB"}] = mySQLStatementState{runTime: 50}

	metrics, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	require.NotZero(t, metrics.DataPointCount())

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestScrapeMySQLStatementsLimitsQueryTextBytes(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	rows := sqlmock.NewRows([]string{
		"query_id", "query_text", "schema_name", "exec_count", "run_time", "lock_time",
		"rows_examined", "rows_sent", "rows_affected", "errors", "warnings",
		"tmp_disk_tables", "tmp_tables", "sort_merge_passes", "sort_rows",
		"no_index_used", "no_good_index_used", "select_full_join", "select_full_range_join",
		"select_range", "select_range_check", "select_scan", "sort_range", "sort_scan",
	}).AddRow(
		"AABB", strings.Repeat("x", querymetrics.MaxQueryTextBytes+1), "app", int64(1), int64(100), int64(0),
		int64(0), int64(0), int64(0), int64(0), int64(0),
		int64(0), int64(0), int64(0), int64(0),
		int64(0), int64(0), int64(0), int64(0),
		int64(0), int64(0), int64(0), int64(0), int64(0),
	)
	mock.ExpectQuery("(?s)FROM performance_schema.events_statements_summary_by_digest.*LIMIT 10000").WillReturnRows(rows)

	cfg := &Config{QueryMetrics: enabledQueryMetricsConfig(250)}
	client := newMySQLClient(cfg)
	scraper := newMySQLScraper(receiver.Settings{}, cfg, client, nil)
	client.db = db
	scraper.statementsQuery = mysqlStatementsQuery(
		scraper.statementCapabilities,
		scraper.cfg.QueryMetrics.CandidateLimit,
		scraper.cfg.QueryMetrics.LookbackTime,
	)
	scraper.statementState[mySQLStatementKey{schemaName: "app", queryID: "AABB"}] = mySQLStatementState{runTime: 50}

	metrics, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	executions := findMySQLMetric(t, metrics, "mysql.stmt.exec_count")
	queryText, ok := executions.Sum().DataPoints().At(0).Attributes().Get("query_text")
	require.True(t, ok)
	require.Len(t, queryText.Str(), querymetrics.MaxQueryTextBytes)

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestConfigRequiresDatabaseForQueryMetrics(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics.Enabled = true
	cfg.ServiceName = "mysql-primary"
	require.ErrorContains(t, cfg.Validate(), "query_metrics requires database")

	cfg.Database = "app"
	require.NoError(t, cfg.Validate())
}

func TestConfigRequiresServiceName(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.ServiceName = " "
	require.ErrorContains(t, cfg.Validate(), "service_name is required")

	cfg.ServiceName = "mysql-primary"
	require.NoError(t, cfg.Validate())
}

func TestQueryMetricsMetadataConfig(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	err := confmap.NewFromStringMap(map[string]any{
		"service_name": "mysql-primary",
		"query_metrics": map[string]any{
			"enabled":         true,
			"limit":           17,
			"candidate_limit": 18,
			"lookback_time":   "45s",
			"explain_plans": map[string]any{
				"enabled":             true,
				"collection_interval": "2h",
			},
			"metrics": map[string]any{
				"mysql.stmt.exec_count": map[string]any{"enabled": false},
			},
		},
	}).Unmarshal(cfg)
	require.NoError(t, err)
	require.Equal(t, "mysql-primary", cfg.ServiceName)
	require.True(t, cfg.QueryMetrics.Enabled)
	require.Equal(t, 17, cfg.QueryMetrics.Limit)
	require.Equal(t, 18, cfg.QueryMetrics.CandidateLimit)
	require.Equal(t, 45*time.Second, cfg.QueryMetrics.LookbackTime)
	require.True(t, cfg.QueryMetrics.ExplainPlans.Enabled)
	require.Equal(t, 2*time.Hour, cfg.QueryMetrics.ExplainPlans.CollectionInterval)
	require.Equal(t, 10*time.Second, cfg.QueryMetrics.ExplainPlans.CollectionTimeout)
	require.False(t, cfg.QueryMetrics.Metrics.MysqlStmtExecCount.Enabled)
	require.True(t, cfg.QueryMetrics.Metrics.MysqlStmtRunTime.Enabled)
}

func enabledQueryMetricsConfig(limit int) QueryMetricsConfig {
	cfg := defaultQueryMetricsConfig()
	cfg.Enabled = true
	cfg.Limit = limit
	return cfg
}

func findMySQLMetric(t *testing.T, metrics pmetric.Metrics, name string) pmetric.Metric {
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
