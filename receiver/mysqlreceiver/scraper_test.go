// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"
	"strings"
	"testing"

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

func TestMySQLDSNUsesReceiverConnection(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = "db.example.com:3306"
	cfg.Username = "querycomment"
	cfg.Password = configopaque.String("p@ss word")
	cfg.Database = "app"
	cfg.TLS.Insecure = true

	scraper := newMySQLScraper(receiver.Settings{}, cfg)
	dsn, err := scraper.mySQLDSN(context.Background())
	require.NoError(t, err)
	parsed, err := mysql.ParseDSN(dsn)
	require.NoError(t, err)
	require.Equal(t, "querycomment", parsed.User)
	require.Equal(t, "p@ss word", parsed.Passwd)
	require.Equal(t, "app", parsed.DBName)
	require.True(t, parsed.ParseTime)
}

func TestMySQLStatementsQueryTemplate(t *testing.T) {
	standard := mysqlStatementsQuery(false, 25)
	require.True(t, strings.HasPrefix(standard, "/* qc-agent */\nSELECT"))
	require.Contains(t, standard, "SUM_SORT_SCAN\nFROM performance_schema.events_statements_summary_by_digest")
	require.NotContains(t, standard, "QUANTILE_95")
	require.Contains(t, standard, "LIMIT 25")

	advanced := mysqlStatementsQuery(true, 25)
	require.True(t, strings.HasPrefix(advanced, "/* qc-agent */\nSELECT"))
	require.Contains(t, advanced, "SUM_SORT_SCAN,\n  ROUND(QUANTILE_95 / 1000000, 3)")
	require.Contains(t, advanced, "MAX_TOTAL_MEMORY\nFROM performance_schema.events_statements_summary_by_digest")
}

func TestMySQLVersionSupportsAdvancedDigest(t *testing.T) {
	for _, test := range []struct {
		version   string
		supported bool
	}{
		{version: "8.0.30", supported: false},
		{version: "8.0.31", supported: true},
		{version: "8.4.0", supported: true},
		{version: "10.11.6-MariaDB", supported: false},
		{version: "unknown", supported: false},
	} {
		t.Run(test.version, func(t *testing.T) {
			require.Equal(t, test.supported, mysqlVersionSupportsAdvancedDigest(test.version))
		})
	}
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
	mock.ExpectQuery("(?s)FROM performance_schema.events_statements_summary_by_digest.*LIMIT 250").WillReturnRows(rows)

	scraper := newMySQLScraper(receiver.Settings{
		BuildInfo: component.BuildInfo{Version: "0.1.1"},
	}, &Config{QueryMetrics: enabledQueryMetricsConfig(250)})
	scraper.db = db
	scraper.version = "8.0.30"
	scraper.advancedDigestColumns = true
	scraper.statementsQuery = mysqlStatementsQuery(scraper.advancedDigestColumns, scraper.cfg.QueryMetrics.Limit)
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

	resourceAttributes := metrics.ResourceMetrics().At(0).Resource().Attributes()
	require.Equal(t, "mysql", resourceAttributes.AsRaw()["db.system"])
	require.Equal(t, "mysql", resourceAttributes.AsRaw()["db.system.name"])
	require.Equal(t, scraper.agentVersion, resourceAttributes.AsRaw()[querymetrics.CollectorVersionAttribute])
	require.Equal(t, "github.com/querycomment/collector", metrics.ResourceMetrics().At(0).ScopeMetrics().At(0).Scope().Name())
}

func TestConfigRequiresDatabaseForQueryMetrics(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics.Enabled = true
	require.ErrorContains(t, cfg.Validate(), "query_metrics requires database")

	cfg.Database = "app"
	require.NoError(t, cfg.Validate())
}

func TestQueryMetricsMetadataConfig(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	err := confmap.NewFromStringMap(map[string]any{
		"query_metrics": map[string]any{
			"enabled": true,
			"limit":   17,
			"metrics": map[string]any{
				"mysql.stmt.exec_count": map[string]any{"enabled": false},
			},
		},
	}).Unmarshal(cfg)
	require.NoError(t, err)
	require.True(t, cfg.QueryMetrics.Enabled)
	require.Equal(t, 17, cfg.QueryMetrics.Limit)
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
