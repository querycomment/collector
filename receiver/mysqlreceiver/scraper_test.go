// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"
	"database/sql/driver"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"
)

func TestScrapeMySQLStatementsUsesCachedQueryShape(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	rows := sqlmock.NewRows([]string{
		"query_id", "query_text", "query_text_oversized", "schema_name", "first_seen", "exec_count", "run_time", "lock_time",
		"rows_examined", "rows_sent", "rows_affected", "errors", "warnings",
		"tmp_disk_tables", "tmp_tables", "sort_merge_passes", "sort_rows",
		"no_index_used", "no_good_index_used", "select_full_join", "select_full_range_join",
		"select_range", "select_range_check", "select_scan", "sort_range", "sort_scan",
		"p95", "p99", "max_total_memory",
	}).AddRow(
		"AABB", "SELECT * FROM `users` WHERE `id` = ?", false, "app", time.Unix(50, 0), int64(5), int64(100), int64(10),
		int64(50), int64(20), int64(2), int64(1), int64(3),
		int64(4), int64(5), int64(6), int64(7),
		int64(8), int64(9), int64(10), int64(11),
		int64(12), int64(13), int64(14), int64(15), int64(16),
		20.5, 30.5, int64(4096),
	)
	mock.ExpectQuery("(?s)FROM performance_schema.events_statements_summary_by_digest.*LIMIT 10000").WillReturnRows(rows)

	scraper := newMySQLScraper(receiver.Settings{
		BuildInfo: component.BuildInfo{Version: "0.1.1"},
	}, &Config{QueryMetrics: enabledQueryMetricsConfig(250)})
	scraper.db = db
	scraper.version = "8.0.30"
	scraper.statementCapabilities.advancedDigestColumns = true
	scraper.statementsQuery = mysqlStatementsQuery(
		scraper.statementCapabilities,
		scraper.cfg.QueryMetrics.CandidateLimit,
	)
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
	require.Equal(t, scraper.agentVersion, resourceAttributes.AsRaw()["qc_agent_version"])
	require.Equal(t, "github.com/querycomment/collector", metrics.ResourceMetrics().At(0).ScopeMetrics().At(0).Scope().Name())
}

func TestScrapeMySQLOversizedTextPreservesNativeIdentityWithoutText(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	values := mysqlStatementValues(time.Unix(50, 0), 1, 100, "")
	values[1] = ""
	values[2] = true
	mock.ExpectQuery("(?s)FROM performance_schema.events_statements_summary_by_digest.*LIMIT 10000").
		WillReturnRows(mysqlStatementRows(false).AddRow(values...))

	scraper := newMySQLScraper(receiver.Settings{}, &Config{QueryMetrics: enabledQueryMetricsConfig(1)})
	scraper.db = db
	scraper.statementsQuery = mysqlStatementsQuery(mysqlStatementCapabilities{}, scraper.cfg.QueryMetrics.CandidateLimit)
	metrics, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	point := findMySQLMetric(t, metrics, "mysql.stmt.exec_count").Sum().DataPoints().At(0)
	require.Equal(t, "AABB", point.Attributes().AsRaw()["query_id"])
	require.Empty(t, point.Attributes().AsRaw()["query_text"])

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func mysqlStatementRows(querySampleTextColumn bool) *sqlmock.Rows {
	columns := []string{
		"query_id", "query_text", "query_text_oversized", "schema_name", "first_seen", "exec_count", "run_time", "lock_time",
		"rows_examined", "rows_sent", "rows_affected", "errors", "warnings",
		"tmp_disk_tables", "tmp_tables", "sort_merge_passes", "sort_rows",
		"no_index_used", "no_good_index_used", "select_full_join", "select_full_range_join",
		"select_range", "select_range_check", "select_scan", "sort_range", "sort_scan",
	}
	if querySampleTextColumn {
		columns = append(columns, "query_sample_text", "query_sample_text_oversized")
	}
	return sqlmock.NewRows(columns)
}

func mysqlStatementValues(firstSeen time.Time, executions, runTime int64, sample string) []driver.Value {
	values := []driver.Value{
		"AABB", "SELECT * FROM users WHERE id = ?", false, "app", firstSeen, executions, runTime, int64(0),
		int64(0), int64(0), int64(0), int64(0), int64(0),
		int64(0), int64(0), int64(0), int64(0),
		int64(0), int64(0), int64(0), int64(0),
		int64(0), int64(0), int64(0), int64(0), int64(0),
	}
	if sample != "" {
		values = append(values, sample, false)
	}
	return values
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
