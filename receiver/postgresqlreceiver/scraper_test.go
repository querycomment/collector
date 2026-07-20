// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"database/sql/driver"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"

	"github.com/querycomment/collector/internal/querymetrics"
)

func TestScrapePostgresStatements(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	rows := sqlmock.NewRows([]string{
		"query_id", "database_id", "user_id", "database_name", "role_name", "calls",
		"total_exec_time", "mean_exec_time", "min_exec_time", "max_exec_time", "stddev_exec_time",
		"total_plan_time", "mean_plan_time", "min_plan_time", "max_plan_time", "stddev_plan_time",
		"rows", "shared_blks_hit", "shared_blks_read", "shared_blks_dirtied", "shared_blks_written",
		"local_blks_hit", "local_blks_read", "local_blks_dirtied", "local_blks_written",
		"temp_blks_read", "temp_blks_written", "wal_records", "wal_fpi", "wal_bytes", "blk_read_time", "blk_write_time",
	}).AddRow(
		"123", int64(1), int64(2), "app", "web", int64(5),
		100.0, 20.0, 10.0, 30.0, 3.0,
		15.0, 3.0, 1.0, 5.0, 0.5,
		int64(50), int64(100), int64(10), int64(2), int64(3),
		int64(11), int64(12), int64(13), int64(14),
		int64(4), int64(5), int64(6), int64(7), int64(700), 8.0, 9.0,
	)
	mock.ExpectQuery("(?s)FROM pg_stat_statements").WillReturnRows(rows)
	mock.ExpectQuery("(?s)WITH selected.*FROM pg_stat_statements").WillReturnRows(
		postgresQueryTextRows("SELECT * FROM users WHERE id = $1"),
	)

	scraper := newPostgresScraper(receiver.Settings{
		BuildInfo: component.BuildInfo{Version: "0.1.1"},
	}, &Config{QueryMetrics: enabledQueryMetricsConfig(250)})
	scraper.db = db
	scraper.applyServerVersion(160000)
	metrics, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())

	calls := findPostgresMetric(t, metrics, "postgresql.stmt.calls")
	require.Equal(t, pmetric.MetricTypeSum, calls.Type())
	require.Empty(t, calls.Unit())
	require.True(t, calls.Sum().IsMonotonic())
	require.Equal(t, pmetric.AggregationTemporalityCumulative, calls.Sum().AggregationTemporality())
	point := calls.Sum().DataPoints().At(0)
	require.Equal(t, pmetric.NumberDataPointValueTypeInt, point.ValueType())
	require.Equal(t, int64(5), point.IntValue())
	require.NotZero(t, point.Timestamp())
	require.NotZero(t, point.StartTimestamp())
	require.LessOrEqual(t, point.StartTimestamp(), point.Timestamp())
	queryText, ok := point.Attributes().Get("query_text")
	require.True(t, ok)
	queryID, ok := point.Attributes().Get("query_id")
	require.True(t, ok)
	require.Equal(t, querymetrics.SQLSignature(queryText.Str()), queryID.Str())
	require.NotEqual(t, "123", queryID.Str())

	totalTime := findPostgresMetric(t, metrics, "postgresql.stmt.total_exec_time")
	require.Equal(t, "ms", totalTime.Unit())
	require.Equal(t, pmetric.NumberDataPointValueTypeDouble, totalTime.Sum().DataPoints().At(0).ValueType())
	require.Equal(t, float64(15), findPostgresMetric(t, metrics, "postgresql.stmt.total_plan_time").Sum().DataPoints().At(0).DoubleValue())
	require.Equal(t, int64(11), findPostgresMetric(t, metrics, "postgresql.stmt.local_blks_hit").Sum().DataPoints().At(0).IntValue())
	require.Equal(t, int64(7), findPostgresMetric(t, metrics, "postgresql.stmt.wal_fpi").Sum().DataPoints().At(0).IntValue())

	resourceAttributes := metrics.ResourceMetrics().At(0).Resource().Attributes()
	require.Equal(t, "postgresql", resourceAttributes.AsRaw()["db.system"])
	require.Equal(t, "postgresql", resourceAttributes.AsRaw()["db.system.name"])
	require.Equal(t, scraper.agentVersion, resourceAttributes.AsRaw()["qc_agent_version"])
	require.Equal(t, "github.com/querycomment/collector", metrics.ResourceMetrics().At(0).ScopeMetrics().At(0).Scope().Name())
}

func TestScrapePostgres12SkipsWalStats(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	rows := sqlmock.NewRows([]string{
		"query_id", "database_id", "user_id", "database_name", "role_name", "calls",
		"total_time", "mean_time", "min_time", "max_time", "stddev_time",
		"rows", "shared_blks_hit", "shared_blks_read", "shared_blks_dirtied", "shared_blks_written",
		"local_blks_hit", "local_blks_read", "local_blks_dirtied", "local_blks_written",
		"temp_blks_read", "temp_blks_written", "blk_read_time", "blk_write_time",
	}).AddRow(
		"123", int64(1), int64(2), "app", "web", int64(5),
		100.0, 20.0, 10.0, 30.0, 3.0,
		int64(50), int64(100), int64(10), int64(2), int64(3),
		int64(11), int64(12), int64(13), int64(14),
		int64(4), int64(5), 8.0, 9.0,
	)
	mock.ExpectQuery("(?s)FROM pg_stat_statements").WillReturnRows(rows)
	mock.ExpectQuery("(?s)WITH selected.*FROM pg_stat_statements").WillReturnRows(
		postgresQueryTextRows("SELECT * FROM users WHERE id = $1"),
	)

	scraper := newPostgresScraper(receiver.Settings{}, &Config{QueryMetrics: enabledQueryMetricsConfig(250)})
	scraper.db = db
	scraper.applyServerVersion(120000)
	metrics, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())

	_ = findPostgresMetric(t, metrics, "postgresql.stmt.calls")
	require.False(t, hasPostgresMetric(metrics, "postgresql.stmt.wal_records"))
	require.False(t, hasPostgresMetric(metrics, "postgresql.stmt.wal_bytes"))
	require.False(t, hasPostgresMetric(metrics, "postgresql.stmt.wal_fpi"))
	require.False(t, hasPostgresMetric(metrics, "postgresql.stmt.total_plan_time"))
	require.True(t, hasPostgresMetric(metrics, "postgresql.stmt.local_blks_hit"))
}

func TestScrapePostgresOversizedTextPreservesNativeIdentityWithoutText(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	mock.ExpectQuery("(?s)FROM pg_stat_statements").WillReturnRows(
		postgresStatementRows().AddRow(postgresStatementValues(1, 100)...),
	)
	mock.ExpectQuery("(?s)WITH selected.*FROM pg_stat_statements").WillReturnRows(
		postgresOversizedQueryTextRows(),
	)

	scraper := newPostgresScraper(receiver.Settings{}, &Config{QueryMetrics: enabledQueryMetricsConfig(1)})
	scraper.db = db
	scraper.applyServerVersion(160000)
	metrics, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	point := findPostgresMetric(t, metrics, "postgresql.stmt.calls").Sum().DataPoints().At(0)
	require.Empty(t, point.Attributes().AsRaw()["query_text"])
	require.Equal(t,
		querymetrics.SQLSignature("postgresql-native\x00123\x001\x002"),
		point.Attributes().AsRaw()["query_id"],
	)
	cached, ok := scraper.queryTextCache.Get("123\x001\x002")
	require.True(t, ok)
	require.Empty(t, cached)

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func postgresStatementRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{
		"query_id", "database_id", "user_id", "database_name", "role_name", "calls",
		"total_exec_time", "mean_exec_time", "min_exec_time", "max_exec_time", "stddev_exec_time",
		"total_plan_time", "mean_plan_time", "min_plan_time", "max_plan_time", "stddev_plan_time",
		"rows", "shared_blks_hit", "shared_blks_read", "shared_blks_dirtied", "shared_blks_written",
		"local_blks_hit", "local_blks_read", "local_blks_dirtied", "local_blks_written",
		"temp_blks_read", "temp_blks_written", "wal_records", "wal_fpi", "wal_bytes", "blk_read_time", "blk_write_time",
	})
}

func postgresQueryTextRows(query string) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"query_id", "database_id", "user_id", "query_text", "query_text_oversized"}).
		AddRow("123", int64(1), int64(2), query, false)
}

func postgresOversizedQueryTextRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"query_id", "database_id", "user_id", "query_text", "query_text_oversized"}).
		AddRow("123", int64(1), int64(2), nil, true)
}

func postgresStatementValues(calls int64, totalTime float64) []driver.Value {
	return []driver.Value{
		"123", int64(1), int64(2), "app", "web", calls,
		totalTime, totalTime / float64(calls), 10.0, 30.0, 3.0,
		15.0, 3.0, 1.0, 5.0, 0.5,
		int64(50), int64(100), int64(10), int64(2), int64(3),
		int64(11), int64(12), int64(13), int64(14),
		int64(4), int64(5), int64(6), int64(7), int64(700), 8.0, 9.0,
	}
}

func postgresStatement(queryID string, userID int64, totalTime float64) postgresStatementRow {
	return postgresStatementRow{
		postgresQueryID: queryID, databaseID: 1, userID: userID, totalTime: totalTime,
	}
}

func enabledQueryMetricsConfig(limit int) QueryMetricsConfig {
	cfg := defaultQueryMetricsConfig()
	cfg.Enabled = true
	cfg.Limit = limit
	return cfg
}

func findPostgresMetric(t *testing.T, metrics pmetric.Metrics, name string) pmetric.Metric {
	t.Helper()
	if metric, ok := lookupPostgresMetric(metrics, name); ok {
		return metric
	}
	t.Fatalf("metric %q not found", name)
	return pmetric.Metric{}
}

func hasPostgresMetric(metrics pmetric.Metrics, name string) bool {
	_, ok := lookupPostgresMetric(metrics, name)
	return ok
}

func lookupPostgresMetric(metrics pmetric.Metrics, name string) (pmetric.Metric, bool) {
	all := metrics.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics()
	for i := 0; i < all.Len(); i++ {
		if all.At(i).Name() == name {
			return all.At(i), true
		}
	}
	return pmetric.Metric{}, false
}
