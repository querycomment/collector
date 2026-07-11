// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"database/sql"
	"net/url"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"
)

func TestPostgresDSNUsesReceiverConnection(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = "db.example.com:5432"
	cfg.Username = "querycomment"
	cfg.Password = configopaque.String("p@ss word")
	cfg.Databases = []string{"app"}
	cfg.Insecure = false
	cfg.InsecureSkipVerify = false

	dsn, err := postgresDSN(cfg)
	require.NoError(t, err)
	parsed, err := url.Parse(dsn)
	require.NoError(t, err)
	require.Equal(t, "querycomment", parsed.User.Username())
	password, ok := parsed.User.Password()
	require.True(t, ok)
	require.Equal(t, "p@ss word", password)
	require.Equal(t, "verify-full", parsed.Query().Get("sslmode"))
}

func TestStartBuildsQueryForServerVersion(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	require.NoError(t, err)
	mock.ExpectPing()
	mock.ExpectQuery("SELECT current_setting").WillReturnRows(
		sqlmock.NewRows([]string{"server_version_num"}).AddRow(170000),
	)

	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = "db.example.com:5432"
	cfg.Username = "querycomment"
	cfg.Password = configopaque.String("test")
	cfg.Databases = []string{"app"}
	cfg.Insecure = true
	scraper := newPostgresScraper(receiver.Settings{}, cfg)
	scraper.openDB = func(driver, dsn string) (*sql.DB, error) {
		require.Equal(t, "postgres", driver)
		require.Contains(t, dsn, "db.example.com:5432")
		return db, nil
	}

	require.NoError(t, scraper.start(context.Background(), nil))
	require.Contains(t, scraper.statementsQuery, "pgss.shared_blk_read_time")
	require.True(t, scraper.walStats)
	mock.ExpectClose()
	require.NoError(t, scraper.shutdown(context.Background()))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestScrapePostgresStatements(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	rows := sqlmock.NewRows([]string{
		"query_id", "query_text", "database_name", "role_name", "calls",
		"total_exec_time", "mean_exec_time", "min_exec_time", "max_exec_time", "stddev_exec_time",
		"rows", "shared_blks_hit", "shared_blks_read", "shared_blks_dirtied", "shared_blks_written",
		"temp_blks_read", "temp_blks_written", "wal_records", "wal_bytes", "blk_read_time", "blk_write_time",
	}).AddRow(
		"123", "SELECT * FROM users WHERE id = $1", "app", "web", int64(5),
		100.0, 20.0, 10.0, 30.0, 3.0,
		int64(50), int64(100), int64(10), int64(2), int64(3),
		int64(4), int64(5), int64(6), int64(700), 8.0, 9.0,
	)
	mock.ExpectQuery("(?s)FROM pg_stat_statements.*LIMIT \\$1").WithArgs(250).WillReturnRows(rows)

	scraper := newPostgresScraper(receiver.Settings{}, &Config{QueryMetrics: enabledQueryMetricsConfig(250)})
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
	require.Equal(t, "SELECT * FROM users WHERE id = $1", queryText.Str())

	totalTime := findPostgresMetric(t, metrics, "postgresql.stmt.total_exec_time")
	require.Equal(t, "ms", totalTime.Unit())
	require.Equal(t, pmetric.NumberDataPointValueTypeDouble, totalTime.Sum().DataPoints().At(0).ValueType())

	resourceAttributes := metrics.ResourceMetrics().At(0).Resource().Attributes()
	require.Equal(t, "postgresql", resourceAttributes.AsRaw()["db.system"])
	require.Equal(t, "postgresql", resourceAttributes.AsRaw()["db.system.name"])
	require.Equal(t, "github.com/querycomment/collector", metrics.ResourceMetrics().At(0).ScopeMetrics().At(0).Scope().Name())
}

func TestScrapePostgres12SkipsWalStats(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	rows := sqlmock.NewRows([]string{
		"query_id", "query_text", "database_name", "role_name", "calls",
		"total_time", "mean_time", "min_time", "max_time", "stddev_time",
		"rows", "shared_blks_hit", "shared_blks_read", "shared_blks_dirtied", "shared_blks_written",
		"temp_blks_read", "temp_blks_written", "blk_read_time", "blk_write_time",
	}).AddRow(
		"123", "SELECT * FROM users WHERE id = $1", "app", "web", int64(5),
		100.0, 20.0, 10.0, 30.0, 3.0,
		int64(50), int64(100), int64(10), int64(2), int64(3),
		int64(4), int64(5), 8.0, 9.0,
	)
	mock.ExpectQuery("(?s)FROM pg_stat_statements.*LIMIT \\$1").WithArgs(250).WillReturnRows(rows)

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
}

func TestPostgres17UsesRenamedIOColumns(t *testing.T) {
	query := postgresStatementsQuery(170000)
	require.Contains(t, query, "pgss.shared_blk_read_time")
	require.Contains(t, query, "pgss.shared_blk_write_time")
	require.NotContains(t, query, "pgss.blk_read_time")
}

func TestPostgres12UsesLegacyTimingColumns(t *testing.T) {
	query := postgresStatementsQuery(120000)
	require.Contains(t, query, "pgss.total_time")
	require.Contains(t, query, "pgss.mean_time")
	require.NotContains(t, query, "pgss.total_exec_time")
	require.NotContains(t, query, "pgss.wal_records")
	require.NotContains(t, query, "pgss.wal_bytes")
	require.NotContains(t, query, "0::bigint")
	require.NotContains(t, query, "0::numeric")
}

func TestConfigRequiresOneDatabaseForQueryMetrics(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Username = "querycomment"
	cfg.Password = "test"
	cfg.QueryMetrics.Enabled = true
	require.ErrorContains(t, cfg.Validate(), "exactly one database")

	cfg.Databases = []string{"app"}
	require.NoError(t, cfg.Validate())
}

func TestQueryMetricsMetadataConfig(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	err := confmap.NewFromStringMap(map[string]any{
		"query_metrics": map[string]any{
			"enabled": true,
			"limit":   17,
			"metrics": map[string]any{
				"postgresql.stmt.calls": map[string]any{"enabled": false},
			},
		},
	}).Unmarshal(cfg)
	require.NoError(t, err)
	require.True(t, cfg.QueryMetrics.Enabled)
	require.Equal(t, 17, cfg.QueryMetrics.Limit)
	require.False(t, cfg.QueryMetrics.Metrics.PostgresqlStmtCalls.Enabled)
	require.True(t, cfg.QueryMetrics.Metrics.PostgresqlStmtRows.Enabled)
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
