// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"database/sql"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"

	"github.com/querycomment/collector/internal/querymetrics"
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
	mock.ExpectQuery(`/\* qc-agent \*/ SELECT current_setting`).WillReturnRows(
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
		"query_id", "database_id", "user_id", "query_text", "database_name", "role_name", "calls",
		"total_exec_time", "mean_exec_time", "min_exec_time", "max_exec_time", "stddev_exec_time",
		"rows", "shared_blks_hit", "shared_blks_read", "shared_blks_dirtied", "shared_blks_written",
		"temp_blks_read", "temp_blks_written", "wal_records", "wal_bytes", "blk_read_time", "blk_write_time",
	}).AddRow(
		"123", int64(1), int64(2), "SELECT * FROM users WHERE id = $1", "app", "web", int64(5),
		100.0, 20.0, 10.0, 30.0, 3.0,
		int64(50), int64(100), int64(10), int64(2), int64(3),
		int64(4), int64(5), int64(6), int64(700), 8.0, 9.0,
	)
	mock.ExpectQuery("(?s)FROM pg_stat_statements").WillReturnRows(rows)

	scraper := newPostgresScraper(receiver.Settings{
		BuildInfo: component.BuildInfo{Version: "0.1.1"},
	}, &Config{ServiceName: "postgres-primary", QueryMetrics: enabledQueryMetricsConfig(250)})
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

	require.Equal(t, "github.com/querycomment/collector", metrics.ResourceMetrics().At(0).ScopeMetrics().At(0).Scope().Name())
}

func TestScrapePostgres12SkipsWalStats(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	rows := sqlmock.NewRows([]string{
		"query_id", "database_id", "user_id", "query_text", "database_name", "role_name", "calls",
		"total_time", "mean_time", "min_time", "max_time", "stddev_time",
		"rows", "shared_blks_hit", "shared_blks_read", "shared_blks_dirtied", "shared_blks_written",
		"temp_blks_read", "temp_blks_written", "blk_read_time", "blk_write_time",
	}).AddRow(
		"123", int64(1), int64(2), "SELECT * FROM users WHERE id = $1", "app", "web", int64(5),
		100.0, 20.0, 10.0, 30.0, 3.0,
		int64(50), int64(100), int64(10), int64(2), int64(3),
		int64(4), int64(5), 8.0, 9.0,
	)
	mock.ExpectQuery("(?s)FROM pg_stat_statements").WillReturnRows(rows)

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

func TestPostgresQueryFetchesAllCandidates(t *testing.T) {
	query := postgresStatementsQuery(160000)
	require.True(t, strings.HasPrefix(query, "/* qc-agent */\nSELECT"))
	require.NotContains(t, query, "LIMIT")
	require.NotContains(t, query, "ORDER BY")
	require.Contains(t, query, "pgss.dbid::bigint")
	require.Contains(t, query, "pgss.userid::bigint")
}

func TestNormalizePostgresStatement(t *testing.T) {
	scraper := newPostgresScraper(receiver.Settings{}, &Config{})

	got, ok := scraper.normalize("SELECT * FROM users WHERE email = 'secret@example.com' AND id = 42")

	require.True(t, ok)
	require.NotContains(t, got, "secret@example.com")
	require.NotContains(t, got, "42")
	require.Contains(t, got, "users")
	require.Contains(t, got, "?")
}

func TestRankByTotalTimeDelta(t *testing.T) {
	scraper := newPostgresScraper(receiver.Settings{}, &Config{QueryMetrics: enabledQueryMetricsConfig(1)})
	now := time.Now()
	first := []postgresStatementRow{
		postgresStatement("old-heavy", 1, 1_000),
		postgresStatement("new-work", 2, 100),
	}
	selected := scraper.topStatementsByTotalTimeDelta(first, now)
	require.Len(t, selected, 1)
	require.Equal(t, "old-heavy", selected[0].postgresQueryId)

	second := []postgresStatementRow{
		postgresStatement("old-heavy", 1, 1_001),
		postgresStatement("new-work", 2, 150),
	}
	selected = scraper.topStatementsByTotalTimeDelta(second, now.Add(time.Minute))
	require.Len(t, selected, 1)
	require.Equal(t, "new-work", selected[0].postgresQueryId)

	unchanged := []postgresStatementRow{
		postgresStatement("old-heavy", 1, 1_001),
		postgresStatement("new-work", 2, 150),
	}
	require.Empty(t, scraper.topStatementsByTotalTimeDelta(unchanged, now.Add(90*time.Second)))

	reset := []postgresStatementRow{postgresStatement("new-work", 2, 20)}
	selected = scraper.topStatementsByTotalTimeDelta(reset, now.Add(2*time.Minute))
	require.Len(t, selected, 1)
	require.Equal(t, float64(20), selected[0].totalTimeDelta)
}

func postgresStatement(queryID string, userID int64, totalTime float64) postgresStatementRow {
	return postgresStatementRow{
		postgresQueryId: queryID, databaseID: 1, userID: userID, totalTime: totalTime,
	}
}

func TestConfigRequiresOneDatabaseForQueryMetrics(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Username = "querycomment"
	cfg.Password = "test"
	cfg.ServiceName = "postgres-primary"
	cfg.QueryMetrics.Enabled = true
	require.ErrorContains(t, cfg.Validate(), "exactly one database")

	cfg.Databases = []string{"app"}
	require.NoError(t, cfg.Validate())
}

func TestConfigRequiresServiceName(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Username = "querycomment"
	cfg.Password = "test"
	cfg.Databases = []string{"app"}
	cfg.ServiceName = " "
	require.ErrorContains(t, cfg.Validate(), "service_name is required")

	cfg.ServiceName = "postgres-primary"
	require.NoError(t, cfg.Validate())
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
