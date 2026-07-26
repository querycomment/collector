// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"regexp"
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

func TestPostgresStatementsQueryUsesVersionSpecificColumns(t *testing.T) {
	tests := []struct {
		name       string
		version    int
		contains   []string
		notContain []string
	}{
		{
			name:       "PostgreSQL 12",
			version:    120000,
			contains:   []string{"pgss.total_time", "pgss.blk_read_time", "pg_stat_statements(false)"},
			notContain: []string{"pgss.total_exec_time", "pgss.wal_records", "\n  pgss.query,"},
		},
		{
			name:       "PostgreSQL 13 through 16",
			version:    160000,
			contains:   []string{"pgss.total_exec_time", "pgss.blk_read_time", "pgss.wal_records"},
			notContain: []string{"pgss.total_time", "pgss.shared_blk_read_time", "\n  pgss.query,"},
		},
		{
			name:       "PostgreSQL 17 and later",
			version:    180000,
			contains:   []string{"pgss.total_exec_time", "pgss.shared_blk_read_time", "pgss.wal_records"},
			notContain: []string{"pgss.total_time", "pgss.blk_read_time", "\n  pgss.query,"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			capabilities := postgresStatementCapabilitiesForServerVersion(test.version)
			query := postgresStatementsQuery(capabilities)
			require.True(t, strings.HasPrefix(query, "/* qc-agent */\nSELECT"))
			require.NotContains(t, query, "LIMIT")
			require.NotContains(t, query, "ORDER BY")
			for _, value := range test.contains {
				require.Contains(t, query, value)
			}
			for _, value := range test.notContain {
				require.NotContains(t, query, value)
			}
		})
	}
}

func TestSelectPostgresStatementsSeedsThenRanksPositiveDelta(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.Limit = 2
	scraper := newPostgresScraper(receiver.Settings{}, cfg, newPostgresClient(cfg), nil)

	first := []postgresStatementRow{
		postgresStatement("old-heavy", 1, 1_000),
		postgresStatement("new-work", 2, 100),
		postgresStatement("reset", 3, 50),
	}
	require.Empty(t, scraper.selectStatementRows(first))
	require.Len(t, scraper.state, 3)

	second := []postgresStatementRow{
		postgresStatement("old-heavy", 1, 1_001),
		postgresStatement("new-work", 2, 150),
		postgresStatement("reset", 3, 20),
	}
	selected := scraper.selectStatementRows(second)
	require.Len(t, selected, 2)
	require.Equal(t, "new-work", selected[0].postgresQueryID)
	require.Equal(t, float64(50), selected[0].totalTimeDelta)
	require.Equal(t, "old-heavy", selected[1].postgresQueryID)

	require.Empty(t, scraper.selectStatementRows(second))
	require.Len(t, scraper.state, 3)

	afterReset := []postgresStatementRow{
		postgresStatement("old-heavy", 1, 1_001),
		postgresStatement("new-work", 2, 150),
		postgresStatement("reset", 3, 25),
	}
	selected = scraper.selectStatementRows(afterReset)
	require.Len(t, selected, 1)
	require.Equal(t, "reset", selected[0].postgresQueryID)
	require.Equal(t, float64(5), selected[0].totalTimeDelta)
}

func TestSelectPostgresStatementsIncludesEqualDeltas(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.Limit = 2
	scraper := newPostgresScraper(receiver.Settings{}, cfg, newPostgresClient(cfg), nil)
	scraper.selectStatementRows([]postgresStatementRow{
		postgresStatement("b", 1, 10),
		postgresStatement("a", 1, 10),
	})

	selected := scraper.selectStatementRows([]postgresStatementRow{
		postgresStatement("b", 1, 20),
		postgresStatement("a", 1, 20),
	})

	require.Len(t, selected, 2)
	require.ElementsMatch(t, []string{"a", "b"}, []string{
		selected[0].postgresQueryID,
		selected[1].postgresQueryID,
	})
}

func TestScrapePostgresStatementsUsesTwoStageCollection(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	cfg := createDefaultConfig().(*Config)
	cfg.ServiceName = "postgres-primary"
	cfg.QueryMetrics = enabledQueryMetricsConfig(1)
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	client := newPostgresClient(cfg)
	client.db = db
	client.serverVersion = 160000
	client.databaseID = 1
	client.databaseName = "app"
	store := querymetrics.NewSnapshotStore[postgresStatementRow]()
	scraper := newPostgresScraper(receiver.Settings{
		BuildInfo: component.BuildInfo{Version: "0.1.1"},
	}, cfg, client, store)
	require.NoError(t, scraper.start(context.Background(), nil))

	mock.ExpectQuery("(?s)FROM pg_stat_statements\\(false\\)").WillReturnRows(
		postgresCounterRows(true).
			AddRow("123", int64(1), int64(2), "app", "web", int64(4),
				80.0, 20.0, 10.0, 30.0, 3.0,
				int64(40), int64(90), int64(9), int64(2), int64(3),
				int64(4), int64(5), int64(6), int64(700), 8.0, 9.0),
	)
	first, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	require.Equal(t, 0, first.MetricCount())
	require.Empty(t, store.Load().Rows)

	mock.ExpectQuery(regexp.QuoteMeta(scraper.statementsQuery)).WillReturnRows(
		postgresCounterRows(true).
			AddRow("123", int64(1), int64(2), "app", "web", int64(5),
				100.0, 20.0, 10.0, 30.0, 3.0,
				int64(50), int64(100), int64(10), int64(2), int64(3),
				int64(4), int64(5), int64(6), int64(700), 8.0, 9.0),
	)
	mock.ExpectQuery(regexp.QuoteMeta(postgresQueryTextLookup)).
		WithArgs(sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg()).
		WillReturnRows(sqlmock.NewRows([]string{"query_id", "database_id", "user_id", "query"}).
			AddRow("123", int64(1), int64(2), "SELECT * FROM users WHERE email = 'secret@example.com' AND id = $1"))

	metrics, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())

	calls := findPostgresMetric(t, metrics, "postgresql.stmt.calls")
	require.Equal(t, pmetric.MetricTypeSum, calls.Type())
	require.True(t, calls.Sum().IsMonotonic())
	require.Equal(t, pmetric.AggregationTemporalityCumulative, calls.Sum().AggregationTemporality())
	point := calls.Sum().DataPoints().At(0)
	require.Equal(t, int64(5), point.IntValue())
	require.NotZero(t, point.Timestamp())
	queryText, ok := point.Attributes().Get("query_text")
	require.True(t, ok)
	require.NotContains(t, queryText.Str(), "secret@example.com")
	queryID, ok := point.Attributes().Get("query_id")
	require.True(t, ok)
	require.Equal(t, querymetrics.SQLSignature(queryText.Str()), queryID.Str())
	require.NotEqual(t, "123", queryID.Str())

	snapshot := store.Load()
	require.Len(t, snapshot.Rows, 1)
	require.NotZero(t, snapshot.CollectedAt)
	require.Equal(t, "123", snapshot.Rows[0].postgresQueryID)
	require.Equal(t, float64(20), snapshot.Rows[0].totalTimeDelta)
	require.Contains(t, snapshot.Rows[0].rawQueryText, "secret@example.com")
	require.Equal(t, queryID.Str(), snapshot.Rows[0].queryID)

	mock.ExpectQuery(regexp.QuoteMeta(scraper.statementsQuery)).WillReturnRows(
		postgresCounterRows(true).
			AddRow("123", int64(1), int64(2), "app", "web", int64(5),
				100.0, 20.0, 10.0, 30.0, 3.0,
				int64(50), int64(100), int64(10), int64(2), int64(3),
				int64(4), int64(5), int64(6), int64(700), 8.0, 9.0),
	)
	idleMetrics, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	require.Zero(t, idleMetrics.MetricCount())
	require.Empty(t, store.Load().Rows)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBuildPostgresMetricsSkipsMissingAndPrivilegedQueryText(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics = enabledQueryMetricsConfig(2)
	scraper := newPostgresScraper(receiver.Settings{}, cfg, newPostgresClient(cfg), nil)
	rows := []postgresStatementRow{
		postgresStatement("missing", 1, 10),
		postgresStatement("privileged", 2, 20),
	}
	texts := map[postgresStatementKey]string{
		rows[1].key(): "<insufficient privilege>",
	}

	metrics, prepared := scraper.buildStatementMetrics(rows, texts, time.Unix(1, 0))
	require.Equal(t, 0, metrics.MetricCount())
	require.Empty(t, prepared)
}

func TestBuildPostgresMetricsDoesNotPublishOversizedRawQuery(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics = enabledQueryMetricsConfig(1)
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	scraper := newPostgresScraper(
		receiver.Settings{},
		cfg,
		newPostgresClient(cfg),
		querymetrics.NewSnapshotStore[postgresStatementRow](),
	)
	row := postgresStatement("oversized", 1, 10)
	rawQuery := "SELECT '" + strings.Repeat("x", querymetrics.MaxQueryTextBytes) + "'"

	metrics, prepared := scraper.buildStatementMetrics(
		[]postgresStatementRow{row},
		map[postgresStatementKey]string{row.key(): rawQuery},
		time.Unix(1, 0),
	)

	require.NotZero(t, metrics.MetricCount())
	require.Len(t, prepared, 1)
	require.Empty(t, prepared[0].rawQueryText)
}

func TestReadPostgres12StatementRowsOmitsWALColumns(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics = enabledQueryMetricsConfig(1)
	client := newPostgresClient(cfg)
	client.db = db
	scraper := newPostgresScraper(receiver.Settings{}, cfg, client, nil)
	scraper.statementCapabilities = postgresStatementCapabilitiesForServerVersion(120000)
	scraper.statementsQuery = postgresStatementsQuery(scraper.statementCapabilities)
	mock.ExpectQuery(regexp.QuoteMeta(scraper.statementsQuery)).WillReturnRows(
		postgresCounterRows(false).
			AddRow("123", int64(1), int64(2), "app", "web", int64(5),
				100.0, 20.0, 10.0, 30.0, 3.0,
				int64(50), int64(100), int64(10), int64(2), int64(3),
				int64(4), int64(5), 8.0, 9.0),
	)

	rows, err := scraper.readStatementRows(context.Background())

	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, int64(0), rows[0].walRecords)
	require.Equal(t, 8.0, rows[0].readTime)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestNormalizePostgresStatement(t *testing.T) {
	scraper := newPostgresScraper(receiver.Settings{}, &Config{}, nil, nil)

	got, ok := scraper.normalize("SELECT * FROM users WHERE email = 'secret@example.com' AND id = 42")

	require.True(t, ok)
	require.NotContains(t, got, "secret@example.com")
	require.NotContains(t, got, "42")
	require.Contains(t, got, "users")
	require.Contains(t, got, "?")
}

func TestPostgresConfigValidation(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Username = "querycomment"
	cfg.Password = "test"
	cfg.ServiceName = "postgres-primary"
	cfg.QueryMetrics.Enabled = true
	require.ErrorContains(t, cfg.Validate(), "exactly one database")

	cfg.Databases = []string{"app"}
	require.NoError(t, cfg.Validate())

	cfg.ServiceName = " "
	require.ErrorContains(t, cfg.Validate(), "service_name is required")

	cfg.ServiceName = "postgres-primary"
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	cfg.QueryMetrics.ExplainPlans.MaxPerInterval = 0
	require.ErrorContains(t, cfg.Validate(), "max_per_interval")
}

func postgresCounterRows(wal bool) *sqlmock.Rows {
	columns := []string{
		"query_id", "database_id", "user_id", "database_name", "role_name", "calls",
		"total_exec_time", "mean_exec_time", "min_exec_time", "max_exec_time", "stddev_exec_time",
		"rows", "shared_blks_hit", "shared_blks_read", "shared_blks_dirtied", "shared_blks_written",
		"temp_blks_read", "temp_blks_written",
	}
	if wal {
		columns = append(columns, "wal_records", "wal_bytes")
	}
	columns = append(columns, "blk_read_time", "blk_write_time")
	return sqlmock.NewRows(columns)
}

func postgresStatement(queryID string, userID int64, totalTime float64) postgresStatementRow {
	return postgresStatementRow{
		postgresQueryID: queryID,
		databaseID:      1,
		userID:          userID,
		totalTime:       totalTime,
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
	for i := 0; i < metrics.ResourceMetrics().Len(); i++ {
		scopeMetrics := metrics.ResourceMetrics().At(i).ScopeMetrics()
		for j := 0; j < scopeMetrics.Len(); j++ {
			all := scopeMetrics.At(j).Metrics()
			for k := 0; k < all.Len(); k++ {
				if all.At(k).Name() == name {
					return all.At(k)
				}
			}
		}
	}
	t.Fatalf("metric %q not found", name)
	return pmetric.Metric{}
}
