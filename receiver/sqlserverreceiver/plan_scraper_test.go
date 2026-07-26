// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"database/sql"
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/receiver"

	"github.com/querycomment/collector/internal/querymetrics"
)

const sqlServerRawTestPlan = `<ShowPlanXML><StmtSimple StatementText="SELECT * FROM users WHERE password = 'secret-value'" Table="[users]" /></ShowPlanXML>`

func TestSQLServerPlanScraperCollectsUncachedPlansInSnapshotOrder(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	cfg := sqlServerPlanTestConfig()
	cfg.QueryMetrics.ExplainPlans.MaxPerInterval = 2
	store := querymetrics.NewSnapshotStore[sqlServerStatementRow]()
	rows := []sqlServerStatementRow{
		sqlServerPlanTestRow("high", 300),
		sqlServerPlanTestRow("medium", 200),
		sqlServerPlanTestRow("low", 100),
	}
	collectedAt := time.Unix(1_700_000_000, 0)
	store.Publish(rows, collectedAt)
	scraper := newSQLServerPlanScraper(receiver.Settings{}, cfg, &sqlServerClient{db: db}, store)
	scraper.planCache.Add(rows[0].planCacheKey(), struct{}{})
	expectSQLServerPlan(mock, &rows[1]).WillReturnRows(sqlServerPlanRows(sqlServerRawTestPlan, false))
	expectSQLServerPlan(mock, &rows[2]).WillReturnRows(sqlServerPlanRows(sqlServerRawTestPlan, false))

	logs, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, logs.ResourceLogs().Len())
	records := logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords()
	require.Equal(t, 2, records.Len())
	for i, queryID := range []string{"medium", "low"} {
		record := records.At(i)
		require.True(t, collectedAt.Equal(record.Timestamp().AsTime()))
		require.True(t, collectedAt.Equal(record.ObservedTimestamp().AsTime()))
		require.Equal(t, sqlServerExplainPlanEventName, record.EventName())
		require.Equal(t, "Collected SQL Server explain plan for query_id: "+queryID, record.Body().Str())
		attributes := record.Attributes()
		require.Equal(t, "app", attributeString(t, attributes, "db.namespace"))
		require.Equal(t, queryID, attributeString(t, attributes, "db.query.id"))
		require.Equal(t, "SELECT * FROM users", attributeString(t, attributes, "db.query.text"))
		require.Equal(t, "query-hash-"+queryID, attributeString(t, attributes, "db.sqlserver.query_hash"))
		require.Equal(t, "plan-hash-"+queryID, attributeString(t, attributes, "db.sqlserver.query_plan_hash"))
		plan := attributeString(t, attributes, "db.sqlserver.query_plan")
		require.NotContains(t, plan, "secret-value")
		require.Contains(t, plan, "users")
		require.Equal(t, querymetrics.SQLSignature(plan), attributeString(t, attributes, "db.sqlserver.query_plan.hash"))
	}
	scope := logs.ResourceLogs().At(0).ScopeLogs().At(0).Scope()
	require.Equal(t, "github.com/querycomment/collector", scope.Name())

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSQLServerPlanScraperCountsFailedAttempts(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	cfg := sqlServerPlanTestConfig()
	cfg.QueryMetrics.ExplainPlans.MaxPerInterval = 1
	rows := []sqlServerStatementRow{
		sqlServerPlanTestRow("first", 200),
		sqlServerPlanTestRow("second", 100),
	}
	expectSQLServerPlan(mock, &rows[0]).WillReturnError(errors.New("plan lookup failed"))
	scraper := newSQLServerPlanScraper(receiver.Settings{}, cfg, &sqlServerClient{db: db}, nil)

	plans := scraper.collectExplainPlans(context.Background(), rows)
	require.Empty(t, plans)
	_, cached := scraper.planFailureCache.Get(rows[0].planCacheKey())
	require.True(t, cached)

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSQLServerPlanScraperFailureCacheSuppressesRetry(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	cfg := sqlServerPlanTestConfig()
	row := sqlServerPlanTestRow("failed", 100)
	expectSQLServerPlan(mock, &row).WillReturnError(errors.New("plan lookup failed"))
	scraper := newSQLServerPlanScraper(receiver.Settings{}, cfg, &sqlServerClient{db: db}, nil)

	require.Empty(t, scraper.collectExplainPlans(context.Background(), []sqlServerStatementRow{row}))
	require.Empty(t, scraper.collectExplainPlans(context.Background(), []sqlServerStatementRow{row}))

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSQLServerPlanScraperSkipsIneligibleRows(t *testing.T) {
	valid := sqlServerPlanTestRow("valid", 1)

	tests := map[string]sqlServerStatementRow{
		"no elapsed delta": func() sqlServerStatementRow {
			row := valid
			row.elapsedDelta = 0
			return row
		}(),
		"no plan handle": func() sqlServerStatementRow {
			row := valid
			row.planHandle = nil
			return row
		}(),
		"negative start offset": func() sqlServerStatementRow {
			row := valid
			row.statementStartOffset = -1
			return row
		}(),
		"end before start": func() sqlServerStatementRow {
			row := valid
			row.statementStartOffset = 10
			row.statementEndOffset = 8
			return row
		}(),
	}
	for name, row := range tests {
		t.Run(name, func(t *testing.T) {
			require.False(t, row.planEligible())
		})
	}
	require.True(t, valid.planEligible())
}

func TestSQLServerPlanScraperRejectsUnavailableEncryptedAndOversizedPlans(t *testing.T) {
	tests := map[string]struct {
		plan      any
		encrypted bool
	}{
		"unavailable": {plan: nil},
		"encrypted":   {plan: nil, encrypted: true},
		"oversized": {
			plan: `<ShowPlanXML><Info>` + strings.Repeat("x", 128) + `</Info></ShowPlanXML>`,
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			cfg := sqlServerPlanTestConfig()
			cfg.QueryMetrics.ExplainPlans.MaxPlanBytes = 64
			row := sqlServerPlanTestRow(name, 100)
			expectSQLServerPlan(mock, &row).WillReturnRows(sqlmock.NewRows([]string{"query_plan", "encrypted"}).
				AddRow(test.plan, test.encrypted))
			scraper := newSQLServerPlanScraper(receiver.Settings{}, cfg, &sqlServerClient{db: db}, nil)

			require.Empty(t, scraper.collectExplainPlans(context.Background(), []sqlServerStatementRow{row}))
			_, cached := scraper.planFailureCache.Get(row.planCacheKey())
			require.True(t, cached)

			mock.ExpectClose()
			require.NoError(t, db.Close())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestSQLServerPlanScraperAppliesQueryTimeout(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	cfg := sqlServerPlanTestConfig()
	cfg.QueryMetrics.ExplainPlans.QueryTimeout = 5 * time.Millisecond
	row := sqlServerPlanTestRow("timeout", 100)
	expectSQLServerPlan(mock, &row).
		WillDelayFor(50 * time.Millisecond).
		WillReturnRows(sqlServerPlanRows(sqlServerRawTestPlan, false))
	scraper := newSQLServerPlanScraper(receiver.Settings{}, cfg, &sqlServerClient{db: db}, nil)

	require.Empty(t, scraper.collectExplainPlans(context.Background(), []sqlServerStatementRow{row}))
	_, cached := scraper.planFailureCache.Get(row.planCacheKey())
	require.True(t, cached)

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSQLServerPlanScraperAppliesCollectionTimeout(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	cfg := sqlServerPlanTestConfig()
	cfg.QueryMetrics.ExplainPlans.QueryTimeout = time.Second
	cfg.QueryMetrics.ExplainPlans.CollectionTimeout = 5 * time.Millisecond
	rows := []sqlServerStatementRow{
		sqlServerPlanTestRow("first", 200),
		sqlServerPlanTestRow("second", 100),
	}
	expectSQLServerPlan(mock, &rows[0]).
		WillDelayFor(50 * time.Millisecond).
		WillReturnRows(sqlServerPlanRows(sqlServerRawTestPlan, false))
	scraper := newSQLServerPlanScraper(receiver.Settings{}, cfg, &sqlServerClient{db: db}, nil)

	require.Empty(t, scraper.collectExplainPlans(context.Background(), rows))
	_, cached := scraper.planFailureCache.Get(rows[0].planCacheKey())
	require.True(t, cached)

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSQLServerPlanScraperRetriesExpiredSuccess(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	cfg := sqlServerPlanTestConfig()
	cfg.QueryMetrics.ExplainPlans.CacheTTL = 5 * time.Millisecond
	row := sqlServerPlanTestRow("expired", 100)
	scraper := newSQLServerPlanScraper(receiver.Settings{}, cfg, &sqlServerClient{db: db}, nil)
	scraper.planCache.Add(row.planCacheKey(), struct{}{})
	time.Sleep(20 * time.Millisecond)
	expectSQLServerPlan(mock, &row).WillReturnRows(sqlServerPlanRows(sqlServerRawTestPlan, false))

	require.Len(t, scraper.collectExplainPlans(context.Background(), []sqlServerStatementRow{row}), 1)

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSQLServerPlanCacheKeyIncludesStatementOffsets(t *testing.T) {
	first := sqlServerPlanTestRow("query", 100)
	second := first
	second.statementStartOffset = 10
	second.statementEndOffset = 20

	require.NotEqual(t, first.planCacheKey(), second.planCacheKey())
}

func TestSQLServerPlanCacheKeyIncludesPlanHandle(t *testing.T) {
	first := sqlServerPlanTestRow("query", 100)
	second := first
	second.planHandle = []byte("replacement-handle")

	require.NotEqual(t, first.planCacheKey(), second.planCacheKey())
}

func TestSQLServerPlanScraperRequiresStartedClient(t *testing.T) {
	scraper := newSQLServerPlanScraper(receiver.Settings{}, sqlServerPlanTestConfig(), nil, nil)
	_, err := scraper.scrape(context.Background())
	require.ErrorContains(t, err, "not started")
}

func TestSQLServerPlanLogsSetScopeVersion(t *testing.T) {
	settings := receiver.Settings{BuildInfo: component.BuildInfo{Version: "1.2.3"}}
	scraper := newSQLServerPlanScraper(settings, sqlServerPlanTestConfig(), nil, nil)
	row := sqlServerPlanTestRow("query", 100)

	logs := scraper.buildPlanLogs(time.Unix(1_700_000_000, 0), []sqlServerPlan{{row: &row, text: "<ShowPlanXML/>"}})

	require.Equal(t, "1.2.3", logs.ResourceLogs().At(0).ScopeLogs().At(0).Scope().Version())
}

func TestSQLServerPlanQueryUsesStatementOffsets(t *testing.T) {
	require.Contains(t, sqlServerPlanQuery, "sys.dm_exec_text_query_plan")
	require.NotContains(t, sqlServerPlanQuery, "sys.dm_exec_query_plan(")
	require.Contains(t, sqlServerPlanQuery, "@statement_start_offset")
	require.Contains(t, sqlServerPlanQuery, "@statement_end_offset")
}

func sqlServerPlanTestConfig() *Config {
	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	return cfg
}

func sqlServerPlanTestRow(queryID string, elapsedDelta int64) sqlServerStatementRow {
	return sqlServerStatementRow{
		rawQueryHash:       []byte("query-" + queryID),
		rawQueryPlanHash:   []byte("plan-" + queryID),
		planHandle:         []byte("handle-" + queryID),
		queryID:            queryID,
		queryHash:          "query-hash-" + queryID,
		queryPlanHash:      "plan-hash-" + queryID,
		queryText:          "SELECT * FROM users",
		databaseID:         sql.NullInt64{Int64: 7, Valid: true},
		databaseName:       "app",
		statementEndOffset: -1,
		elapsedDelta:       elapsedDelta,
	}
}

func expectSQLServerPlan(
	mock sqlmock.Sqlmock,
	row *sqlServerStatementRow,
) *sqlmock.ExpectedQuery {
	return mock.ExpectQuery(regexp.QuoteMeta(sqlServerPlanQuery)).WithArgs(
		sql.Named("plan_handle", row.planHandle),
		sql.Named("statement_start_offset", row.statementStartOffset),
		sql.Named("statement_end_offset", row.statementEndOffset),
	)
}

func sqlServerPlanRows(plan any, encrypted bool) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"query_plan", "encrypted"}).AddRow(plan, encrypted)
}

func attributeString(t *testing.T, attributes pcommon.Map, key string) string {
	value, ok := attributes.Get(key)
	require.True(t, ok)
	return value.Str()
}
