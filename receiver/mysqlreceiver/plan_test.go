// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/receiver"

	"github.com/querycomment/collector/internal/querymetrics"
)

func TestCollectExplainPlansUsesMetricsSnapshotAndCachesPlan(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	cfg := createDefaultConfig().(*Config)
	cfg.Database = "app"
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.Limit = 1
	cfg.QueryMetrics.CandidateLimit = 1
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	scraper := newMySQLScraper(receiver.Settings{BuildInfo: component.BuildInfo{Version: "test"}}, cfg)
	scraper.db = db
	scraper.version = "8.4.0"
	scraper.statementCapabilities.querySampleTextColumn = true
	scraper.statementsQuery = mysqlStatementsQuery(scraper.statementCapabilities, 1)
	firstSeen := time.Unix(100, 0)

	mock.ExpectQuery("(?s)FROM performance_schema.events_statements_summary_by_digest.*LIMIT 1").
		WillReturnRows(mysqlStatementRows(true).AddRow(mysqlStatementValues(firstSeen, 1, 100, "SELECT * FROM users WHERE id = 7")...))
	first, err := scraper.collect(context.Background(), true)
	require.NoError(t, err)
	require.Zero(t, first.Logs.LogRecordCount(), "first observation establishes the interval baseline")

	mock.ExpectQuery("(?s)FROM performance_schema.events_statements_summary_by_digest.*LIMIT 1").
		WillReturnRows(mysqlStatementRows(true).AddRow(mysqlStatementValues(firstSeen, 2, 300, "SELECT * FROM users WHERE id = 7")...))
	mock.ExpectQuery(regexp.QuoteMeta(mysqlSampleDigestQuery)).
		WithArgs(querymetrics.MaxQueryTextBytes, querymetrics.MaxQueryTextBytes, "SELECT * FROM users WHERE id = 7").
		WillReturnRows(sqlmock.NewRows([]string{"statement_digest_text", "oversized"}).
			AddRow("SELECT * FROM users WHERE id = ?", false))
	mock.ExpectExec(regexp.QuoteMeta("/* qc-agent */ USE `app`")).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(mysqlPlanVariableResetQuery)).
		WillReturnResult(sqlmock.NewResult(0, 0))
	rawPlan := `{"query_block":{"select_id":1,"table":{"table_name":"users","attached_condition":"users.id = 7"}}}`
	mock.ExpectExec(regexp.QuoteMeta("/* qc-agent */ EXPLAIN FORMAT=JSON INTO @querycomment_explain_plan SELECT * FROM users WHERE id = 7")).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(regexp.QuoteMeta(mysqlPlanResultQuery)).
		WithArgs(cfg.QueryMetrics.ExplainPlans.MaxPlanBytes, cfg.QueryMetrics.ExplainPlans.MaxPlanBytes).
		WillReturnRows(sqlmock.NewRows([]string{"query_plan", "oversized"}).AddRow(rawPlan, false))
	mock.ExpectExec(regexp.QuoteMeta(mysqlPlanVariableResetQuery)).
		WillReturnResult(sqlmock.NewResult(0, 0))
	second, err := scraper.collect(context.Background(), true)
	require.NoError(t, err)
	require.Equal(t, 1, second.Logs.LogRecordCount())
	record := second.Logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
	plan, ok := record.Attributes().Get("mysql.query_plan")
	require.True(t, ok)
	require.NotContains(t, plan.Str(), "= 7")

	mock.ExpectQuery("(?s)FROM performance_schema.events_statements_summary_by_digest.*LIMIT 1").
		WillReturnRows(mysqlStatementRows(true).AddRow(mysqlStatementValues(firstSeen, 3, 500, "SELECT * FROM users WHERE id = 7")...))
	third, err := scraper.collect(context.Background(), true)
	require.NoError(t, err)
	require.Zero(t, third.Logs.LogRecordCount(), "cached plan identity suppresses duplicate lookup and emission")

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCollectExplainPlansNegativeCachesOversizedQueryText(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	scraper := newMySQLScraper(receiver.Settings{}, cfg)
	scraper.version = "8.4.0"
	row := mySQLStatementRow{
		queryID:            "AABB",
		schemaName:         "app",
		runTimeDelta:       1,
		queryTextOversized: true,
		querySampleText:    "SELECT 1",
	}

	logs := scraper.collectExplainPlans(context.Background(), []mySQLStatementRow{row}, time.Now())

	require.Zero(t, logs.LogRecordCount())
	_, cached := scraper.planFailureCache.Get(row.key())
	require.True(t, cached)
}

func TestCollectExplainPlansSkipsMySQLBeforeExplainIntoSupport(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	scraper := newMySQLScraper(receiver.Settings{}, cfg)
	scraper.version = "8.0.37"
	row := mySQLStatementRow{
		queryID:         "AABB",
		schemaName:      "app",
		runTimeDelta:    1,
		queryText:       "SELECT 1",
		querySampleText: "SELECT 1",
	}

	logs := scraper.collectExplainPlans(context.Background(), []mySQLStatementRow{row}, time.Now())

	require.Zero(t, logs.LogRecordCount())
	_, cached := scraper.planFailureCache.Get(row.key())
	require.False(t, cached, "an unsupported server version is a receiver capability, not a per-query failure")
}

func TestExplainQueryRejectsUnsafeConcreteSampleBeforeDatabaseAccess(t *testing.T) {
	scraper := newMySQLScraper(receiver.Settings{}, createDefaultConfig().(*Config))
	scraper.version = "8.4.0"
	for name, row := range map[string]mySQLStatementRow{
		"verb mismatch": {
			queryText: "SELECT * FROM users WHERE id = ?", querySampleText: "DELETE FROM users WHERE id = 1",
		},
		"sample multi statement": {
			queryText: "SELECT * FROM users WHERE id = ?", querySampleText: "SELECT * FROM users; DELETE FROM users",
		},
		"sample verb denied": {
			queryText: "SELECT * FROM users WHERE id = ?", querySampleText: "CALL rotate_secrets()",
		},
	} {
		t.Run(name, func(t *testing.T) {
			plan, err := scraper.explainQuery(context.Background(), &row)
			require.Error(t, err)
			require.Empty(t, plan)
		})
	}
}

func TestExplainQueryRejectsServerComputedDigestMismatch(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	scraper := newMySQLScraper(receiver.Settings{}, createDefaultConfig().(*Config))
	scraper.db = db
	scraper.version = "8.4.0"
	row := mySQLStatementRow{
		queryText:       "SELECT * FROM users WHERE id = ?",
		querySampleText: "SELECT email FROM users WHERE id = 7",
	}
	mock.ExpectQuery(regexp.QuoteMeta(mysqlSampleDigestQuery)).
		WithArgs(querymetrics.MaxQueryTextBytes, querymetrics.MaxQueryTextBytes, row.querySampleText).
		WillReturnRows(sqlmock.NewRows([]string{"statement_digest_text", "oversized"}).
			AddRow("SELECT email FROM users WHERE id = ?", false))

	plan, err := scraper.explainQuery(context.Background(), &row)
	require.ErrorContains(t, err, "does not match")
	require.Empty(t, plan)

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestExplainQueryRejectsMySQLBeforeExplainIntoSupport(t *testing.T) {
	scraper := newMySQLScraper(receiver.Settings{}, createDefaultConfig().(*Config))
	scraper.version = "8.0.37"
	row := mySQLStatementRow{
		queryText:       "SELECT * FROM users WHERE id = ?",
		querySampleText: "SELECT * FROM users WHERE id = 7",
	}

	plan, err := scraper.explainQuery(context.Background(), &row)
	require.EqualError(t, err, "query plans require MySQL 8.1 or later")
	require.Empty(t, plan)
}

func TestExplainQueryRejectsServerBoundedOversizedMySQLPlan(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics.ExplainPlans.MaxPlanBytes = 64
	scraper := newMySQLScraper(receiver.Settings{}, cfg)
	scraper.db = db
	scraper.version = "8.4.0"
	row := mySQLStatementRow{
		queryText:       "SELECT * FROM users WHERE id = ?",
		querySampleText: "SELECT * FROM users WHERE id = 7",
	}
	mock.ExpectQuery(regexp.QuoteMeta(mysqlSampleDigestQuery)).
		WithArgs(querymetrics.MaxQueryTextBytes, querymetrics.MaxQueryTextBytes, row.querySampleText).
		WillReturnRows(sqlmock.NewRows([]string{"statement_digest_text", "oversized"}).
			AddRow(row.queryText, false))
	mock.ExpectExec(regexp.QuoteMeta(mysqlPlanVariableResetQuery)).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta("/* qc-agent */ EXPLAIN FORMAT=JSON INTO @querycomment_explain_plan " + row.querySampleText)).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(regexp.QuoteMeta(mysqlPlanResultQuery)).
		WithArgs(64, 64).
		WillReturnRows(sqlmock.NewRows([]string{"query_plan", "oversized"}).AddRow(nil, true))
	// The session variable is cleared with a fresh bounded context even on a
	// rejected plan so pooled connections cannot retain raw plan text.
	mock.ExpectExec(regexp.QuoteMeta(mysqlPlanVariableResetQuery)).
		WillReturnResult(sqlmock.NewResult(0, 0))

	plan, err := scraper.explainQuery(context.Background(), &row)
	require.EqualError(t, err, "query plan exceeds the configured size limit")
	require.Empty(t, plan)

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestExplainQueryClearsMySQLPlanVariableAfterExplainFailure(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	cfg := createDefaultConfig().(*Config)
	scraper := newMySQLScraper(receiver.Settings{}, cfg)
	scraper.db = db
	scraper.version = "8.4.0"
	row := mySQLStatementRow{
		queryText:       "SELECT * FROM users WHERE id = ?",
		querySampleText: "SELECT * FROM users WHERE id = 7",
	}
	mock.ExpectQuery(regexp.QuoteMeta(mysqlSampleDigestQuery)).
		WithArgs(querymetrics.MaxQueryTextBytes, querymetrics.MaxQueryTextBytes, row.querySampleText).
		WillReturnRows(sqlmock.NewRows([]string{"statement_digest_text", "oversized"}).
			AddRow(row.queryText, false))
	mock.ExpectExec(regexp.QuoteMeta(mysqlPlanVariableResetQuery)).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta("/* qc-agent */ EXPLAIN FORMAT=JSON INTO @querycomment_explain_plan " + row.querySampleText)).
		WillReturnError(errors.New("driver detail containing sensitive SQL"))
	mock.ExpectExec(regexp.QuoteMeta(mysqlPlanVariableResetQuery)).
		WillReturnResult(sqlmock.NewResult(0, 0))

	plan, err := scraper.explainQuery(context.Background(), &row)
	require.EqualError(t, err, "could not collect the query plan")
	require.NotContains(t, err.Error(), "sensitive")
	require.Empty(t, plan)

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}
