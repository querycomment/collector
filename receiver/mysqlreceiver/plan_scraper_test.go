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

func TestMySQLPlanScraperUsesSharedSnapshotAndCachesPlan(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	cfg := createDefaultConfig().(*Config)
	cfg.Database = "app"
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	collectedAt := time.Unix(100, 0)
	client := newMySQLClient(cfg)
	client.db = db
	client.version = "8.0.37"
	statementStore := querymetrics.NewSnapshotStore[mySQLStatementRow]()
	statementStore.Publish([]mySQLStatementRow{{
		queryID:         "AABB",
		queryText:       "SELECT * FROM users WHERE id = ?",
		schemaName:      "app",
		runTimeDelta:    250,
		querySampleText: "SELECT * FROM users WHERE id = 7",
	}}, collectedAt)

	scraper := newMySQLPlanScraper(receiver.Settings{
		BuildInfo: component.BuildInfo{Version: "test-version"},
	}, cfg, client, statementStore)

	mock.ExpectExec(regexp.QuoteMeta("/* qc-agent */ USE `app`")).WillReturnResult(sqlmock.NewResult(0, 0))
	rawPlan := `{"query_block":{"select_id":1,"table":{"table_name":"users","attached_condition":"users.id = 7"}}}`
	mock.ExpectQuery(regexp.QuoteMeta(mysqlLocalExplainProcedureQuery)).
		WithArgs("SELECT * FROM users WHERE id = 7").
		WillReturnRows(sqlmock.NewRows([]string{"EXPLAIN"}).AddRow(rawPlan))

	logs, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, logs.LogRecordCount())

	resource := logs.ResourceLogs().At(0).Resource().Attributes()
	require.Equal(t, "mysql", resource.AsRaw()[querymetrics.DatabaseSystemAttribute])
	require.Equal(t, "test-version", resource.AsRaw()[querymetrics.CollectorVersionAttribute])

	record := logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
	require.Equal(t, mysqlExplainPlanEventName, record.EventName())
	require.True(t, collectedAt.Equal(record.Timestamp().AsTime()))
	require.Equal(t, "Collected MySQL explain plan for query_id: AABB", record.Body().Str())
	plan, ok := record.Attributes().Get("db.mysql.query_plan")
	require.True(t, ok)
	require.NotContains(t, plan.Str(), "= 7")
	planHash, ok := record.Attributes().Get("db.mysql.query_plan.hash")
	require.True(t, ok)
	require.NotEmpty(t, planHash.Str())

	logs, err = scraper.scrape(context.Background())
	require.NoError(t, err)
	require.Zero(t, logs.LogRecordCount(), "cached query suppresses duplicate EXPLAIN")

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestMySQLPlanScraperSkipsEmptySnapshot(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	client := newMySQLClient(cfg)
	client.db = db
	client.version = "8.0.37"
	statementStore := querymetrics.NewSnapshotStore[mySQLStatementRow]()
	scraper := newMySQLPlanScraper(receiver.Settings{}, cfg, client, statementStore)

	logs, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	require.Zero(t, logs.LogRecordCount())

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestMySQLPlanScraperSkipsWhenQuerySampleTextIsUnavailable(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	client := newMySQLClient(cfg)
	client.db = db
	client.version = "8.0.2"
	statementStore := querymetrics.NewSnapshotStore[mySQLStatementRow]()
	statementStore.Publish([]mySQLStatementRow{{
		queryID:         "AABB",
		queryText:       "SELECT * FROM users WHERE id = ?",
		schemaName:      "app",
		runTimeDelta:    250,
		querySampleText: "SELECT * FROM users WHERE id = 7",
	}}, time.Unix(100, 0))
	scraper := newMySQLPlanScraper(receiver.Settings{}, cfg, client, statementStore)

	logs, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	require.Zero(t, logs.LogRecordCount())

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestExplainQueryRejectsUnsafeSampleBeforeDatabaseAccess(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	client := newMySQLClient(cfg)
	client.version = "8.4.0"
	scraper := newMySQLPlanScraper(
		receiver.Settings{},
		cfg,
		client,
		querymetrics.NewSnapshotStore[mySQLStatementRow](),
	)
	for name, row := range map[string]mySQLStatementRow{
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

func TestExplainQueryReturnsSanitizedErrorAfterProcedureFailure(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	cfg := createDefaultConfig().(*Config)
	client := newMySQLClient(cfg)
	client.db = db
	client.version = "8.4.0"
	scraper := newMySQLPlanScraper(
		receiver.Settings{},
		cfg,
		client,
		querymetrics.NewSnapshotStore[mySQLStatementRow](),
	)
	row := mySQLStatementRow{
		queryText:       "SELECT * FROM users WHERE id = ?",
		querySampleText: "SELECT * FROM users WHERE id = 7",
	}

	mock.ExpectQuery(regexp.QuoteMeta(mysqlQueryCommentExplainProcedureQuery)).
		WithArgs(row.querySampleText).
		WillReturnError(errors.New("driver detail containing sensitive SQL"))

	plan, err := scraper.explainQuery(context.Background(), &row)
	require.EqualError(t, err, "could not collect the query plan")
	require.Empty(t, plan)

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestExplainQueryFallsBackToQueryCommentProcedure(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	cfg := createDefaultConfig().(*Config)
	client := newMySQLClient(cfg)
	client.db = db
	client.version = "8.4.0"
	scraper := newMySQLPlanScraper(
		receiver.Settings{},
		cfg,
		client,
		querymetrics.NewSnapshotStore[mySQLStatementRow](),
	)
	row := mySQLStatementRow{
		queryText:       "SELECT * FROM users WHERE id = ?",
		querySampleText: "SELECT * FROM users WHERE id = 7",
		schemaName:      "app",
	}

	mock.ExpectExec(regexp.QuoteMeta("/* qc-agent */ USE `app`")).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(regexp.QuoteMeta(mysqlLocalExplainProcedureQuery)).
		WithArgs(row.querySampleText).
		WillReturnError(errors.New("procedure missing"))
	rawPlan := `{"query_block":{"select_id":1,"table":{"table_name":"users","attached_condition":"users.id = 7"}}}`
	mock.ExpectQuery(regexp.QuoteMeta(mysqlQueryCommentExplainProcedureQuery)).
		WithArgs(row.querySampleText).
		WillReturnRows(sqlmock.NewRows([]string{"EXPLAIN"}).AddRow(rawPlan))

	plan, err := scraper.explainQuery(context.Background(), &row)
	require.NoError(t, err)
	require.NotEmpty(t, plan)

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}
