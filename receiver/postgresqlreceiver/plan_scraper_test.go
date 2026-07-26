// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/receiver"

	"github.com/querycomment/collector/internal/querymetrics"
)

func TestPostgresPlanScraperUsesSharedSnapshotAndCachesPlan(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	cfg := postgresPlanTestConfig()
	client := newPostgresClient(cfg)
	client.db = db
	client.serverVersion = 170000
	client.databaseID = 42
	client.databaseName = "app"
	store := querymetrics.NewSnapshotStore[postgresStatementRow]()
	collectedAt := time.Unix(100, 0)
	row := postgresPlanTestRow(t, client.databaseID)
	store.Publish([]postgresStatementRow{row}, collectedAt)
	scraper := newPostgresPlanScraper(receiver.Settings{
		BuildInfo: component.BuildInfo{Version: "test-version"},
	}, cfg, client, store)

	rawPlan := `[{"Plan":{"Node Type":"Index Scan","Relation Name":"users","Index Cond":"(id = 7)"}}]`
	expectPostgresPlan(mock, row, 1, rawPlan, nil)

	logs, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, logs.LogRecordCount())
	record := logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
	require.Equal(t, postgresExplainPlanEventName, record.EventName())
	require.True(t, collectedAt.Equal(record.Timestamp().AsTime()))
	require.Equal(t, "Collected PostgreSQL explain plan for query_id: "+row.queryID, record.Body().Str())
	require.Equal(t, "app", postgresLogAttribute(t, record, "db.namespace"))
	require.Equal(t, row.queryID, postgresLogAttribute(t, record, "db.query.id"))
	require.Equal(t, row.queryText, postgresLogAttribute(t, record, "db.query.text"))
	require.Equal(t, row.postgresQueryID, postgresLogAttribute(t, record, "db.postgresql.query_id"))
	require.Equal(t, row.roleName, postgresLogAttribute(t, record, "db.postgresql.role.name"))
	plan := postgresLogAttribute(t, record, "db.postgresql.query_plan")
	require.NotContains(t, plan, "= 7")
	require.Equal(t, querymetrics.SQLSignature(plan), postgresLogAttribute(t, record, "db.postgresql.query_plan.hash"))

	logs, err = scraper.scrape(context.Background())
	require.NoError(t, err)
	require.Zero(t, logs.LogRecordCount(), "cached query suppresses duplicate EXPLAIN")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPostgresPlanScraperCachesSanitizedFailure(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	cfg := postgresPlanTestConfig()
	client := newPostgresClient(cfg)
	client.db = db
	client.serverVersion = 170000
	client.databaseID = 42
	store := querymetrics.NewSnapshotStore[postgresStatementRow]()
	row := postgresPlanTestRow(t, client.databaseID)
	store.Publish([]postgresStatementRow{row}, time.Unix(100, 0))
	scraper := newPostgresPlanScraper(receiver.Settings{}, cfg, client, store)

	expectPostgresPlan(mock, row, 1, "", errors.New("sensitive driver error containing SQL"))

	logs, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	require.Zero(t, logs.LogRecordCount())
	logs, err = scraper.scrape(context.Background())
	require.NoError(t, err)
	require.Zero(t, logs.LogRecordCount())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPostgresPlanScraperStopsWhenExplainHelperIsMissingUntilRestart(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	cfg := postgresPlanTestConfig()
	cfg.QueryMetrics.ExplainPlans.MaxPerInterval = 1
	client := newPostgresClient(cfg)
	client.db = db
	client.serverVersion = 170000
	client.databaseID = 42
	store := querymetrics.NewSnapshotStore[postgresStatementRow]()
	first := postgresPlanTestRow(t, client.databaseID)
	first.rawQueryText = "SELECT * FROM users"
	first.queryText = first.rawQueryText
	first.queryID = querymetrics.SQLSignature(first.queryText)
	second := first
	second.rawQueryText = "SELECT * FROM orders"
	second.queryText = second.rawQueryText
	second.queryID = querymetrics.SQLSignature(second.queryText)
	store.Publish([]postgresStatementRow{first, second}, time.Unix(100, 0))
	scraper := newPostgresPlanScraper(receiver.Settings{}, cfg, client, store)

	mock.ExpectQuery(regexp.QuoteMeta(postgresExplainStatementQuery)).
		WithArgs(first.rawQueryText).
		WillReturnError(&pq.Error{Code: "42883"})

	logs, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	require.Zero(t, logs.LogRecordCount())
	require.True(t, scraper.explainUnavailable.Load())

	logs, err = scraper.scrape(context.Background())
	require.NoError(t, err)
	require.Zero(t, logs.LogRecordCount())

	require.NoError(t, scraper.start(context.Background(), nil))
	require.False(t, scraper.explainUnavailable.Load())
	mock.ExpectQuery(regexp.QuoteMeta(postgresExplainStatementQuery)).
		WithArgs(first.rawQueryText).
		WillReturnRows(sqlmock.NewRows([]string{"QUERY PLAN"}).
			AddRow(`[{"Plan":{"Node Type":"Seq Scan","Relation Name":"users"}}]`))

	logs, err = scraper.scrape(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, logs.LogRecordCount())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPostgresExplainHelperIsUnavailable(t *testing.T) {
	require.True(t, postgresExplainHelperIsUnavailable(&pq.Error{Code: "42883"}))
	require.True(t, postgresExplainHelperIsUnavailable(&pq.Error{Code: "3F000"}))
	require.False(t, postgresExplainHelperIsUnavailable(&pq.Error{
		Code:  "42883",
		Where: "PL/pgSQL function querycomment.explain_statement(text) line 5 at EXECUTE",
	}))
	require.True(t, postgresExplainHelperIsUnavailable(&pq.Error{Code: "42501"}))
	require.False(t, postgresExplainHelperIsUnavailable(&pq.Error{
		Code:  "42501",
		Where: "PL/pgSQL function querycomment.explain_statement(text) line 5 at EXECUTE",
	}))
	require.False(t, postgresExplainHelperIsUnavailable(errors.New("driver failure")))
}

func TestPostgresExplainQueryCleansUpPreparedStatementAfterFailure(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	cfg := postgresPlanTestConfig()
	client := newPostgresClient(cfg)
	client.db = db
	client.serverVersion = 170000
	client.databaseID = 42
	row := postgresPlanTestRow(t, client.databaseID)
	scraper := newPostgresPlanScraper(
		receiver.Settings{},
		cfg,
		client,
		querymetrics.NewSnapshotStore[postgresStatementRow](),
	)
	expectPostgresPlan(mock, row, 1, "", errors.New("sensitive database detail"))

	plan, err := scraper.explainQuery(context.Background(), row.queryID, row.rawQueryText)

	require.Empty(t, plan)
	require.EqualError(t, err, "could not collect the PostgreSQL query plan")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPostgresExplainQueryCallsFunctionDirectlyWithoutParameters(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	cfg := postgresPlanTestConfig()
	client := newPostgresClient(cfg)
	client.db = db
	scraper := newPostgresPlanScraper(
		receiver.Settings{},
		cfg,
		client,
		querymetrics.NewSnapshotStore[postgresStatementRow](),
	)
	statement := "SELECT * FROM users"
	rawPlan := `[{"Plan":{"Node Type":"Seq Scan","Relation Name":"users"}}]`
	mock.ExpectQuery(regexp.QuoteMeta(postgresExplainStatementQuery)).
		WithArgs(statement).
		WillReturnRows(sqlmock.NewRows([]string{"explain_statement"}).AddRow(rawPlan))

	plan, err := scraper.explainQuery(context.Background(), querymetrics.SQLSignature(statement), statement)

	require.NoError(t, err)
	require.NotEmpty(t, plan)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPostgresPlanScraperSkipsEmptySnapshot(t *testing.T) {
	cfg := postgresPlanTestConfig()
	client := newPostgresClient(cfg)
	db, _, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	client.db = db
	client.databaseID = 42
	scraper := newPostgresPlanScraper(
		receiver.Settings{},
		cfg,
		client,
		querymetrics.NewSnapshotStore[postgresStatementRow](),
	)

	logs, err := scraper.scrape(context.Background())
	require.NoError(t, err)
	require.Zero(t, logs.LogRecordCount())
}

func TestPostgresStatementForPlan(t *testing.T) {
	cfg := postgresPlanTestConfig()
	client := newPostgresClient(cfg)
	client.serverVersion = 170000
	client.databaseID = 42
	scraper := newPostgresPlanScraper(
		receiver.Settings{},
		cfg,
		client,
		querymetrics.NewSnapshotStore[postgresStatementRow](),
	)
	valid := postgresPlanTestRow(t, client.databaseID)
	statement, ok := scraper.statementForPlan(&valid)
	require.True(t, ok)
	require.Equal(t, valid.rawQueryText, statement)

	tests := map[string]func(*postgresStatementRow){
		"missing query ID":    func(row *postgresStatementRow) { row.queryID = "" },
		"missing raw query":   func(row *postgresStatementRow) { row.rawQueryText = "" },
		"multiple statements": func(row *postgresStatementRow) { row.rawQueryText += "; DELETE FROM users" },
		"different database":  func(row *postgresStatementRow) { row.databaseID++ },
		"unsupported command": func(row *postgresStatementRow) {
			row.queryText = "CALL rotate_secrets()"
		},
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			row := valid
			change(&row)
			_, ok := scraper.statementForPlan(&row)
			require.False(t, ok)
		})
	}

	withTrailingSemicolon := valid
	withTrailingSemicolon.rawQueryText += ";"
	statement, ok = scraper.statementForPlan(&withTrailingSemicolon)
	require.True(t, ok)
	require.Equal(t, valid.rawQueryText, statement)
}

func TestPostgresPlanCollectionHonorsAttemptLimit(t *testing.T) {
	cfg := postgresPlanTestConfig()
	cfg.QueryMetrics.ExplainPlans.MaxPerInterval = 1
	client := newPostgresClient(cfg)
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	client.db = db
	client.serverVersion = 170000
	client.databaseID = 42
	scraper := newPostgresPlanScraper(
		receiver.Settings{},
		cfg,
		client,
		querymetrics.NewSnapshotStore[postgresStatementRow](),
	)
	first := postgresPlanTestRow(t, client.databaseID)
	second := postgresPlanTestRow(t, client.databaseID)
	second.postgresQueryID = "456"
	second.userID = 9

	mock.ExpectExec(regexp.QuoteMeta(postgresSetGenericPlanMode)).
		WillReturnError(errors.New("cannot configure"))
	plans := scraper.collectExplainPlans(context.Background(), []postgresStatementRow{first, second})
	require.Empty(t, plans)
	require.Equal(t, 1, scraper.planFailureCache.Len())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPostgresStatementHasParameters(t *testing.T) {
	tests := map[string]struct {
		statement string
		expected  bool
	}{
		"parameter":              {"SELECT * FROM users WHERE id = $1", true},
		"multi-digit parameter":  {"SELECT * FROM users WHERE id = $12", true},
		"no parameter":           {"SELECT * FROM users", false},
		"quoted parameter":       {"SELECT '$1'", false},
		"mixed quoted parameter": {"SELECT * FROM users WHERE id = $1 AND name = '$2'", true},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, test.expected, postgresStatementHasParameters(test.statement))
		})
	}
}

func postgresPlanTestConfig() *Config {
	cfg := createDefaultConfig().(*Config)
	cfg.ServiceName = "postgres-primary"
	cfg.Databases = []string{"app"}
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	return cfg
}

func postgresPlanTestRow(t *testing.T, databaseID int64) postgresStatementRow {
	t.Helper()
	rawQuery := "SELECT * FROM users WHERE id = $1"
	normalizer := newPostgresScraper(receiver.Settings{}, postgresPlanTestConfig(), nil, nil)
	normalized, ok := normalizer.normalize(rawQuery)
	require.True(t, ok)
	return postgresStatementRow{
		postgresQueryID: "123",
		queryID:         querymetrics.SQLSignature(normalized),
		queryText:       normalized,
		rawQueryText:    rawQuery,
		databaseName:    "app",
		roleName:        "web",
		databaseID:      databaseID,
		userID:          7,
		totalTimeDelta:  20,
	}
}

func postgresPlanTestName(row *postgresStatementRow) string {
	return postgresPreparedStatementNamePrefix + row.queryID
}

func expectPostgresPlan(
	mock sqlmock.Sqlmock,
	row postgresStatementRow,
	parameterCount int,
	rawPlan string,
	planErr error,
) {
	preparedName := postgresPlanTestName(&row)
	mock.ExpectExec(regexp.QuoteMeta(postgresSetGenericPlanMode)).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta("/* qc-agent */ PREPARE " + preparedName + " AS " + row.rawQueryText)).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(regexp.QuoteMeta(postgresPreparedParameterCountQuery)).
		WithArgs(preparedName).
		WillReturnRows(sqlmock.NewRows([]string{"cardinality"}).AddRow(parameterCount))
	statementToExplain := "EXECUTE " + preparedName + postgresNullArguments(parameterCount)
	expectExplain := mock.ExpectQuery(regexp.QuoteMeta(postgresExplainStatementQuery)).
		WithArgs(statementToExplain)
	if planErr != nil {
		expectExplain.WillReturnError(planErr)
	} else {
		expectExplain.WillReturnRows(sqlmock.NewRows([]string{"QUERY PLAN"}).AddRow(rawPlan))
	}
	mock.ExpectExec(regexp.QuoteMeta("/* qc-agent */ DEALLOCATE " + preparedName)).
		WillReturnResult(sqlmock.NewResult(0, 0))
}

func postgresLogAttribute(t *testing.T, record plog.LogRecord, name string) string {
	t.Helper()
	value, ok := record.Attributes().Get(name)
	require.True(t, ok)
	return value.Str()
}
