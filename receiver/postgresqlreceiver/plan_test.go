// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/receiver"

	"github.com/querycomment/collector/internal/querymetrics"
)

func TestPostgresPlanCaptureBlockUsesOnlyValidatedGeneratedValues(t *testing.T) {
	preparedName := "qc_0123456789abcdef01234567"
	cursorName := "qc_plan_0123456789abcdef01234567"
	block, err := postgresPlanCaptureBlock(preparedName, "(NULL,NULL)", cursorName, 1<<20)
	require.NoError(t, err)
	require.Contains(t, block, "EXECUTE 'EXPLAIN (FORMAT JSON) EXECUTE "+preparedName+"(NULL,NULL)'")
	require.Contains(t, block, "plan_result refcursor := '"+cursorName+"'")
	require.Contains(t, block, "octet_length(plan_text) <= 1048576")
	require.Contains(t, block, "SELECT NULL::text, TRUE")
	require.NotContains(t, block, "CREATE")
	require.NotContains(t, block, "TEMP")

	for name, values := range map[string]struct {
		prepared   string
		parameters string
		cursor     string
		maxBytes   int
	}{
		"prepared statement injection": {
			prepared: "qc_safe; SELECT secret", parameters: "", cursor: cursorName, maxBytes: 1,
		},
		"cursor quote injection": {
			prepared: preparedName, parameters: "", cursor: "qc_plan_'secret", maxBytes: 1,
		},
		"parameter injection": {
			prepared: preparedName, parameters: "(NULL); SELECT secret", cursor: cursorName, maxBytes: 1,
		},
		"nonpositive limit": {
			prepared: preparedName, parameters: "", cursor: cursorName, maxBytes: 0,
		},
		"oversized limit": {
			prepared: preparedName, parameters: "", cursor: cursorName, maxBytes: maxPostgresPlanBytes + 1,
		},
	} {
		t.Run(name, func(t *testing.T) {
			block, err := postgresPlanCaptureBlock(
				values.prepared,
				values.parameters,
				values.cursor,
				values.maxBytes,
			)
			require.Error(t, err)
			require.Empty(t, block)
		})
	}
}

func TestCollectPostgresExplainPlansUsesMetricsSnapshotAndCachesPlan(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	cfg := createDefaultConfig().(*Config)
	cfg.Databases = []string{"app"}
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.Limit = 1
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	scraper := newPostgresScraper(receiver.Settings{
		BuildInfo: component.BuildInfo{Version: "test"},
	}, cfg)
	scraper.db = db
	scraper.applyServerVersion(160000)

	mock.ExpectQuery("(?s)FROM pg_stat_statements").WillReturnRows(
		postgresStatementRows().AddRow(postgresStatementValues(1, 100)...),
	)
	mock.ExpectQuery("(?s)WITH selected.*FROM pg_stat_statements").WillReturnRows(
		postgresQueryTextRows("SELECT * FROM users WHERE id = $1"),
	)
	first, err := scraper.collect(context.Background(), true)
	require.NoError(t, err)
	require.Zero(t, first.Logs.LogRecordCount(), "first observation establishes the interval baseline")

	mock.ExpectQuery("(?s)FROM pg_stat_statements").WillReturnRows(
		postgresStatementRows().AddRow(postgresStatementValues(2, 300)...),
	)
	mock.ExpectQuery("(?s)WITH selected.*FROM pg_stat_statements").WillReturnRows(
		postgresQueryTextRows("SELECT * FROM users WHERE id = $1"),
	)
	mock.ExpectBegin()
	mock.ExpectExec(regexp.QuoteMeta("/* qc-agent */ SELECT set_config('statement_timeout', $1, true)")).
		WithArgs(cfg.QueryMetrics.ExplainPlans.QueryTimeout.String()).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta("/* qc-agent */ SET LOCAL plan_cache_mode = force_generic_plan")).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(`/\* qc-agent \*/ PREPARE qc_[0-9a-f]{24} AS SELECT \* FROM users WHERE id = \$1`).
		WillReturnResult(sqlmock.NewResult(0, 0))
	planRow := postgresStatement("123", 2, 300)
	planSuffix := querymetrics.SQLSignature(planRow.key())[:24]
	preparedName := "qc_" + planSuffix
	cursorName := "qc_plan_" + planSuffix
	captureBlock, err := postgresPlanCaptureBlock(
		preparedName,
		"(NULL)",
		cursorName,
		cfg.QueryMetrics.ExplainPlans.MaxPlanBytes,
	)
	require.NoError(t, err)
	rawPlan := `[{"Plan":{"Node Type":"Seq Scan","Relation Name":"users","Filter":"(users.id = 7)"}}]`
	mock.ExpectExec(regexp.QuoteMeta(captureBlock)).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(regexp.QuoteMeta("/* qc-agent */ FETCH FORWARD 1 FROM " + cursorName)).
		WillReturnRows(sqlmock.NewRows([]string{"query_plan", "oversized"}).AddRow(rawPlan, false))
	mock.ExpectExec(`/\* qc-agent \*/ DEALLOCATE qc_[0-9a-f]{24}`).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectRollback()
	second, err := scraper.collect(context.Background(), true)
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
	require.Equal(t, 1, second.Logs.LogRecordCount())
	record := second.Logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
	plan, ok := record.Attributes().Get("postgresql.query_plan")
	require.True(t, ok)
	require.NotContains(t, plan.Str(), "= 7")
	query, ok := record.Attributes().Get("db.query.text")
	require.True(t, ok)
	require.NotContains(t, query.Str(), "7")

	mock.ExpectQuery("(?s)FROM pg_stat_statements").WillReturnRows(
		postgresStatementRows().AddRow(postgresStatementValues(3, 500)...),
	)
	third, err := scraper.collect(context.Background(), true)
	require.NoError(t, err)
	require.Zero(t, third.Logs.LogRecordCount(), "cached plan suppresses duplicate lookup and emission")

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPostgresExplainRejectsRawTextThatDoesNotMatchNormalization(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	scraper := newPostgresScraper(receiver.Settings{}, cfg)
	row := &postgresStatementRow{
		queryText:    "SELECT * FROM cached_table",
		rawQueryText: "SELECT * FROM replacement_table",
	}

	_, err := scraper.explainQuery(context.Background(), row)
	require.EqualError(t, err, "query text changed since normalization")
}

func TestPostgresExplainRejectsServerBoundedOversizedPlan(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	cfg := createDefaultConfig().(*Config)
	cfg.Databases = []string{"app"}
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	cfg.QueryMetrics.ExplainPlans.MaxPlanBytes = 64
	scraper := newPostgresScraper(receiver.Settings{}, cfg)
	scraper.db = db
	scraper.applyServerVersion(160000)
	rawQuery := "SELECT * FROM users WHERE id = $1"
	normalized, ok := scraper.normalize(rawQuery)
	require.True(t, ok)
	row := &postgresStatementRow{
		postgresQueryID: "123",
		databaseID:      1,
		userID:          2,
		queryText:       normalized,
		rawQueryText:    rawQuery,
	}
	planSuffix := querymetrics.SQLSignature(row.key())[:24]
	preparedName := "qc_" + planSuffix
	cursorName := "qc_plan_" + planSuffix
	captureBlock, err := postgresPlanCaptureBlock(preparedName, "(NULL)", cursorName, 64)
	require.NoError(t, err)

	mock.ExpectBegin()
	mock.ExpectExec(regexp.QuoteMeta("/* qc-agent */ SELECT set_config('statement_timeout', $1, true)")).
		WithArgs(cfg.QueryMetrics.ExplainPlans.QueryTimeout.String()).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta("/* qc-agent */ SET LOCAL plan_cache_mode = force_generic_plan")).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta("/* qc-agent */ PREPARE " + preparedName + " AS " + rawQuery)).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(captureBlock)).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(regexp.QuoteMeta("/* qc-agent */ FETCH FORWARD 1 FROM " + cursorName)).
		WillReturnRows(sqlmock.NewRows([]string{"query_plan", "oversized"}).AddRow(nil, true))
	mock.ExpectRollback()
	mock.ExpectExec(regexp.QuoteMeta("/* qc-agent */ DEALLOCATE " + preparedName)).
		WillReturnResult(sqlmock.NewResult(0, 0))

	plan, err := scraper.explainQuery(context.Background(), row)
	require.EqualError(t, err, "query plan exceeds the configured size limit")
	require.Empty(t, plan)

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}
