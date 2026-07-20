// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"database/sql"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/receiver"
)

func TestStartDetectsCapabilitiesOnce(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	require.NoError(t, err)
	mock.ExpectPing()
	mock.ExpectQuery(regexp.QuoteMeta("/* qc-agent */ SELECT CAST(SERVERPROPERTY('EngineEdition') AS int)")).
		WillReturnRows(sqlmock.NewRows([]string{"engine_edition"}).AddRow(5))
	mock.ExpectQuery(regexp.QuoteMeta("/* qc-agent */ SELECT TOP 0 * FROM sys.dm_exec_query_stats")).
		WillReturnRows(sqlmock.NewRows([]string{"execution_count", "total_elapsed_time", "total_rows"}))

	cfg := createDefaultConfig().(*Config)
	cfg.DataSource = "sqlserver://example"
	scraper := newSQLServerScraper(receiver.Settings{}, cfg)
	scraper.openDB = func(driver, dsn string) (*sql.DB, error) {
		require.Equal(t, "sqlserver", driver)
		require.Equal(t, "sqlserver://example", dsn)
		return db, nil
	}
	require.NoError(t, scraper.start(context.Background(), nil))
	require.True(t, scraper.azureSQL)
	require.Equal(t, []string{"execution_count", "total_elapsed_time", "total_rows"}, scraper.statementQuery.fields)
	require.NotContains(t, scraper.statementQuery.text, "sys.dm_exec_plan_attributes")
	require.Contains(t, scraper.statementQuery.text, "DB_ID() AS database_id")
	require.Contains(t, scraper.statementQuery.text, "DB_NAME(candidates.database_id)")
	require.Contains(t, scraper.statementQuery.text, "<unknown database ")
	mock.ExpectClose()
	require.NoError(t, scraper.shutdown(context.Background()))
	require.NoError(t, mock.ExpectationsWereMet())
}
