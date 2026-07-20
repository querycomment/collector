// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"database/sql"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/receiver"
)

func TestStartBuildsQueryForServerVersion(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	require.NoError(t, err)
	mock.ExpectPing()
	mock.ExpectQuery(`/\* qc-agent \*/ SELECT current_setting`).WillReturnRows(
		sqlmock.NewRows([]string{"server_version_num"}).AddRow(170000),
	)
	mock.ExpectQuery("(?s)SELECT attribute.attname.*pg_stat_statements").WillReturnRows(
		postgresCapabilityRows(true, true),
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
	require.True(t, scraper.statementCapabilities.WALStats)
	mock.ExpectClose()
	require.NoError(t, scraper.shutdown(context.Background()))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestDiscoverPostgresStatementCapabilitiesUsesExtensionColumns(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	mock.ExpectQuery("(?s)SELECT attribute.attname.*pg_stat_statements").WillReturnRows(
		postgresCapabilityRows(false, false),
	)

	capabilities, err := discoverPostgresStatementCapabilities(context.Background(), db)
	require.NoError(t, err)
	require.Equal(t, "pgss.total_time", capabilities.TotalTime)
	require.Equal(t, "pgss.blk_read_time", capabilities.ReadTime)
	require.False(t, capabilities.WALStats)
	query := postgresStatementsQuery(capabilities)
	require.Contains(t, query, "pgss.total_time")
	require.NotContains(t, query, "total_exec_time")
	require.NotContains(t, query, "wal_records")

	mock.ExpectClose()
	require.NoError(t, db.Close())
	require.NoError(t, mock.ExpectationsWereMet())
}

func postgresCapabilityRows(modern, version17 bool) *sqlmock.Rows {
	rows := sqlmock.NewRows([]string{"attname"})
	if modern {
		for _, column := range []string{
			"total_exec_time", "mean_exec_time", "min_exec_time", "max_exec_time", "stddev_exec_time",
		} {
			rows.AddRow(column)
		}
	} else {
		for _, column := range []string{"total_time", "mean_time", "min_time", "max_time", "stddev_time"} {
			rows.AddRow(column)
		}
	}
	if version17 {
		rows.AddRow("shared_blk_read_time").AddRow("shared_blk_write_time")
	} else {
		rows.AddRow("blk_read_time").AddRow("blk_write_time")
	}
	if modern {
		rows.AddRow("wal_records").AddRow("wal_bytes")
		rows.AddRow("wal_fpi")
		for _, column := range []string{
			"total_plan_time", "mean_plan_time", "min_plan_time", "max_plan_time", "stddev_plan_time",
		} {
			rows.AddRow(column)
		}
	}
	return rows
}
