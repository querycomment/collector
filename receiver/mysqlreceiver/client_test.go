// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"
	"database/sql"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	mysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestMySQLClientStartOwnsSharedConnection(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	require.NoError(t, err)

	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = "db.example.com:3306"
	cfg.Username = "querycomment"
	cfg.Database = "app"
	cfg.TLS.Insecure = true
	cfg.QueryMetrics.Enabled = true

	client := newMySQLClient(cfg)
	opens := 0
	client.openDB = func(driverName string, dsn string) (*sql.DB, error) {
		opens++
		require.Equal(t, "mysql", driverName)
		parsed, err := mysql.ParseDSN(dsn)
		require.NoError(t, err)
		require.Equal(t, cfg.Username, parsed.User)
		require.Equal(t, cfg.Database, parsed.DBName)
		return db, nil
	}

	mock.ExpectPing()
	mock.ExpectQuery(regexp.QuoteMeta("/* qc-agent */ SELECT VERSION()")).
		WillReturnRows(sqlmock.NewRows([]string{"version"}).AddRow("8.4.0"))

	require.NoError(t, client.Start(context.Background(), nil))
	require.Equal(t, 1, opens)
	require.Equal(t, 2, db.Stats().MaxOpenConnections)
	require.Equal(t, "8.4.0", client.version)

	mock.ExpectClose()
	require.NoError(t, client.Shutdown(context.Background()))
	require.NoError(t, mock.ExpectationsWereMet())
}
