// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestSQLServerDSNUsesConfiguredDataSource(t *testing.T) {
	cfg := &Config{}
	cfg.DataSource = "sqlserver://configured.example:1433?database=app"

	require.Equal(t, cfg.DataSource, sqlServerDSN(cfg))
}

func TestSQLServerDSNEncodesCredentials(t *testing.T) {
	cfg := &Config{}
	cfg.Server = "db.example.com"
	cfg.Port = 1433
	cfg.Username = "query;comment@example.com"
	cfg.Password = "p@ss;word{}"

	dsn := sqlServerDSN(cfg)
	parsed, err := url.Parse(dsn)
	require.NoError(t, err)
	require.Equal(t, "sqlserver", parsed.Scheme)
	require.Equal(t, "db.example.com:1433", parsed.Host)
	require.Equal(t, cfg.Username, parsed.User.Username())
	password, ok := parsed.User.Password()
	require.True(t, ok)
	require.Equal(t, string(cfg.Password), password)
}

func TestSQLServerClientStart(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	require.NoError(t, err)

	cfg := &Config{}
	cfg.DataSource = "sqlserver://example"
	client := newSQLServerClient(cfg)
	opens := 0
	client.openDB = func(driverName, dsn string) (*sql.DB, error) {
		opens++
		require.Equal(t, "sqlserver", driverName)
		require.Equal(t, cfg.DataSource, dsn)
		return db, nil
	}

	mock.ExpectPing()
	mock.ExpectQuery(regexp.QuoteMeta(sqlServerEngineEditionQuery)).
		WillReturnRows(sqlmock.NewRows([]string{"engine_edition"}).AddRow(5))

	require.NoError(t, client.Start(context.Background(), nil))
	require.Equal(t, 1, opens)
	require.Same(t, db, client.db)
	require.Equal(t, 2, db.Stats().MaxOpenConnections)
	require.Equal(t, 5, client.engineEdition)
	require.True(t, client.azureSQL)

	mock.ExpectClose()
	require.NoError(t, client.Shutdown(context.Background()))
	require.Nil(t, client.db)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSQLServerClientTreatsManagedInstanceAsSQLServer(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	require.NoError(t, err)

	client := newSQLServerClient(&Config{})
	client.openDB = func(string, string) (*sql.DB, error) { return db, nil }
	mock.ExpectPing()
	mock.ExpectQuery(regexp.QuoteMeta(sqlServerEngineEditionQuery)).
		WillReturnRows(sqlmock.NewRows([]string{"engine_edition"}).AddRow(8))

	require.NoError(t, client.Start(context.Background(), nil))
	require.Equal(t, 8, client.engineEdition)
	require.False(t, client.azureSQL)

	mock.ExpectClose()
	require.NoError(t, client.Shutdown(context.Background()))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSQLServerClientStartClosesDatabaseAfterPingFailure(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	require.NoError(t, err)

	client := newSQLServerClient(&Config{})
	client.openDB = func(string, string) (*sql.DB, error) { return db, nil }
	mock.ExpectPing().WillReturnError(errors.New("ping failed"))
	mock.ExpectClose()

	err = client.Start(context.Background(), nil)
	require.ErrorContains(t, err, "connect for SQL Server query collection")
	require.Nil(t, client.db)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSQLServerClientStartClosesDatabaseAfterEngineDetectionFailure(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	require.NoError(t, err)

	client := newSQLServerClient(&Config{})
	client.openDB = func(string, string) (*sql.DB, error) { return db, nil }
	mock.ExpectPing()
	mock.ExpectQuery(regexp.QuoteMeta(sqlServerEngineEditionQuery)).
		WillReturnError(errors.New("query failed"))
	mock.ExpectClose()

	err = client.Start(context.Background(), nil)
	require.ErrorContains(t, err, "detect SQL Server engine edition")
	require.Nil(t, client.db)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSQLServerClientShutdownBeforeStart(t *testing.T) {
	client := newSQLServerClient(&Config{})
	require.NoError(t, client.Shutdown(context.Background()))
}
