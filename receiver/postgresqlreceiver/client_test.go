// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"database/sql"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/config/confignet"
	"go.opentelemetry.io/collector/config/configtls"
)

func TestPostgreSQLConnectionStringMatchesUpstream(t *testing.T) {
	cfg := postgreSQLConfig{
		username: "querycomment",
		password: "secret",
		database: "app",
		address: confignet.AddrConfig{
			Endpoint:  "db.example.com:5432",
			Transport: confignet.TransportTypeTCP,
		},
		tls: configtls.ClientConfig{
			Config: configtls.Config{
				CAFile:   "/tls/ca.pem",
				KeyFile:  "/tls/client-key.pem",
				CertFile: "/tls/client-cert.pem",
			},
		},
	}

	connectionString, err := cfg.ConnectionString()
	require.NoError(t, err)
	require.Equal(t,
		"port=5432 host=db.example.com user=querycomment password=secret dbname=app "+
			"sslmode='verify-full' sslrootcert='/tls/ca.pem' sslkey='/tls/client-key.pem' sslcert='/tls/client-cert.pem'",
		connectionString,
	)
}

func TestPostgreSQLConnectionStringSupportsUnixSocket(t *testing.T) {
	cfg := postgreSQLConfig{
		username: "querycomment",
		database: "app",
		address: confignet.AddrConfig{
			Endpoint:  "var/run/postgresql:5432",
			Transport: confignet.TransportTypeUnix,
		},
		tls: configtls.ClientConfig{Insecure: true},
	}

	connectionString, err := cfg.ConnectionString()
	require.NoError(t, err)
	require.Equal(t,
		"port=5432 host=/var/run/postgresql user=querycomment password= dbname=app sslmode='disable'",
		connectionString,
	)
}

func TestPostgreSQLConnectionStringSupportsTLSWithoutVerification(t *testing.T) {
	cfg := postgreSQLConfig{
		address: confignet.AddrConfig{Endpoint: "db.example.com:5432"},
		tls:     configtls.ClientConfig{InsecureSkipVerify: true},
	}

	connectionString, err := cfg.ConnectionString()
	require.NoError(t, err)
	require.Contains(t, connectionString, "dbname=postgres sslmode='require'")
}

func TestOpenPostgreSQLDBUsesUpstreamConnector(t *testing.T) {
	db, err := openPostgreSQLDB(postgreSQLConfig{
		username: "querycomment",
		password: "secret",
		address: confignet.AddrConfig{
			Endpoint:  "db.example.com:5432",
			Transport: confignet.TransportTypeTCP,
		},
		tls: configtls.ClientConfig{Insecure: true},
	}, "app")
	require.NoError(t, err)
	require.NoError(t, db.Close())
}

func TestPostgresClientStartOwnsSharedConnection(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	require.NoError(t, err)

	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = "db.example.com:5432"
	cfg.Username = "querycomment"
	cfg.Databases = []string{"app"}
	cfg.Insecure = true
	client := newPostgresClient(cfg)
	opens := 0
	client.openDB = func(connectionConfig postgreSQLConfig, database string) (*sql.DB, error) {
		opens++
		require.Equal(t, cfg.Username, connectionConfig.username)
		require.Equal(t, cfg.Endpoint, connectionConfig.address.Endpoint)
		require.Equal(t, "app", database)
		return db, nil
	}

	mock.ExpectPing()
	mock.ExpectQuery(regexp.QuoteMeta(postgresServerMetadataQuery)).WillReturnRows(
		sqlmock.NewRows([]string{"server_version_num", "database_id", "database_name"}).
			AddRow(170000, int64(42), "app"),
	)

	require.NoError(t, client.Start(context.Background(), nil))
	require.Equal(t, 1, opens)
	require.Equal(t, 2, db.Stats().MaxOpenConnections)
	require.Equal(t, 170000, client.serverVersion)
	require.Equal(t, int64(42), client.databaseID)
	require.Equal(t, "app", client.databaseName)

	mock.ExpectClose()
	require.NoError(t, client.Shutdown(context.Background()))
	require.Nil(t, client.db)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPostgresClientClosesConnectionWhenMetadataFails(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	require.NoError(t, err)

	cfg := createDefaultConfig().(*Config)
	cfg.Endpoint = "db.example.com:5432"
	cfg.Databases = []string{"app"}
	client := newPostgresClient(cfg)
	client.openDB = func(postgreSQLConfig, string) (*sql.DB, error) {
		return db, nil
	}

	mock.ExpectPing()
	mock.ExpectQuery(regexp.QuoteMeta(postgresServerMetadataQuery)).
		WillReturnError(context.DeadlineExceeded)
	mock.ExpectClose()

	require.ErrorContains(t, client.Start(context.Background(), nil), "read PostgreSQL server metadata")
	require.Nil(t, client.db)
	require.NoError(t, mock.ExpectationsWereMet())
}
