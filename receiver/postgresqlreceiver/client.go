// Copyright The OpenTelemetry Authors
// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"time"

	"github.com/lib/pq"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/confignet"
	"go.opentelemetry.io/collector/config/configtls"
)

const defaultPostgreSQLDatabase = "postgres"

const postgresServerMetadataQuery = `/* qc-agent */
SELECT
  current_setting('server_version_num')::int,
  database.oid::bigint,
  database.datname
FROM pg_catalog.pg_database AS database
WHERE database.datname = pg_catalog.current_database()`

type postgresClient struct {
	cfg           *Config
	db            *sql.DB
	serverVersion int
	databaseID    int64
	databaseName  string
	openDB        func(postgreSQLConfig, string) (*sql.DB, error)
}

func newPostgresClient(cfg *Config) *postgresClient {
	return &postgresClient{
		cfg:    cfg,
		openDB: openPostgreSQLDB,
	}
}

func (c *postgresClient) Start(ctx context.Context, _ component.Host) error {
	db, err := c.openDB(postgreSQLConfig{
		username: c.cfg.Username,
		password: string(c.cfg.Password),
		address:  c.cfg.AddrConfig,
		tls:      c.cfg.ClientConfig,
	}, c.cfg.Databases[0])
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(5 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return fmt.Errorf("connect for PostgreSQL query collection: %w", err)
	}

	var serverVersion int
	var databaseID int64
	var databaseName string
	if err := db.QueryRowContext(ctx, postgresServerMetadataQuery).Scan(&serverVersion, &databaseID, &databaseName); err != nil {
		_ = db.Close()
		return fmt.Errorf("read PostgreSQL server metadata: %w", err)
	}

	c.db = db
	c.serverVersion = serverVersion
	c.databaseID = databaseID
	c.databaseName = databaseName
	return nil
}

func (c *postgresClient) Shutdown(context.Context) error {
	if c.db == nil {
		return nil
	}
	err := c.db.Close()
	c.db = nil
	return err
}

// The connection construction below is vendored from the OpenTelemetry
// PostgreSQL receiver v0.153.0. Keep it aligned with the upstream
// postgreSQLConfig.ConnectionString and getDB implementations.
type postgreSQLConfig struct {
	username string
	password string
	database string
	address  confignet.AddrConfig
	tls      configtls.ClientConfig
}

func sslConnectionString(tls configtls.ClientConfig) string {
	if tls.Insecure {
		return "sslmode='disable'"
	}

	conn := ""

	if tls.InsecureSkipVerify {
		conn += "sslmode='require'"
	} else {
		conn += "sslmode='verify-full'"
	}

	if tls.CAFile != "" {
		conn += fmt.Sprintf(" sslrootcert='%s'", tls.CAFile)
	}

	if tls.KeyFile != "" {
		conn += fmt.Sprintf(" sslkey='%s'", tls.KeyFile)
	}

	if tls.CertFile != "" {
		conn += fmt.Sprintf(" sslcert='%s'", tls.CertFile)
	}

	return conn
}

func (c postgreSQLConfig) ConnectionString() (string, error) {
	database := defaultPostgreSQLDatabase
	if c.database != "" {
		database = c.database
	}

	host, port, err := net.SplitHostPort(c.address.Endpoint)
	if err != nil {
		return "", err
	}

	if c.address.Transport == confignet.TransportTypeUnix {
		host = "/" + host
	}

	return fmt.Sprintf("port=%s host=%s user=%s password=%s dbname=%s %s", port, host, c.username, c.password, database, sslConnectionString(c.tls)), nil
}

func openPostgreSQLDB(cfg postgreSQLConfig, database string) (*sql.DB, error) {
	if database != "" {
		cfg.database = database
	}
	connectionString, err := cfg.ConnectionString()
	if err != nil {
		return nil, err
	}
	conn, err := pq.NewConnector(connectionString)
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(conn), nil
}

var _ component.Component = (*postgresClient)(nil)
