// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"time"

	_ "github.com/microsoft/go-mssqldb"
	"go.opentelemetry.io/collector/component"
)

const sqlServerEngineEditionQuery = "/* qc-agent */ SELECT CAST(SERVERPROPERTY('EngineEdition') AS int)"

type sqlServerClient struct {
	cfg           *Config
	db            *sql.DB
	engineEdition int
	azureSQL      bool
	openDB        func(string, string) (*sql.DB, error)
}

func newSQLServerClient(cfg *Config) *sqlServerClient {
	return &sqlServerClient{
		cfg:    cfg,
		openDB: sql.Open,
	}
}

func (c *sqlServerClient) Start(ctx context.Context, _ component.Host) error {
	db, err := c.openDB("sqlserver", sqlServerDSN(c.cfg))
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(5 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return fmt.Errorf("connect for SQL Server query collection: %w", err)
	}

	var engineEdition int
	if err := db.QueryRowContext(ctx, sqlServerEngineEditionQuery).Scan(&engineEdition); err != nil {
		_ = db.Close()
		return fmt.Errorf("detect SQL Server engine edition: %w", err)
	}

	c.db = db
	c.engineEdition = engineEdition
	c.azureSQL = engineEdition == 5
	return nil
}

func (c *sqlServerClient) Shutdown(context.Context) error {
	if c.db == nil {
		return nil
	}
	err := c.db.Close()
	c.db = nil
	return err
}

func sqlServerDSN(cfg *Config) string {
	if cfg.DataSource != "" {
		return cfg.DataSource
	}
	dsn := &url.URL{
		Scheme: "sqlserver",
		User:   url.UserPassword(cfg.Username, string(cfg.Password)),
		Host:   net.JoinHostPort(cfg.Server, strconv.FormatUint(uint64(cfg.Port), 10)),
	}
	return dsn.String()
}

var _ component.Component = (*sqlServerClient)(nil)
