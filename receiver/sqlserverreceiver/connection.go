// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"time"

	"go.opentelemetry.io/collector/component"
)

func (s *sqlServerScraper) start(ctx context.Context, _ component.Host) error {
	db, err := s.openDB("sqlserver", sqlServerDSN(s.cfg))
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(5 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return fmt.Errorf("connect for SQL Server query metrics: %w", err)
	}

	var engineEdition int
	if err := db.QueryRowContext(ctx, "/* qc-agent */ SELECT CAST(SERVERPROPERTY('EngineEdition') AS int)").Scan(&engineEdition); err != nil {
		_ = db.Close()
		return fmt.Errorf("detect SQL Server engine edition: %w", err)
	}
	availableColumns, err := sqlServerQueryStatsColumns(ctx, db)
	if err != nil {
		_ = db.Close()
		return err
	}
	statementQuery, err := newSQLServerStatementQuery(availableColumns, engineEdition == 5)
	if err != nil {
		_ = db.Close()
		return err
	}

	s.db = db
	s.azureSQL = engineEdition == 5
	s.statementQuery = statementQuery
	return nil
}

func (s *sqlServerScraper) shutdown(context.Context) error {
	if s.db == nil {
		return nil
	}
	return s.db.Close()
}

func sqlServerDSN(cfg *Config) string {
	if cfg.DataSource != "" {
		return cfg.DataSource
	}
	// URL userinfo has unambiguous component boundaries and applies the
	// percent-encoding required for credentials containing ADO property
	// separators, braces, or other reserved characters.
	dsn := &url.URL{
		Scheme: "sqlserver",
		User:   url.UserPassword(cfg.Username, string(cfg.Password)),
		Host:   net.JoinHostPort(cfg.Server, strconv.FormatUint(uint64(cfg.Port), 10)),
	}
	return dsn.String()
}
