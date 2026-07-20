// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	"go.opentelemetry.io/collector/component"
)

var tlsConfigCounter atomic.Uint64

func (s *mySQLScraper) start(ctx context.Context, _ component.Host) error {
	dsn, err := s.mySQLDSN(ctx)
	if err != nil {
		return err
	}
	db, err := s.openDB("mysql", dsn)
	if err != nil {
		s.deregisterTLS()
		return err
	}
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(5 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		s.deregisterTLS()
		return fmt.Errorf("connect for MySQL query metrics: %w", err)
	}
	// Version detection is cached for the lifetime of the scraper. The
	// standard query remains the safe fallback if the version cannot be read.
	var version string
	if err := db.QueryRowContext(ctx, "/* qc-agent */ SELECT VERSION()").Scan(&version); err == nil {
		s.version = version
	}
	s.statementCapabilities = mysqlStatementCapabilitiesForVersion(s.version)
	if capabilities, err := discoverMySQLDigestCapabilities(ctx, db); err == nil {
		s.statementCapabilities = capabilities
	} else if s.logger != nil {
		s.logger.Debug("MySQL digest capability lookup failed; using conservative version fallback")
	}
	s.statementsQuery = mysqlStatementsQuery(
		s.statementCapabilities,
		s.cfg.QueryMetrics.CandidateLimit,
	)
	s.db = db
	return nil
}

func (s *mySQLScraper) shutdown(context.Context) error {
	var err error
	if s.db != nil {
		err = s.db.Close()
	}
	s.deregisterTLS()
	return err
}

func (s *mySQLScraper) mySQLDSN(ctx context.Context) (string, error) {
	driverConfig := mysql.NewConfig()
	driverConfig.Net = string(s.cfg.Transport)
	driverConfig.Addr = s.cfg.Endpoint
	driverConfig.User = s.cfg.Username
	driverConfig.Passwd = string(s.cfg.Password)
	driverConfig.DBName = s.cfg.Database
	driverConfig.ParseTime = true
	driverConfig.Timeout = 5 * time.Second
	driverConfig.AllowNativePasswords = s.cfg.AllowNativePasswords

	if !s.cfg.TLS.Insecure {
		tlsConfig, err := s.cfg.TLS.LoadTLSConfig(ctx)
		if err != nil {
			return "", fmt.Errorf("load MySQL TLS config: %w", err)
		}
		s.tlsName = fmt.Sprintf("querycomment-%d", tlsConfigCounter.Add(1))
		if err := mysql.RegisterTLSConfig(s.tlsName, tlsConfig); err != nil {
			return "", fmt.Errorf("register MySQL TLS config: %w", err)
		}
		driverConfig.TLSConfig = s.tlsName
	}
	return driverConfig.FormatDSN(), nil
}

func (s *mySQLScraper) deregisterTLS() {
	if s.tlsName == "" {
		return
	}
	mysql.DeregisterTLSConfig(s.tlsName)
	s.tlsName = ""
}
