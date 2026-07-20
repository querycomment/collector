// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/confignet"
)

func (s *postgresScraper) start(ctx context.Context, _ component.Host) error {
	dsn, err := postgresDSN(s.cfg)
	if err != nil {
		return err
	}
	db, err := s.openDB("postgres", dsn)
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(5 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return fmt.Errorf("connect for PostgreSQL query metrics: %w", err)
	}
	var serverVersion int
	if err := db.QueryRowContext(ctx, "/* qc-agent */ SELECT current_setting('server_version_num')::int").Scan(&serverVersion); err != nil {
		_ = db.Close()
		return fmt.Errorf("read PostgreSQL server version: %w", err)
	}
	capabilities, err := discoverPostgresStatementCapabilities(ctx, db)
	if err != nil {
		_ = db.Close()
		return fmt.Errorf("discover pg_stat_statements capabilities: %w", err)
	}
	s.db = db
	s.serverVersion = serverVersion
	s.applyStatementCapabilities(capabilities)
	return nil
}

func (s *postgresScraper) shutdown(context.Context) error {
	if s.db == nil {
		return nil
	}
	return s.db.Close()
}

func postgresDSN(cfg *Config) (string, error) {
	host, port, err := net.SplitHostPort(cfg.Endpoint)
	if err != nil {
		return "", fmt.Errorf("parse PostgreSQL endpoint: %w", err)
	}
	database := cfg.Databases[0]
	dsn := &url.URL{
		Scheme: "postgresql",
		User:   url.UserPassword(cfg.Username, string(cfg.Password)),
		Host:   net.JoinHostPort(host, port),
		Path:   "/" + database,
	}
	query := dsn.Query()
	if cfg.Transport == confignet.TransportTypeUnix {
		// Match the upstream receiver's host:port to Unix-socket translation.
		// lib/pq accepts the socket directory as a URI query parameter; keeping
		// it out of URL.Host avoids treating the path as a network authority.
		dsn.Host = ""
		query.Set("host", "/"+strings.TrimPrefix(host, "/"))
		query.Set("port", port)
	}
	switch {
	case cfg.Insecure:
		query.Set("sslmode", "disable")
	case cfg.InsecureSkipVerify:
		query.Set("sslmode", "require")
	default:
		query.Set("sslmode", "verify-full")
	}
	if cfg.CAFile != "" {
		query.Set("sslrootcert", cfg.CAFile)
	}
	if cfg.CertFile != "" {
		query.Set("sslcert", cfg.CertFile)
	}
	if cfg.KeyFile != "" {
		query.Set("sslkey", cfg.KeyFile)
	}
	dsn.RawQuery = query.Encode()
	return dsn.String(), nil
}
