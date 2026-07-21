// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"
	"database/sql"
	"fmt"
	"sync/atomic"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	"go.opentelemetry.io/collector/component"
)

var tlsConfigCounter atomic.Uint64

type mySQLClient struct {
	cfg     *Config
	db      *sql.DB
	tlsName string
	version string
	openDB  func(string, string) (*sql.DB, error)
}

func newMySQLClient(cfg *Config) *mySQLClient {
	return &mySQLClient{
		cfg:    cfg,
		openDB: sql.Open,
	}
}

func (s *mySQLClient) Start(ctx context.Context, _ component.Host) error {
	dsn, err := s.dsn(ctx)
	if err != nil {
		return err
	}
	db, err := s.openDB("mysql", dsn)
	if err != nil {
		s.deregisterTLS()
		return err
	}
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(5 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		s.deregisterTLS()
		return fmt.Errorf("connect for MySQL query collection: %w", err)
	}

	var version string
	_ = db.QueryRowContext(ctx, "/* qc-agent */ SELECT VERSION()").Scan(&version)
	s.version = version
	s.db = db
	return nil
}

func (s *mySQLClient) Shutdown(context.Context) error {
	var err error
	if s.db != nil {
		err = s.db.Close()
		s.db = nil
	}
	s.deregisterTLS()
	return err
}

func (s *mySQLClient) dsn(ctx context.Context) (string, error) {
	tlsConfig, err := s.cfg.TLS.LoadTLSConfig(ctx)
	if err != nil {
		return "", fmt.Errorf("load MySQL TLS config: %w", err)
	}
	tlsConfigName := ""
	if tlsConfig != nil {
		name := fmt.Sprintf("querycomment-%d", tlsConfigCounter.Add(1))
		if err := mysql.RegisterTLSConfig(name, tlsConfig); err != nil {
			return "", fmt.Errorf("register MySQL TLS config: %w", err)
		}
		s.tlsName = name
		tlsConfigName = name
	}

	driverConfig := mysql.Config{
		User:                 s.cfg.Username,
		Passwd:               string(s.cfg.Password),
		Net:                  string(s.cfg.Transport),
		Addr:                 s.cfg.Endpoint,
		DBName:               s.cfg.Database,
		AllowNativePasswords: s.cfg.AllowNativePasswords,
		TLS:                  tlsConfig,
		TLSConfig:            tlsConfigName,
	}
	return driverConfig.FormatDSN(), nil
}

func (s *mySQLClient) deregisterTLS() {
	if s.tlsName == "" {
		return
	}
	mysql.DeregisterTLSConfig(s.tlsName)
	s.tlsName = ""
}

var _ component.Component = (*mySQLClient)(nil)
