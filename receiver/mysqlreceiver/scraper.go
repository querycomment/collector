// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"

	"github.com/querycomment/collector/receiver/mysqlreceiver/internal/metadata"
)

type mySQLScraper struct {
	cfg                   *Config
	db                    *sql.DB
	mb                    *metadata.MetricsBuilder
	tlsName               string
	statementsQuery       string
	statementCapabilities mysqlStatementCapabilities
	agentVersion          string
	openDB                func(string, string) (*sql.DB, error)
	state                 map[mySQLStatementKey]mySQLStatementState
}

func newMySQLScraper(settings receiver.Settings, cfg *Config) *mySQLScraper {
	return &mySQLScraper{
		cfg:          cfg,
		mb:           metadata.NewMetricsBuilder(cfg.QueryMetrics.MetricsBuilderConfig, settings),
		agentVersion: settings.BuildInfo.Version,
		openDB:       sql.Open,
		state:        make(map[mySQLStatementKey]mySQLStatementState),
	}
}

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

	var version string
	_ = db.QueryRowContext(ctx, "/* qc-agent */ SELECT VERSION()").Scan(&version)
	s.statementCapabilities = mysqlStatementCapabilitiesForVersion(version)
	s.statementsQuery = mysqlStatementsQuery(
		s.statementCapabilities,
		s.cfg.QueryMetrics.CandidateLimit,
		s.cfg.QueryMetrics.LookbackTime,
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

func (s *mySQLScraper) scrape(ctx context.Context) (pmetric.Metrics, error) {
	if s.db == nil {
		return pmetric.NewMetrics(), errors.New("MySQL query metrics scraper is not started")
	}
	scrapeTime := time.Now()
	statements, err := s.readTopStatementRows(ctx)
	if err != nil {
		return pmetric.NewMetrics(), err
	}
	return s.buildStatementMetrics(statements, scrapeTime), nil
}
