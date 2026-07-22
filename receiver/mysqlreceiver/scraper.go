// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/mysqlreceiver/internal/metadata"
)

type mySQLScraper struct {
	cfg                   *Config
	client                *mySQLClient
	statementStore        *querymetrics.SnapshotStore[mySQLStatementRow]
	mb                    *metadata.MetricsBuilder
	statementCapabilities mysqlStatementCapabilities
	statementsQuery       string
	statementState        map[mySQLStatementKey]mySQLStatementState
}

func newMySQLScraper(
	settings receiver.Settings,
	cfg *Config,
	client *mySQLClient,
	statementStore *querymetrics.SnapshotStore[mySQLStatementRow],
) *mySQLScraper {
	return &mySQLScraper{
		cfg:            cfg,
		client:         client,
		statementStore: statementStore,
		mb:             metadata.NewMetricsBuilder(cfg.QueryMetrics.MetricsBuilderConfig, settings),
		statementState: make(map[mySQLStatementKey]mySQLStatementState),
	}
}

func (s *mySQLScraper) start(ctx context.Context, _ component.Host) error {
	if s.client == nil || s.client.db == nil {
		return errors.New("MySQL query metrics scraper is not started")
	}
	s.statementCapabilities = mysqlStatementCapabilitiesForVersion(s.client.version)
	s.statementsQuery = mysqlStatementsQuery(
		s.statementCapabilities,
		s.cfg.QueryMetrics.CandidateLimit,
		s.cfg.QueryMetrics.LookbackTime,
	)
	return nil
}

func (s *mySQLScraper) scrape(ctx context.Context) (pmetric.Metrics, error) {
	if s.client == nil || s.client.db == nil || s.statementsQuery == "" {
		return pmetric.NewMetrics(), errors.New("MySQL query metrics scraper is not started")
	}
	scrapeTime := time.Now()
	statements, err := s.readTopStatementRows(ctx)
	if err != nil {
		return pmetric.NewMetrics(), err
	}
	if s.statementStore != nil {
		s.statementStore.Publish(statements, scrapeTime)
	}
	return s.buildStatementMetrics(statements, scrapeTime), nil
}

func (s *mySQLScraper) buildStatementMetrics(rows []mySQLStatementRow, scrapeTime time.Time) pmetric.Metrics {
	timestamp := pcommon.NewTimestampFromTime(scrapeTime)
	for i := range rows {
		rows[i].record(s.mb, timestamp, s.statementCapabilities)
	}
	return s.mb.Emit()
}
