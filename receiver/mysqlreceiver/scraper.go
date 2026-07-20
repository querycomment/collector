// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/DataDog/datadog-agent/pkg/obfuscate"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/zap"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/mysqlreceiver/internal/metadata"
)

type mySQLScraper struct {
	cfg                   *Config
	db                    *sql.DB
	mb                    *metadata.MetricsBuilder
	tlsName               string
	version               string
	statementsQuery       string
	statementCapabilities mysqlStatementCapabilities
	agentVersion          string
	openDB                func(string, string) (*sql.DB, error)
	logger                *zap.Logger
	state                 map[string]mySQLStatementState
	planCache             *querymetrics.TTLCache[string, string]
	planFailureCache      *querymetrics.TTLCache[string, struct{}]
	planObfuscator        *obfuscate.Obfuscator
}

func newMySQLScraper(settings receiver.Settings, cfg *Config) *mySQLScraper {
	return &mySQLScraper{
		cfg:          cfg,
		mb:           metadata.NewMetricsBuilder(cfg.QueryMetrics.MetricsBuilderConfig, settings),
		agentVersion: settings.BuildInfo.Version,
		openDB:       sql.Open,
		logger:       settings.Logger,
		state:        make(map[string]mySQLStatementState),
		planCache: querymetrics.NewTTLCache[string, string](
			cfg.QueryMetrics.ExplainPlans.CacheSize,
			cfg.QueryMetrics.ExplainPlans.CacheTTL,
		),
		planFailureCache: querymetrics.NewTTLCache[string, struct{}](
			cfg.QueryMetrics.ExplainPlans.CacheSize,
			cfg.QueryMetrics.ExplainPlans.FailureCacheTTL,
		),
		planObfuscator: obfuscate.NewObfuscator(mysqlPlanObfuscatorConfig),
	}
}

func (s *mySQLScraper) scrape(ctx context.Context) (pmetric.Metrics, error) {
	signals, err := s.collect(ctx, false)
	return signals.Metrics, err
}

func (s *mySQLScraper) collect(ctx context.Context, includePlanLogs bool) (querymetrics.Signals, error) {
	if s.db == nil {
		return querymetrics.Signals{}, errors.New("MySQL query metrics scraper is not started")
	}
	scrapeTime := time.Now()
	statements, err := s.readStatementRows(ctx)
	if err != nil {
		return querymetrics.Signals{}, err
	}
	selected := s.selectStatementRows(statements, scrapeTime)
	metrics := s.buildStatementMetrics(selected, scrapeTime)

	logs := plog.NewLogs()
	if includePlanLogs && s.cfg.QueryMetrics.ExplainPlans.Enabled {
		logs = s.collectExplainPlans(ctx, selected, scrapeTime)
	}
	return querymetrics.Signals{Metrics: metrics, Logs: logs}, nil
}
