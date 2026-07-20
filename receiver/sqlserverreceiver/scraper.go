// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/DataDog/go-sqllexer"
	_ "github.com/microsoft/go-mssqldb"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/zap"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/sqlserverreceiver/internal/metadata"
)

type sqlServerScraper struct {
	cfg                    *Config
	db                     *sql.DB
	mb                     *metadata.MetricsBuilder
	openDB                 func(string, string) (*sql.DB, error)
	now                    func() time.Time
	obfuscator             *sqllexer.Obfuscator
	normalizer             *sqllexer.Normalizer
	statementQuery         sqlServerStatementQuery
	state                  map[string]sqlServerStatementState
	azureSQL               bool
	agentVersion           string
	lastCollection         time.Time
	logger                 *zap.Logger
	planCache              *querymetrics.TTLCache[string, string]
	planFailureCache       *querymetrics.TTLCache[string, struct{}]
	obfuscatePlanAttribute sqlServerPlanAttributeObfuscator
}

func newSQLServerScraper(settings receiver.Settings, cfg *Config) *sqlServerScraper {
	return &sqlServerScraper{
		cfg:          cfg,
		mb:           metadata.NewMetricsBuilder(cfg.QueryMetrics.MetricsBuilderConfig, settings),
		agentVersion: settings.BuildInfo.Version,
		openDB:       sql.Open,
		now:          time.Now,
		logger:       settings.Logger,
		obfuscator: sqllexer.NewObfuscator(
			sqllexer.WithReplacePositionalParameter(true),
			sqllexer.WithReplaceBoolean(true),
			sqllexer.WithReplaceNull(true),
		),
		normalizer: sqllexer.NewNormalizer(
			sqllexer.WithCollectCommands(true),
			sqllexer.WithCollectTables(true),
			sqllexer.WithKeepSQLAlias(true),
		),
		state: make(map[string]sqlServerStatementState),
		planCache: querymetrics.NewTTLCache[string, string](
			cfg.QueryMetrics.ExplainPlans.CacheSize,
			cfg.QueryMetrics.ExplainPlans.CacheTTL,
		),
		planFailureCache: querymetrics.NewTTLCache[string, struct{}](
			cfg.QueryMetrics.ExplainPlans.CacheSize,
			cfg.QueryMetrics.ExplainPlans.FailureCacheTTL,
		),
		obfuscatePlanAttribute: newSQLServerPlanAttributeObfuscator(),
	}
}

func (s *sqlServerScraper) scrape(ctx context.Context) (pmetric.Metrics, error) {
	signals, err := s.collect(ctx, false)
	return signals.Metrics, err
}

func (s *sqlServerScraper) collect(ctx context.Context, includePlanLogs bool) (querymetrics.Signals, error) {
	if s.db == nil {
		return querymetrics.Signals{}, errors.New("SQL Server query metrics scraper is not started")
	}
	scrapeTime := s.now()
	statementRows, err := s.readStatementRows(ctx, scrapeTime)
	if err != nil {
		return querymetrics.Signals{}, err
	}
	selected := s.selectStatementRows(statementRows, scrapeTime)
	s.prepareStatementRows(selected)
	metrics := s.buildStatementMetrics(selected, scrapeTime)

	logs := plog.NewLogs()
	if includePlanLogs && s.cfg.QueryMetrics.ExplainPlans.Enabled {
		logs = s.collectExplainPlans(ctx, selected, scrapeTime)
	}
	return querymetrics.Signals{Metrics: metrics, Logs: logs}, nil
}
