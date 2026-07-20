// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/DataDog/datadog-agent/pkg/obfuscate"
	"github.com/DataDog/go-sqllexer"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/zap"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/postgresqlreceiver/internal/metadata"
)

type postgresScraper struct {
	cfg                   *Config
	db                    *sql.DB
	mb                    *metadata.MetricsBuilder
	statementsQuery       string
	statementCapabilities postgresStatementCapabilities
	openDB                func(driverName, dsn string) (*sql.DB, error)
	obfuscator            *sqllexer.Obfuscator
	normalizer            *sqllexer.Normalizer
	state                 map[string]postgresStatementState
	queryTextCache        *querymetrics.TTLCache[string, string]
	agentVersion          string
	serverVersion         int
	logger                *zap.Logger
	planCache             *querymetrics.TTLCache[string, string]
	planFailureCache      *querymetrics.TTLCache[string, struct{}]
	planObfuscator        *obfuscate.Obfuscator
}

func newPostgresScraper(settings receiver.Settings, cfg *Config) *postgresScraper {
	return &postgresScraper{
		cfg:          cfg,
		mb:           metadata.NewMetricsBuilder(cfg.QueryMetrics.MetricsBuilderConfig, settings),
		agentVersion: settings.BuildInfo.Version,
		openDB:       sql.Open,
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
		state: make(map[string]postgresStatementState),
		queryTextCache: querymetrics.NewTTLCache[string, string](
			postgresQueryTextCacheCapacity(cfg.QueryMetrics.Limit),
			time.Hour,
		),
		planCache: querymetrics.NewTTLCache[string, string](
			cfg.QueryMetrics.ExplainPlans.CacheSize,
			cfg.QueryMetrics.ExplainPlans.CacheTTL,
		),
		planFailureCache: querymetrics.NewTTLCache[string, struct{}](
			cfg.QueryMetrics.ExplainPlans.CacheSize,
			cfg.QueryMetrics.ExplainPlans.FailureCacheTTL,
		),
		planObfuscator: newPostgresPlanObfuscator(),
	}
}

func (s *postgresScraper) scrape(ctx context.Context) (pmetric.Metrics, error) {
	signals, err := s.collect(ctx, false)
	return signals.Metrics, err
}

func (s *postgresScraper) collect(ctx context.Context, includePlanLogs bool) (querymetrics.Signals, error) {
	if s.db == nil {
		return querymetrics.Signals{}, errors.New("PostgreSQL query metrics scraper is not started")
	}
	scrapeTime := time.Now()
	statements, err := s.readStatementRows(ctx)
	if err != nil {
		return querymetrics.Signals{}, err
	}
	selected := s.selectStatementRows(statements, scrapeTime)
	s.enrichStatementTexts(ctx, selected, includePlanLogs)
	s.identifyStatementRows(selected)
	metrics := s.buildStatementMetrics(selected, scrapeTime)

	logs := plog.NewLogs()
	if includePlanLogs && s.cfg.QueryMetrics.ExplainPlans.Enabled {
		logs = s.collectExplainPlans(ctx, selected, scrapeTime)
	}
	return querymetrics.Signals{Metrics: metrics, Logs: logs}, nil
}
