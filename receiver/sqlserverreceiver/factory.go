// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"time"

	upstream "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/sqlserverreceiver"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/scraper"
	"go.opentelemetry.io/collector/scraper/scraperhelper"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/internal/receiverutil"
	"github.com/querycomment/collector/internal/sharedcomponent"
	"github.com/querycomment/collector/receiver/sqlserverreceiver/internal/metadata"
)

type sqlServerStateKey struct{ id component.ID }

type sqlServerSharedState struct {
	client     *sqlServerClient
	statements *querymetrics.SnapshotStore[sqlServerStatementRow]
}

var (
	queryScraperType     = component.MustNewType("sqlserverquery")
	queryPlanScraperType = component.MustNewType("sqlserverqueryplan")
	sqlServerStates      = sharedcomponent.NewMap[sqlServerStateKey, *sqlServerSharedState]()
)

func NewFactory() receiver.Factory {
	return receiver.NewFactory(
		metadata.Type,
		createDefaultConfig,
		receiver.WithMetrics(createMetricsReceiver, metadata.MetricsStability),
		receiver.WithLogs(createLogsReceiver, metadata.LogsStability),
	)
}

func createDefaultConfig() component.Config {
	base := upstream.NewFactory().CreateDefaultConfig().(*upstream.Config)
	// One scrape per minute keeps the plan-cache scan cost low; the lookback
	// window scales with the interval, so no recent activity is skipped.
	base.ControllerConfig.CollectionInterval = time.Minute
	return &Config{
		Config:       *base,
		QueryMetrics: defaultQueryMetricsConfig(),
	}
}

func createMetricsReceiver(
	ctx context.Context,
	settings receiver.Settings,
	receiverConfig component.Config,
	next consumer.Metrics,
) (receiver.Metrics, error) {
	cfg := receiverConfig.(*Config)
	next = querymetrics.NewResourceMetricsConsumer(next, "sqlserver", cfg.ServiceName, settings)
	upstreamFactory := upstream.NewFactory()
	base, err := upstreamFactory.CreateMetrics(ctx, receiverutil.SettingsWithType(settings, upstreamFactory.Type()), &cfg.Config, next)
	if err != nil || !cfg.QueryMetrics.Enabled {
		return base, err
	}

	state, err := loadSQLServerState(settings, cfg)
	if err != nil {
		return nil, err
	}
	queryScraper := newSQLServerScraper(settings, cfg, state.Unwrap().client, state.Unwrap().statements)
	s, err := scraper.NewMetrics(
		queryScraper.scrape,
		scraper.WithStart(queryScraper.start),
	)
	if err != nil {
		return nil, err
	}
	queries, err := scraperhelper.NewMetricsController(
		&cfg.ControllerConfig,
		settings,
		next,
		scraperhelper.AddMetricsScraper(queryScraperType, s),
	)
	if err != nil {
		return nil, err
	}
	return receiverutil.NewCompositeMetrics(base, state, queries), nil
}

func createLogsReceiver(
	_ context.Context,
	settings receiver.Settings,
	receiverConfig component.Config,
	next consumer.Logs,
) (receiver.Logs, error) {
	cfg := receiverConfig.(*Config)
	if !cfg.QueryMetrics.Enabled || !cfg.QueryMetrics.ExplainPlans.Enabled {
		return receiverutil.NewCompositeLogs(), nil
	}
	next = querymetrics.NewResourceLogsConsumer(next, "sqlserver", cfg.ServiceName, settings)

	state, err := loadSQLServerState(settings, cfg)
	if err != nil {
		return nil, err
	}
	planScraper := newSQLServerPlanScraper(settings, cfg, state.Unwrap().client, state.Unwrap().statements)
	s, err := scraper.NewLogs(planScraper.scrape)
	if err != nil {
		return nil, err
	}
	planControllerConfig := sqlServerPlanControllerConfig(cfg)
	plans, err := scraperhelper.NewLogsController(
		&planControllerConfig,
		settings,
		next,
		scraperhelper.AddFactoryWithConfig(scraper.NewFactory(
			queryPlanScraperType,
			nil,
			scraper.WithLogs(func(context.Context, scraper.Settings, component.Config) (scraper.Logs, error) {
				return s, nil
			}, metadata.LogsStability),
		), nil),
	)
	if err != nil {
		return nil, err
	}
	return receiverutil.NewCompositeLogs(state, plans), nil
}

func sqlServerPlanControllerConfig(cfg *Config) scraperhelper.ControllerConfig {
	controllerConfig := cfg.ControllerConfig
	controllerConfig.CollectionInterval = cfg.QueryMetrics.ExplainPlans.CollectionInterval
	return controllerConfig
}

func loadSQLServerState(
	settings receiver.Settings,
	cfg *Config,
) (*sharedcomponent.Component[*sqlServerSharedState], error) {
	key := sqlServerStateKey{id: settings.ID}
	return sqlServerStates.LoadOrStore(key, func() (*sqlServerSharedState, error) {
		state := &sqlServerSharedState{client: newSQLServerClient(cfg)}
		if cfg.QueryMetrics.ExplainPlans.Enabled {
			state.statements = querymetrics.NewSnapshotStore[sqlServerStatementRow]()
		}
		return state, nil
	})
}

func (s *sqlServerSharedState) Start(ctx context.Context, host component.Host) error {
	return s.client.Start(ctx, host)
}

func (s *sqlServerSharedState) Shutdown(ctx context.Context) error {
	return s.client.Shutdown(ctx)
}

var _ component.Component = (*sqlServerSharedState)(nil)
