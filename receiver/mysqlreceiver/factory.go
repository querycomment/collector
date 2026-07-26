// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"

	upstream "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/mysqlreceiver"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/scraper"
	"go.opentelemetry.io/collector/scraper/scraperhelper"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/internal/receiverutil"
	"github.com/querycomment/collector/internal/sharedcomponent"
	"github.com/querycomment/collector/receiver/mysqlreceiver/internal/metadata"
)

type mysqlStateKey struct{ id component.ID }

type mySQLSharedState struct {
	client     *mySQLClient
	statements *querymetrics.SnapshotStore[mySQLStatementRow]
}

var (
	queryScraperType     = component.MustNewType("mysqlquery")
	queryPlanScraperType = component.MustNewType("mysqlqueryplan")
	mysqlStates          = sharedcomponent.NewMap[mysqlStateKey, *mySQLSharedState]()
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
	next = querymetrics.NewResourceMetricsConsumer(next, "mysql", cfg.ServiceName, settings)
	upstreamFactory := upstream.NewFactory()
	base, err := upstreamFactory.CreateMetrics(ctx, receiverutil.SettingsWithType(settings, upstreamFactory.Type()), &cfg.Config, next)
	if err != nil || !cfg.QueryMetrics.Enabled {
		return base, err
	}

	state, err := loadMySQLState(settings, cfg)
	if err != nil {
		return nil, err
	}
	var statementStore *querymetrics.SnapshotStore[mySQLStatementRow]
	if cfg.QueryMetrics.ExplainPlans.Enabled {
		statementStore = state.Unwrap().statements
	}
	queryScraper := newMySQLScraper(settings, cfg, state.Unwrap().client, statementStore)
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
	next = querymetrics.NewResourceLogsConsumer(next, "mysql", cfg.ServiceName, settings)

	state, err := loadMySQLState(settings, cfg)
	if err != nil {
		return nil, err
	}
	planScraper := newMySQLPlanScraper(settings, cfg, state.Unwrap().client, state.Unwrap().statements)
	s, err := scraper.NewLogs(
		planScraper.scrape,
	)
	if err != nil {
		return nil, err
	}
	planControllerConfig := mysqlPlanControllerConfig(cfg)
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

func mysqlPlanControllerConfig(cfg *Config) scraperhelper.ControllerConfig {
	controllerConfig := cfg.ControllerConfig
	controllerConfig.CollectionInterval = cfg.QueryMetrics.ExplainPlans.CollectionInterval
	return controllerConfig
}

func loadMySQLState(
	settings receiver.Settings,
	cfg *Config,
) (*sharedcomponent.Component[*mySQLSharedState], error) {
	key := mysqlStateKey{id: settings.ID}
	return mysqlStates.LoadOrStore(key, func() (*mySQLSharedState, error) {
		return &mySQLSharedState{
			client:     newMySQLClient(cfg),
			statements: querymetrics.NewSnapshotStore[mySQLStatementRow](),
		}, nil
	})
}

func (s *mySQLSharedState) Start(ctx context.Context, host component.Host) error {
	return s.client.Start(ctx, host)
}

func (s *mySQLSharedState) Shutdown(ctx context.Context) error {
	return s.client.Shutdown(ctx)
}

var _ component.Component = (*mySQLSharedState)(nil)
