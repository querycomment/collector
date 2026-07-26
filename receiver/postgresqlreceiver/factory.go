// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"

	upstream "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/postgresqlreceiver"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/scraper"
	"go.opentelemetry.io/collector/scraper/scraperhelper"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/internal/receiverutil"
	"github.com/querycomment/collector/internal/sharedcomponent"
	"github.com/querycomment/collector/receiver/postgresqlreceiver/internal/metadata"
)

type postgresStateKey struct{ id component.ID }

type postgresSharedState struct {
	client     *postgresClient
	statements *querymetrics.SnapshotStore[postgresStatementRow]
}

var (
	queryScraperType     = component.MustNewType("postgresqlquery")
	queryPlanScraperType = component.MustNewType("postgresqlqueryplan")
	postgresStates       = sharedcomponent.NewMap[postgresStateKey, *postgresSharedState]()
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
	next = querymetrics.NewResourceMetricsConsumer(next, "postgresql", cfg.ServiceName, settings)
	upstreamFactory := upstream.NewFactory()
	base, err := upstreamFactory.CreateMetrics(ctx, receiverutil.SettingsWithType(settings, upstreamFactory.Type()), &cfg.Config, next)
	if err != nil || !cfg.QueryMetrics.Enabled {
		return base, err
	}

	state, err := loadPostgresState(settings, cfg)
	if err != nil {
		return nil, err
	}
	var statementStore *querymetrics.SnapshotStore[postgresStatementRow]
	if cfg.QueryMetrics.ExplainPlans.Enabled {
		statementStore = state.Unwrap().statements
	}
	queryScraper := newPostgresScraper(settings, cfg, state.Unwrap().client, statementStore)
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
	next = querymetrics.NewResourceLogsConsumer(next, "postgresql", cfg.ServiceName, settings)

	state, err := loadPostgresState(settings, cfg)
	if err != nil {
		return nil, err
	}
	planScraper := newPostgresPlanScraper(settings, cfg, state.Unwrap().client, state.Unwrap().statements)
	s, err := scraper.NewLogs(
		planScraper.scrape,
		scraper.WithStart(planScraper.start),
	)
	if err != nil {
		return nil, err
	}
	planControllerConfig := postgresPlanControllerConfig(cfg)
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

func postgresPlanControllerConfig(cfg *Config) scraperhelper.ControllerConfig {
	controllerConfig := cfg.ControllerConfig
	controllerConfig.CollectionInterval = cfg.QueryMetrics.ExplainPlans.CollectionInterval
	return controllerConfig
}

func loadPostgresState(
	settings receiver.Settings,
	cfg *Config,
) (*sharedcomponent.Component[*postgresSharedState], error) {
	key := postgresStateKey{id: settings.ID}
	return postgresStates.LoadOrStore(key, func() (*postgresSharedState, error) {
		var statements *querymetrics.SnapshotStore[postgresStatementRow]
		if cfg.QueryMetrics.ExplainPlans.Enabled {
			statements = querymetrics.NewSnapshotStore[postgresStatementRow]()
		}
		return &postgresSharedState{
			client:     newPostgresClient(cfg),
			statements: statements,
		}, nil
	})
}

func (s *postgresSharedState) Start(ctx context.Context, host component.Host) error {
	return s.client.Start(ctx, host)
}

func (s *postgresSharedState) Shutdown(ctx context.Context) error {
	return s.client.Shutdown(ctx)
}

var _ component.Component = (*postgresSharedState)(nil)
