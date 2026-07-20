// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"

	upstream "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/postgresqlreceiver"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/internal/receiverutil"
	"github.com/querycomment/collector/internal/safelog"
	"github.com/querycomment/collector/internal/sharedcomponent"
	"github.com/querycomment/collector/receiver/postgresqlreceiver/internal/metadata"
)

type postgresQueryReceiverKey struct {
	id     component.ID
	config *Config
}

var postgresQueryReceivers = sharedcomponent.NewMap[postgresQueryReceiverKey, *querymetrics.PollingReceiver]()

func NewFactory() receiver.Factory {
	return receiver.NewFactory(
		metadata.Type,
		createDefaultConfig,
		receiver.WithMetrics(createMetricsReceiver, metadata.MetricsStability),
		receiver.WithLogs(createLogsReceiver, component.StabilityLevelDevelopment),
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
	base, err := upstream.NewFactory().CreateMetrics(ctx, settings, &cfg.Config, next)
	if err != nil || !cfg.QueryMetrics.Enabled {
		return base, err
	}

	queries, err := loadPostgresQueryReceiver(settings, cfg)
	if err != nil {
		return nil, err
	}
	release, err := queries.Unwrap().AcquireMetricsConsumer(next)
	if err != nil {
		_ = queries.Shutdown(ctx)
		return nil, err
	}
	if err := queries.AddReleaseHook(release); err != nil {
		_ = queries.Shutdown(ctx)
		return nil, err
	}
	return receiverutil.NewCompositeMetrics(base, queries), nil
}

func createLogsReceiver(
	ctx context.Context,
	settings receiver.Settings,
	receiverConfig component.Config,
	next consumer.Logs,
) (receiver.Logs, error) {
	cfg := receiverConfig.(*Config)
	upstreamConfig := cfg.Config
	// Top-query logs must come from the custom interval-ranked metrics snapshot.
	upstreamConfig.LogsBuilderConfig.Events.DbServerTopQuery.Enabled = false
	upstreamSettings := settings
	upstreamSettings.Logger = safelog.RedactSQL(settings.Logger)
	base, err := upstream.NewFactory().CreateLogs(ctx, upstreamSettings, &upstreamConfig, next)
	if err != nil {
		return nil, err
	}
	if !cfg.QueryMetrics.ExplainPlans.Enabled {
		return base, nil
	}
	queries, err := loadPostgresQueryReceiver(settings, cfg)
	if err != nil {
		return nil, err
	}
	release, err := queries.Unwrap().AcquireLogsConsumer(next)
	if err != nil {
		_ = queries.Shutdown(ctx)
		return nil, err
	}
	if err := queries.AddReleaseHook(release); err != nil {
		_ = queries.Shutdown(ctx)
		return nil, err
	}
	return receiverutil.NewCompositeLogs(base, queries), nil
}

func loadPostgresQueryReceiver(
	settings receiver.Settings,
	cfg *Config,
) (*sharedcomponent.Component[*querymetrics.PollingReceiver], error) {
	key := postgresQueryReceiverKey{id: settings.ID, config: cfg}
	return postgresQueryReceivers.LoadOrStore(key, func() (*querymetrics.PollingReceiver, error) {
		queryScraper := newPostgresScraper(settings, cfg)
		return querymetrics.NewPollingReceiver(
			settings,
			cfg.ControllerConfig.CollectionInterval,
			queryScraper.start,
			queryScraper.shutdown,
			queryScraper.collect,
			querymetrics.WithInitialDelay(cfg.ControllerConfig.InitialDelay),
			querymetrics.WithCollectionTimeout(cfg.ControllerConfig.Timeout),
		)
	})
}
