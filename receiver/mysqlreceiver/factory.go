// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"

	upstream "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/mysqlreceiver"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/internal/receiverutil"
	"github.com/querycomment/collector/internal/safelog"
	"github.com/querycomment/collector/internal/sharedcomponent"
	"github.com/querycomment/collector/receiver/mysqlreceiver/internal/metadata"
)

type mysqlQueryReceiverKey struct {
	id     component.ID
	config *Config
}

var mysqlQueryReceivers = sharedcomponent.NewMap[mysqlQueryReceiverKey, *querymetrics.PollingReceiver]()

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
	base.TLS.Insecure = true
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

	queries, err := loadMySQLQueryReceiver(settings, cfg)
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
	// The custom runtime is the sole top-query implementation. Upstream top
	// queries use a separate snapshot and can expose unsanitized diagnostics.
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
	queries, err := loadMySQLQueryReceiver(settings, cfg)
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

func loadMySQLQueryReceiver(
	settings receiver.Settings,
	cfg *Config,
) (*sharedcomponent.Component[*querymetrics.PollingReceiver], error) {
	key := mysqlQueryReceiverKey{id: settings.ID, config: cfg}
	return mysqlQueryReceivers.LoadOrStore(key, func() (*querymetrics.PollingReceiver, error) {
		queryScraper := newMySQLScraper(settings, cfg)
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
