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

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/internal/receiverutil"
	"github.com/querycomment/collector/internal/safelog"
	"github.com/querycomment/collector/internal/sharedcomponent"
	"github.com/querycomment/collector/receiver/sqlserverreceiver/internal/metadata"
)

type sqlServerQueryReceiverKey struct {
	id     component.ID
	config *Config
}

var sqlServerQueryReceivers = sharedcomponent.NewMap[sqlServerQueryReceiverKey, *querymetrics.PollingReceiver]()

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
	upstreamConfig := sqlServerUpstreamConfig(cfg)
	base, err := upstream.NewFactory().CreateMetrics(ctx, settings, &upstreamConfig, next)
	if err != nil || !cfg.QueryMetrics.Enabled {
		return base, err
	}

	queries, err := loadSQLServerQueryReceiver(settings, cfg)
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
	// Upstream query samples remain available, but its independent top-query
	// scan is always disabled: it fetches plans before interval top-N selection
	// and contains raw query/row diagnostic paths. Custom plans are the sole
	// db.server.top_query producer. QueryMetrics.ExplainPlans.Enabled is the
	// authoritative custom-event switch; the legacy upstream event toggle is
	// intentionally ignored.
	upstreamConfig := sqlServerUpstreamLogsConfig(cfg)
	upstreamSettings := settings
	upstreamSettings.Logger = safelog.RedactSQL(settings.Logger)
	base, err := upstream.NewFactory().CreateLogs(ctx, upstreamSettings, &upstreamConfig, next)
	if err != nil {
		return nil, err
	}
	if !cfg.QueryMetrics.ExplainPlans.Enabled {
		return base, nil
	}

	queries, err := loadSQLServerQueryReceiver(settings, cfg)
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

func sqlServerUpstreamLogsConfig(cfg *Config) upstream.Config {
	upstreamConfig := sqlServerUpstreamConfig(cfg)
	upstreamConfig.LogsBuilderConfig.Events.DbServerTopQuery.Enabled = false
	return upstreamConfig
}

// sqlServerUpstreamConfig gives the pinned upstream receiver the same safe URL
// used by the custom scraper. The upstream implementation otherwise rebuilds
// discrete fields as an unescaped ADO property string. Supplied datasources are
// preserved exactly.
func sqlServerUpstreamConfig(cfg *Config) upstream.Config {
	upstreamConfig := cfg.Config
	if upstreamConfig.DataSource != "" || upstreamConfig.Server == "" ||
		upstreamConfig.Username == "" || string(upstreamConfig.Password) == "" || upstreamConfig.Port == 0 {
		return upstreamConfig
	}

	upstreamConfig.DataSource = sqlServerDSN(cfg)
	upstreamConfig.Server = ""
	upstreamConfig.Username = ""
	upstreamConfig.Password = ""
	upstreamConfig.Port = 0
	return upstreamConfig
}

func loadSQLServerQueryReceiver(
	settings receiver.Settings,
	cfg *Config,
) (*sharedcomponent.Component[*querymetrics.PollingReceiver], error) {
	key := sqlServerQueryReceiverKey{id: settings.ID, config: cfg}
	return sqlServerQueryReceivers.LoadOrStore(key, func() (*querymetrics.PollingReceiver, error) {
		queryScraper := newSQLServerScraper(settings, cfg)
		return querymetrics.NewPollingReceiver(
			settings,
			cfg.ControllerConfig.CollectionInterval,
			queryScraper.start,
			queryScraper.shutdown,
			queryScraper.collect,
			querymetrics.WithInitialDelay(cfg.ControllerConfig.InitialDelay),
			querymetrics.WithCollectionTimeout(sqlServerCollectionTimeout(cfg)),
		)
	})
}

func sqlServerCollectionTimeout(cfg *Config) time.Duration {
	if cfg.ControllerConfig.Timeout != 0 {
		return cfg.ControllerConfig.Timeout
	}
	// The upstream controller's documented default is one collection interval.
	// Preserve that bound for the custom DMV scan when no override is set.
	return cfg.ControllerConfig.CollectionInterval
}
