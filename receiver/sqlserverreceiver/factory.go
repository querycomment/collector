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
	"github.com/querycomment/collector/receiver/sqlserverreceiver/internal/metadata"
)

var queryScraperType = component.MustNewType("sqlserverquery")

func NewFactory() receiver.Factory {
	return receiver.NewFactory(
		metadata.Type,
		createDefaultConfig,
		receiver.WithMetrics(createMetricsReceiver, metadata.MetricsStability),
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
	base, err := upstream.NewFactory().CreateMetrics(ctx, settings, &cfg.Config, next)
	if err != nil || !cfg.QueryMetrics.Enabled {
		return base, err
	}

	client := newSQLServerClient(cfg)
	queryScraper := newSQLServerScraper(settings, cfg, client)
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
	return receiverutil.NewCompositeMetrics(base, client, queries), nil
}
