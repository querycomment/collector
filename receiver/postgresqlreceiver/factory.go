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
	"github.com/querycomment/collector/receiver/postgresqlreceiver/internal/metadata"
)

var queryScraperType = component.MustNewType("postgresqlquery")

func NewFactory() receiver.Factory {
	return receiver.NewFactory(
		metadata.Type,
		createDefaultConfig,
		receiver.WithMetrics(createMetricsReceiver, metadata.MetricsStability),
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
	base, err := upstream.NewFactory().CreateMetrics(ctx, settings, &cfg.Config, next)
	if err != nil || !cfg.QueryMetrics.Enabled {
		return base, err
	}

	queryScraper := newPostgresScraper(settings, cfg)
	s, err := scraper.NewMetrics(
		queryScraper.scrape,
		scraper.WithStart(queryScraper.start),
		scraper.WithShutdown(queryScraper.shutdown),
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
	return receiverutil.NewCompositeMetrics(base, queries), nil
}
