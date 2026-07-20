// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/receiver/receivertest"
)

func TestPostgresFactorySharesQueryRuntimeAcrossMetricsAndLogs(t *testing.T) {
	factory := NewFactory()
	cfg := factory.CreateDefaultConfig().(*Config)
	cfg.Databases = []string{"app"}
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	settings := receivertest.NewNopSettings(component.MustNewType("postgresql"))

	metrics, err := factory.CreateMetrics(
		context.Background(), settings, cfg, new(consumertest.MetricsSink),
	)
	require.NoError(t, err)
	logs, err := factory.CreateLogs(
		context.Background(), settings, cfg, new(consumertest.LogsSink),
	)
	require.NoError(t, err)

	first, err := loadPostgresQueryReceiver(settings, cfg)
	require.NoError(t, err)
	second, err := loadPostgresQueryReceiver(settings, cfg)
	require.NoError(t, err)
	require.NotSame(t, first, second)
	require.Same(t, first.Unwrap(), second.Unwrap())
	require.NoError(t, metrics.Shutdown(context.Background()))
	require.NoError(t, logs.Shutdown(context.Background()))
	require.NoError(t, first.Shutdown(context.Background()))
	require.NoError(t, second.Shutdown(context.Background()))
}
