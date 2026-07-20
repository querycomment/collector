// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"testing"
	"time"

	"github.com/microsoft/go-mssqldb/msdsn"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/receiver/receivertest"
)

func TestDefaultConfigCollectsOncePerMinute(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	require.Equal(t, time.Minute, cfg.ControllerConfig.CollectionInterval)
	require.Equal(t, time.Minute, sqlServerCollectionTimeout(cfg))

	cfg.ControllerConfig.Timeout = 5 * time.Second
	require.Equal(t, 5*time.Second, sqlServerCollectionTimeout(cfg))
}

func TestUpstreamLogsConfigPreservesQuerySamplesAndDisablesTopQuery(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.LogsBuilderConfig.Events.DbServerQuerySample.Enabled = true
	cfg.LogsBuilderConfig.Events.DbServerTopQuery.Enabled = true
	cfg.QuerySample.MaxRowsPerQuery = 17

	upstreamConfig := sqlServerUpstreamLogsConfig(cfg)

	require.True(t, upstreamConfig.LogsBuilderConfig.Events.DbServerQuerySample.Enabled)
	require.False(t, upstreamConfig.LogsBuilderConfig.Events.DbServerTopQuery.Enabled)
	require.Equal(t, uint64(17), upstreamConfig.QuerySample.MaxRowsPerQuery)
	require.True(t, cfg.LogsBuilderConfig.Events.DbServerTopQuery.Enabled, "the shared config must not be mutated")
}

func TestUpstreamConfigUsesSafeDatasourceForDiscreteCredentials(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Server = "database.example.com"
	cfg.Port = 1433
	cfg.Username = "query;user@example.com"
	cfg.Password = `pa;ss}{word/?#@\;encrypt=disable`

	upstreamConfig := sqlServerUpstreamConfig(cfg)
	require.Equal(t, sqlServerDSN(cfg), upstreamConfig.DataSource)
	require.Empty(t, upstreamConfig.Server)
	require.Empty(t, upstreamConfig.Username)
	require.Empty(t, string(upstreamConfig.Password))
	require.Zero(t, upstreamConfig.Port)

	parsed, err := msdsn.Parse(upstreamConfig.DataSource)
	require.NoError(t, err)
	require.Equal(t, cfg.Username, parsed.User)
	require.Equal(t, string(cfg.Password), parsed.Password)
	require.NotContains(t, parsed.Parameters, msdsn.Encrypt)

	// Building the upstream copy must not mutate the shared wrapper config used
	// by the custom runtime or by another signal factory.
	require.Equal(t, "database.example.com", cfg.Server)
	require.Equal(t, "query;user@example.com", cfg.Username)
	require.Equal(t, `pa;ss}{word/?#@\;encrypt=disable`, string(cfg.Password))
}

func TestFactorySharesCustomRuntimeAcrossMetricsAndLogs(t *testing.T) {
	factory := NewFactory()
	cfg := factory.CreateDefaultConfig().(*Config)
	cfg.DataSource = "sqlserver://example"
	cfg.QueryMetrics.Enabled = true
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	cfg.LogsBuilderConfig.Events.DbServerQuerySample.Enabled = true
	cfg.LogsBuilderConfig.Events.DbServerTopQuery.Enabled = true
	settings := receivertest.NewNopSettings(component.MustNewType("sqlserver"))

	metrics, err := factory.CreateMetrics(
		context.Background(), settings, cfg, new(consumertest.MetricsSink),
	)
	require.NoError(t, err)
	logs, err := factory.CreateLogs(
		context.Background(), settings, cfg, new(consumertest.LogsSink),
	)
	require.NoError(t, err)

	first, err := loadSQLServerQueryReceiver(settings, cfg)
	require.NoError(t, err)
	second, err := loadSQLServerQueryReceiver(settings, cfg)
	require.NoError(t, err)
	require.Same(t, first.Unwrap(), second.Unwrap())
	// The factory must disable only the copied upstream top-query config.
	require.True(t, cfg.LogsBuilderConfig.Events.DbServerQuerySample.Enabled)
	require.True(t, cfg.LogsBuilderConfig.Events.DbServerTopQuery.Enabled)

	require.NoError(t, metrics.Shutdown(context.Background()))
	require.NoError(t, logs.Shutdown(context.Background()))
	require.NoError(t, first.Shutdown(context.Background()))
	require.NoError(t, second.Shutdown(context.Background()))
}
