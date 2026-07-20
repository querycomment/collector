// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/confmap"
)

func TestConfigRequiresDatabaseForQueryMetrics(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics.Enabled = true
	require.ErrorContains(t, cfg.Validate(), "query_metrics requires database")

	cfg.Database = "app"
	require.NoError(t, cfg.Validate())
}

func TestQueryMetricsMetadataConfig(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	err := confmap.NewFromStringMap(map[string]any{
		"query_metrics": map[string]any{
			"enabled": true,
			"limit":   17,
			"metrics": map[string]any{
				"mysql.stmt.exec_count": map[string]any{"enabled": false},
			},
		},
	}).Unmarshal(cfg)
	require.NoError(t, err)
	require.True(t, cfg.QueryMetrics.Enabled)
	require.Equal(t, 17, cfg.QueryMetrics.Limit)
	require.False(t, cfg.QueryMetrics.Metrics.MysqlStmtExecCount.Enabled)
	require.True(t, cfg.QueryMetrics.Metrics.MysqlStmtRunTime.Enabled)
}
