// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/receiver"
)

func TestMySQLPlanControllerConfigUsesExplainPlanInterval(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.ControllerConfig.CollectionInterval = 20 * time.Second
	cfg.QueryMetrics.ExplainPlans.CollectionInterval = time.Hour

	planControllerConfig := mysqlPlanControllerConfig(cfg)

	require.Equal(t, time.Hour, planControllerConfig.CollectionInterval)
	require.Equal(t, 20*time.Second, cfg.ControllerConfig.CollectionInterval)
}

func TestLoadMySQLStateSharesByReceiverID(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	settings := receiver.Settings{ID: component.MustNewIDWithName("mysql", "shared-state")}

	first, err := loadMySQLState(settings, cfg)
	require.NoError(t, err)
	second, err := loadMySQLState(settings, cfg)
	require.NoError(t, err)
	require.Same(t, first, second)
	require.Same(t, first.Unwrap(), second.Unwrap())
	require.Same(t, first.Unwrap().client, second.Unwrap().client)
	require.Same(t, first.Unwrap().statements, second.Unwrap().statements)

	other, err := loadMySQLState(
		receiver.Settings{ID: component.MustNewIDWithName("mysql", "other-state")},
		cfg,
	)
	require.NoError(t, err)
	require.NotSame(t, first.Unwrap(), other.Unwrap())
	require.NotSame(t, first.Unwrap().client, other.Unwrap().client)
	require.NotSame(t, first.Unwrap().statements, other.Unwrap().statements)

	require.NoError(t, first.Shutdown(context.Background()))
	require.NoError(t, other.Shutdown(context.Background()))
}
