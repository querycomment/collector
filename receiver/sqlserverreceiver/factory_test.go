// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/receiver"
)

func TestSQLServerPlanControllerConfigUsesExplainPlanInterval(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.ControllerConfig.CollectionInterval = 20 * time.Second
	cfg.QueryMetrics.ExplainPlans.CollectionInterval = time.Hour

	planControllerConfig := sqlServerPlanControllerConfig(cfg)

	require.Equal(t, time.Hour, planControllerConfig.CollectionInterval)
	require.Equal(t, 20*time.Second, cfg.ControllerConfig.CollectionInterval)
}

func TestLoadSQLServerStateSharesByReceiverID(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	settings := receiver.Settings{ID: component.MustNewIDWithName("sqlserver", "shared-state")}

	first, err := loadSQLServerState(settings, cfg)
	require.NoError(t, err)
	second, err := loadSQLServerState(settings, cfg)
	require.NoError(t, err)
	require.Same(t, first, second)
	require.Same(t, first.Unwrap(), second.Unwrap())
	require.Same(t, first.Unwrap().client, second.Unwrap().client)
	require.Nil(t, first.Unwrap().statements)

	other, err := loadSQLServerState(
		receiver.Settings{ID: component.MustNewIDWithName("sqlserver", "other-state")},
		cfg,
	)
	require.NoError(t, err)
	require.NotSame(t, first.Unwrap(), other.Unwrap())
	require.NotSame(t, first.Unwrap().client, other.Unwrap().client)

	require.NoError(t, first.Shutdown(context.Background()))
	require.NoError(t, other.Shutdown(context.Background()))
}

func TestLoadSQLServerStateAllocatesStatementsOnlyForPlans(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	settings := receiver.Settings{ID: component.MustNewIDWithName("sqlserver", "plans-state")}

	state, err := loadSQLServerState(settings, cfg)
	require.NoError(t, err)
	require.NotNil(t, state.Unwrap().statements)
	require.Empty(t, state.Unwrap().statements.Load().Rows)
	require.NoError(t, state.Shutdown(context.Background()))
}
