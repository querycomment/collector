// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/receiver"
)

func TestPostgresPlanControllerConfigUsesExplainPlanInterval(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.ControllerConfig.CollectionInterval = 20 * time.Second
	cfg.QueryMetrics.ExplainPlans.CollectionInterval = time.Hour

	planControllerConfig := postgresPlanControllerConfig(cfg)

	require.Equal(t, time.Hour, planControllerConfig.CollectionInterval)
	require.Equal(t, 20*time.Second, cfg.ControllerConfig.CollectionInterval)
}

func TestLoadPostgresStateSharesByReceiverID(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics.ExplainPlans.Enabled = true
	settings := receiver.Settings{ID: component.MustNewIDWithName("postgresql", "shared-state")}

	first, err := loadPostgresState(settings, cfg)
	require.NoError(t, err)
	second, err := loadPostgresState(settings, cfg)
	require.NoError(t, err)
	require.Same(t, first, second)
	require.Same(t, first.Unwrap(), second.Unwrap())
	require.Same(t, first.Unwrap().client, second.Unwrap().client)
	require.Same(t, first.Unwrap().statements, second.Unwrap().statements)
	require.NotNil(t, first.Unwrap().statements)

	other, err := loadPostgresState(
		receiver.Settings{ID: component.MustNewIDWithName("postgresql", "other-state")},
		cfg,
	)
	require.NoError(t, err)
	require.NotSame(t, first.Unwrap(), other.Unwrap())
	require.NotSame(t, first.Unwrap().client, other.Unwrap().client)
	require.NotSame(t, first.Unwrap().statements, other.Unwrap().statements)

	require.NoError(t, first.Shutdown(context.Background()))
	require.NoError(t, other.Shutdown(context.Background()))
}

func TestLoadPostgresStateAllocatesSnapshotOnlyForPlans(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	withoutPlans, err := loadPostgresState(
		receiver.Settings{ID: component.MustNewIDWithName("postgresql", "metrics-only")},
		cfg,
	)
	require.NoError(t, err)
	require.Nil(t, withoutPlans.Unwrap().statements)

	cfg.QueryMetrics.ExplainPlans.Enabled = true
	logsFirst, err := loadPostgresState(
		receiver.Settings{ID: component.MustNewIDWithName("postgresql", "logs-first")},
		cfg,
	)
	require.NoError(t, err)
	require.NotNil(t, logsFirst.Unwrap().statements)
	require.Empty(t, logsFirst.Unwrap().statements.Load().Rows)

	require.NoError(t, withoutPlans.Shutdown(context.Background()))
	require.NoError(t, logsFirst.Shutdown(context.Background()))
}
