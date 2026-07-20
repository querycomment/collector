// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/receiver/receivertest"
)

func TestSQLServerQueryRuntimeIsolatedByConfigGenerationAndID(t *testing.T) {
	settings := receivertest.NewNopSettings(component.MustNewType("sqlserver"))
	firstConfig := createDefaultConfig().(*Config)
	secondConfig := createDefaultConfig().(*Config)

	first, err := loadSQLServerQueryReceiver(settings, firstConfig)
	require.NoError(t, err)
	second, err := loadSQLServerQueryReceiver(settings, secondConfig)
	require.NoError(t, err)
	require.NotSame(t, first.Unwrap(), second.Unwrap())

	otherSettings := settings
	otherSettings.ID = component.NewIDWithName(settings.ID.Type(), "other")
	third, err := loadSQLServerQueryReceiver(otherSettings, firstConfig)
	require.NoError(t, err)
	require.NotSame(t, first.Unwrap(), third.Unwrap())

	require.NoError(t, first.Shutdown(context.Background()))
	require.NoError(t, second.Shutdown(context.Background()))
	require.NoError(t, third.Shutdown(context.Background()))
}
