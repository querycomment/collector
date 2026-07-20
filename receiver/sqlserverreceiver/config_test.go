// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestConfigRequiresConnectionForQueryMetrics(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.QueryMetrics.Enabled = true
	require.ErrorContains(t, cfg.Validate(), "query_metrics requires datasource")

	cfg.DataSource = "sqlserver://querycomment:test@localhost:1433?database=app"
	require.NoError(t, cfg.Validate())
}
