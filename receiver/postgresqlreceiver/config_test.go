// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package postgresqlreceiver

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestConfigRequiresOneDatabaseForQueryMetrics(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Username = "querycomment"
	cfg.Password = "test"
	cfg.QueryMetrics.Enabled = true
	require.ErrorContains(t, cfg.Validate(), "exactly one database")

	cfg.Databases = []string{"app"}
	require.NoError(t, cfg.Validate())
}
