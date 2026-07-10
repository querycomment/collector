// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestConfigValidation(t *testing.T) {
	require.NoError(t, (Config{}).Validate())
	require.Error(t, (Config{Enabled: true}).Validate())
	require.NoError(t, (Config{Enabled: true, Limit: 10_000}).Validate())
	require.Error(t, (Config{Enabled: true, Limit: 10_001}).Validate())
}
