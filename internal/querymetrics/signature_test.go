// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSQLSignature(t *testing.T) {
	require.Equal(t, "6f540be5517aaffe1774bebe9a2c0eba", SQLSignature("SELECT * FROM users WHERE id = ?"))
}
