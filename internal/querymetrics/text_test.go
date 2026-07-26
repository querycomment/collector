// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
)

func TestLimitQueryText(t *testing.T) {
	require.Equal(t, "SELECT 1", LimitQueryText("SELECT 1"))

	limited := LimitQueryText(strings.Repeat("x", MaxQueryTextBytes+1))
	require.Len(t, limited, MaxQueryTextBytes)

	withMultibyte := strings.Repeat("x", MaxQueryTextBytes-1) + "é"
	limited = LimitQueryText(withMultibyte)
	require.Len(t, limited, MaxQueryTextBytes-1)
	require.True(t, utf8.ValidString(limited))
}
