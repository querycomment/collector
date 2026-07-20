// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidateJSONScalarLeaves(t *testing.T) {
	retained := map[string]struct{}{"safe_scalar": {}}

	for _, raw := range []string{
		`{"safe_scalar":{"secret":"object-secret"}}`,
		`{"safe_scalar":["array-secret"]}`,
	} {
		require.Error(t, ValidateJSONScalarLeaves(raw, '{', retained))
	}

	require.NoError(t, ValidateJSONScalarLeaves(
		`{"safe_scalar":"value","nested":{"unknown":"secret"}}`,
		'{',
		retained,
	))
	require.Error(t, ValidateJSONScalarLeaves(`[]`, '{', retained))
	require.Error(t, ValidateJSONScalarLeaves(`{} {}`, '{', retained))
}
