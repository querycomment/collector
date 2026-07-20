// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSQLServerStatementKeyUsesNumericDatabaseIdentity(t *testing.T) {
	first := statementRow("query", "plan", "same-display-name", 1)
	second := first
	second.databaseID = 2
	require.NotEqual(t, first.key(), second.key())

	second = first
	second.databaseName = "renamed"
	require.Equal(t, first.key(), second.key())

	first.databaseID = 0
	second = first
	second.planHandle = []byte("another-native-plan")
	require.NotEqual(t, first.key(), second.key())
}
