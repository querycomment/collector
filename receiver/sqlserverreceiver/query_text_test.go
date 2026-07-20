// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/receiver"
)

func TestNormalize(t *testing.T) {
	scraper := newSQLServerScraper(receiver.Settings{}, &Config{})

	got, ok := scraper.normalize(
		"SELECT * FROM [users] AS u /* access_token=super-secret */ WHERE [email] = 'secret@example.com' AND [id] = 42",
	)

	require.True(t, ok)
	require.NotContains(t, got, "secret@example.com")
	require.NotContains(t, got, "super-secret")
	require.NotContains(t, got, "access_token")
	require.NotContains(t, got, "42")
	require.Contains(t, got, "users")
	require.Contains(t, got, "?")
	require.Contains(t, got, "AS u")
}
