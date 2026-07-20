// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPruneState(t *testing.T) {
	type entry struct{ lastSeen time.Time }
	now := time.Unix(3_600, 0)
	state := map[string]entry{
		"expired": {lastSeen: now.Add(-time.Hour)},
		"oldest":  {lastSeen: now.Add(-3 * time.Minute)},
		"middle":  {lastSeen: now.Add(-2 * time.Minute)},
		"newest":  {lastSeen: now.Add(-time.Minute)},
	}

	PruneState(state, now, time.Hour, 2, func(value entry) time.Time { return value.lastSeen })
	require.Equal(t, map[string]entry{
		"middle": {lastSeen: now.Add(-2 * time.Minute)},
		"newest": {lastSeen: now.Add(-time.Minute)},
	}, state)

	PruneState(state, now, 0, 0, func(value entry) time.Time { return value.lastSeen })
	require.Empty(t, state)
}
