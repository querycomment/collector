// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSnapshotStoreCopiesRowsOnPublishAndLoad(t *testing.T) {
	store := NewSnapshotStore[string]()
	collectedAt := time.Unix(100, 0)
	rows := []string{"first"}

	store.Publish(rows, collectedAt)
	rows[0] = "changed after publish"

	snapshot := store.Load()
	require.Equal(t, collectedAt, snapshot.CollectedAt)
	require.Equal(t, []string{"first"}, snapshot.Rows)

	snapshot.Rows[0] = "changed after load"
	require.Equal(t, []string{"first"}, store.Load().Rows)
}

func TestSnapshotStoreEmptyLoad(t *testing.T) {
	store := NewSnapshotStore[string]()
	snapshot := store.Load()
	require.True(t, snapshot.CollectedAt.IsZero())
	require.Empty(t, snapshot.Rows)
}
