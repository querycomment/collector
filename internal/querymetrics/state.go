// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"cmp"
	"maps"
	"slices"
	"time"
)

// PruneState removes expired entries and then evicts the least recently seen
// entries until state fits the configured bound.
func PruneState[K cmp.Ordered, V any](
	state map[K]V,
	now time.Time,
	ttl time.Duration,
	maximum int,
	lastSeen func(V) time.Time,
) {
	if maximum < 1 {
		clear(state)
		return
	}
	if ttl > 0 {
		maps.DeleteFunc(state, func(_ K, value V) bool {
			return now.Sub(lastSeen(value)) >= ttl
		})
	}
	overflow := len(state) - maximum
	if overflow <= 0 {
		return
	}
	keys := slices.Collect(maps.Keys(state))
	slices.SortFunc(keys, func(a, b K) int {
		if byTime := lastSeen(state[a]).Compare(lastSeen(state[b])); byTime != 0 {
			return byTime
		}
		return cmp.Compare(a, b)
	})
	for _, key := range keys[:overflow] {
		delete(state, key)
	}
}
