// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTTLCacheExpiresEntries(t *testing.T) {
	now := time.Unix(100, 0)
	cache := NewTTLCache[string, string](2, time.Minute)
	cache.now = func() time.Time { return now }
	cache.Add("query", "plan")

	plan, ok := cache.Get("query")
	require.True(t, ok)
	assert.Equal(t, "plan", plan)

	now = now.Add(time.Minute)
	_, ok = cache.Get("query")
	assert.False(t, ok)
	assert.Zero(t, cache.Len())
}

func TestTTLCacheEvictsLeastRecentlyUsed(t *testing.T) {
	cache := NewTTLCache[string, int](2, 0)
	cache.Add("first", 1)
	cache.Add("second", 2)
	_, ok := cache.Get("first")
	require.True(t, ok)
	cache.Add("third", 3)

	_, ok = cache.Get("second")
	assert.False(t, ok)
	value, ok := cache.Get("first")
	require.True(t, ok)
	assert.Equal(t, 1, value)
}

func TestTTLCacheUpdateRefreshesValueAndExpiry(t *testing.T) {
	now := time.Unix(100, 0)
	cache := NewTTLCache[string, int](1, time.Minute)
	cache.now = func() time.Time { return now }
	cache.Add("query", 1)
	now = now.Add(30 * time.Second)
	cache.Add("query", 2)
	now = now.Add(45 * time.Second)

	value, ok := cache.Get("query")
	require.True(t, ok)
	assert.Equal(t, 2, value)
}
