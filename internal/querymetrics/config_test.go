// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestConfigValidation(t *testing.T) {
	require.NoError(t, (Config{}).Validate())
	require.Error(t, (Config{Enabled: true}).Validate())
	require.NoError(t, (Config{Enabled: true, Limit: 10_000}).Validate())
	require.Error(t, (Config{Enabled: true, Limit: 10_001}).Validate())
}

func TestExplainPlansDefaultsAndValidation(t *testing.T) {
	cfg := DefaultConfig()
	require.False(t, cfg.ExplainPlans.Enabled)
	require.Equal(t, 10, cfg.ExplainPlans.MaxPerInterval)
	require.Equal(t, 1_000, cfg.ExplainPlans.CacheSize)
	require.Equal(t, 12*time.Hour, cfg.ExplainPlans.CacheTTL)
	require.Equal(t, time.Hour, cfg.ExplainPlans.CollectionInterval)

	cfg.ExplainPlans.Enabled = true
	require.ErrorContains(t, cfg.Validate(), "requires query_metrics.enabled")
	cfg.Enabled = true
	require.NoError(t, cfg.Validate())

	cfg.ExplainPlans.MaxPerInterval = 0
	cfg.ExplainPlans.CacheSize = 0
	cfg.ExplainPlans.CacheTTL = 0
	cfg.ExplainPlans.FailureCacheTTL = 0
	cfg.ExplainPlans.QueryTimeout = 0
	cfg.ExplainPlans.CollectionTimeout = 0
	cfg.ExplainPlans.CollectionInterval = 0
	cfg.ExplainPlans.MaxPlanBytes = 0
	err := cfg.Validate()
	require.ErrorContains(t, err, "max_per_interval")
	require.ErrorContains(t, err, "cache_size")
	require.ErrorContains(t, err, "cache_ttl")
	require.ErrorContains(t, err, "failure_cache_ttl")
	require.ErrorContains(t, err, "query_timeout")
	require.ErrorContains(t, err, "collection_timeout")
	require.ErrorContains(t, err, "collection_interval")
	require.ErrorContains(t, err, "max_plan_bytes")
}

func TestValidateCandidateLimit(t *testing.T) {
	require.NoError(t, ValidateCandidateLimit(250, 1_000, 10_000))
	require.Error(t, ValidateCandidateLimit(250, 0, 10_000))
	require.Error(t, ValidateCandidateLimit(250, 249, 10_000))
	require.Error(t, ValidateCandidateLimit(250, 10_001, 10_000))
}
