// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"errors"
	"fmt"
	"time"
)

const (
	DefaultLimit = 250
	// MaxQueryTextBytes is the hard upper bound for raw query text returned by
	// database metadata queries. Query text is repeated on multiple metric data
	// points, so keeping this deliberately small bounds both driver payloads and
	// the resulting pdata amplification. Four KiB matches Datadog's recommended
	// PostgreSQL activity-query size while remaining above common database
	// defaults.
	MaxQueryTextBytes            = 4 << 10
	defaultMaxPlansPerInterval   = 10
	defaultPlanCacheSize         = 1_000
	defaultPlanCacheTTL          = time.Hour
	defaultPlanFailureCacheTTL   = 5 * time.Minute
	defaultPlanQueryTimeout      = 2 * time.Second
	defaultPlanCollectionTimeout = 10 * time.Second
	defaultMaxPlanBytes          = 1 << 20
	maxPlansPerInterval          = 100
	maxPlanCacheSize             = 100_000
	maxPlanBytes                 = 16 << 20
)

type ExplainPlansConfig struct {
	Enabled           bool          `mapstructure:"enabled"`
	MaxPerInterval    int           `mapstructure:"max_per_interval"`
	CacheSize         int           `mapstructure:"cache_size"`
	CacheTTL          time.Duration `mapstructure:"cache_ttl"`
	FailureCacheTTL   time.Duration `mapstructure:"failure_cache_ttl"`
	QueryTimeout      time.Duration `mapstructure:"query_timeout"`
	CollectionTimeout time.Duration `mapstructure:"collection_timeout"`
	MaxPlanBytes      int           `mapstructure:"max_plan_bytes"`
}

func defaultExplainPlansConfig() ExplainPlansConfig {
	return ExplainPlansConfig{
		MaxPerInterval:    defaultMaxPlansPerInterval,
		CacheSize:         defaultPlanCacheSize,
		CacheTTL:          defaultPlanCacheTTL,
		FailureCacheTTL:   defaultPlanFailureCacheTTL,
		QueryTimeout:      defaultPlanQueryTimeout,
		CollectionTimeout: defaultPlanCollectionTimeout,
		MaxPlanBytes:      defaultMaxPlanBytes,
	}
}

func (c ExplainPlansConfig) Validate() error {
	if !c.Enabled {
		return nil
	}
	var err error
	if c.MaxPerInterval <= 0 || c.MaxPerInterval > maxPlansPerInterval {
		err = errors.Join(err, fmt.Errorf("query_metrics.explain_plans.max_per_interval must be between 1 and %d", maxPlansPerInterval))
	}
	if c.CacheSize <= 0 || c.CacheSize > maxPlanCacheSize {
		err = errors.Join(err, fmt.Errorf("query_metrics.explain_plans.cache_size must be between 1 and %d", maxPlanCacheSize))
	}
	if c.CacheTTL <= 0 {
		err = errors.Join(err, errors.New("query_metrics.explain_plans.cache_ttl must be greater than zero"))
	}
	if c.FailureCacheTTL <= 0 {
		err = errors.Join(err, errors.New("query_metrics.explain_plans.failure_cache_ttl must be greater than zero"))
	}
	if c.QueryTimeout <= 0 {
		err = errors.Join(err, errors.New("query_metrics.explain_plans.query_timeout must be greater than zero"))
	}
	if c.CollectionTimeout <= 0 {
		err = errors.Join(err, errors.New("query_metrics.explain_plans.collection_timeout must be greater than zero"))
	}
	if c.MaxPlanBytes <= 0 || c.MaxPlanBytes > maxPlanBytes {
		err = errors.Join(err, fmt.Errorf("query_metrics.explain_plans.max_plan_bytes must be between 1 and %d", maxPlanBytes))
	}
	return err
}

type Config struct {
	Enabled      bool               `mapstructure:"enabled"`
	Limit        int                `mapstructure:"limit"`
	ExplainPlans ExplainPlansConfig `mapstructure:"explain_plans"`
}

func DefaultConfig() Config {
	return Config{
		Limit:        DefaultLimit,
		ExplainPlans: defaultExplainPlansConfig(),
	}
}

func (c Config) Validate() error {
	if c.ExplainPlans.Enabled && !c.Enabled {
		return errors.New("query_metrics.explain_plans requires query_metrics.enabled")
	}
	if !c.Enabled {
		return nil
	}
	var err error
	if c.Limit <= 0 {
		err = errors.Join(err, errors.New("query_metrics.limit must be greater than zero"))
	}
	if c.Limit > 10_000 {
		err = errors.Join(err, fmt.Errorf("query_metrics.limit must not exceed 10000, got %d", c.Limit))
	}
	return errors.Join(err, c.ExplainPlans.Validate())
}

// ValidateCandidateLimit checks the common top-N candidate-pool bounds.
func ValidateCandidateLimit(limit, candidateLimit, maximum int) error {
	switch {
	case candidateLimit <= 0:
		return errors.New("query_metrics.candidate_limit must be greater than zero")
	case candidateLimit < limit:
		return fmt.Errorf(
			"query_metrics.candidate_limit must be at least query_metrics.limit (%d), got %d",
			limit, candidateLimit,
		)
	case candidateLimit > maximum:
		return fmt.Errorf(
			"query_metrics.candidate_limit must not exceed %d, got %d",
			maximum, candidateLimit,
		)
	default:
		return nil
	}
}
