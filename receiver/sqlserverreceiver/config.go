// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package sqlserverreceiver

import (
	"errors"

	upstream "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/sqlserverreceiver"
	"go.uber.org/multierr"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/sqlserverreceiver/internal/metadata"
)

type QueryMetricsConfig struct {
	querymetrics.Config           `mapstructure:",squash"`
	metadata.MetricsBuilderConfig `mapstructure:",squash"`
	// CandidateLimit caps how many aggregated plan-cache groups each scrape
	// fetches (and resolves SQL text for) before the collector ranks them by
	// interval elapsed-time delta and emits the top Limit.
	CandidateLimit int `mapstructure:"candidate_limit"`
}

const (
	// The default candidate pool is wider than the emission limit so the
	// collector's interval-delta ranking can surface heavy statements that are
	// not also the most recently executed ones, while still bounding
	// sys.dm_exec_sql_text lookups per scrape.
	defaultSQLServerCandidateLimit = 4 * querymetrics.DefaultLimit
	maxSQLServerCandidateLimit     = 10_000
)

func defaultQueryMetricsConfig() QueryMetricsConfig {
	return QueryMetricsConfig{
		Config:               querymetrics.DefaultConfig(),
		MetricsBuilderConfig: metadata.NewDefaultMetricsBuilderConfig(),
		CandidateLimit:       defaultSQLServerCandidateLimit,
	}
}

func (c QueryMetricsConfig) Validate() error {
	err := c.Config.Validate()
	if !c.Enabled {
		return err
	}
	return multierr.Append(err, querymetrics.ValidateCandidateLimit(
		c.Limit, c.CandidateLimit, maxSQLServerCandidateLimit,
	))
}

type Config struct {
	upstream.Config `mapstructure:",squash"`
	QueryMetrics    QueryMetricsConfig `mapstructure:"query_metrics"`
}

func (c *Config) Validate() error {
	err := c.Config.Validate()
	err = multierr.Append(err, c.QueryMetrics.Validate())
	if c.QueryMetrics.Enabled && c.DataSource == "" && (c.Server == "" || c.Username == "" || string(c.Password) == "" || c.Port == 0) {
		err = multierr.Append(err, errors.New("query_metrics requires datasource or all of server, port, username, and password"))
	}
	return err
}
