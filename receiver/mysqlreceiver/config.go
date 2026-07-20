// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"errors"

	upstream "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/mysqlreceiver"
	"go.opentelemetry.io/collector/confmap"
	"go.uber.org/multierr"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/mysqlreceiver/internal/metadata"
)

const QUERY_METRICS_KEY = "query_metrics"

type QueryMetricsConfig struct {
	querymetrics.Config           `mapstructure:",squash"`
	metadata.MetricsBuilderConfig `mapstructure:",squash"`
	CandidateLimit                int `mapstructure:"candidate_limit"`
}

const (
	defaultMySQLCandidateLimit = 10_000
	maxMySQLCandidateLimit     = 10_000
)

func defaultQueryMetricsConfig() QueryMetricsConfig {
	return QueryMetricsConfig{
		Config:               querymetrics.DefaultConfig(),
		MetricsBuilderConfig: metadata.NewDefaultMetricsBuilderConfig(),
		CandidateLimit:       defaultMySQLCandidateLimit,
	}
}

func (c QueryMetricsConfig) Validate() error {
	err := c.Config.Validate()
	if !c.Enabled {
		return err
	}
	return multierr.Append(err, querymetrics.ValidateCandidateLimit(
		c.Limit, c.CandidateLimit, maxMySQLCandidateLimit,
	))
}

type Config struct {
	upstream.Config `mapstructure:",squash"`
	QueryMetrics    QueryMetricsConfig `mapstructure:"query_metrics"`
}

func (c *Config) Unmarshal(conf *confmap.Conf) error {
	values := conf.ToStringMap()
	queryValues, ok := values[QUERY_METRICS_KEY].(map[string]any)
	if ok {
		queryConf := confmap.NewFromStringMap(queryValues)
		if err := queryConf.Unmarshal(&c.QueryMetrics); err != nil {
			return err
		}
	}
	delete(values, QUERY_METRICS_KEY)
	return c.Config.Unmarshal(confmap.NewFromStringMap(values))
}

func (c *Config) Validate() error {
	err := c.Config.ControllerConfig.Validate()
	err = multierr.Append(err, c.QueryMetrics.Validate())
	if c.QueryMetrics.Enabled && c.Database == "" {
		err = multierr.Append(err, errors.New("query_metrics requires database"))
	}
	return err
}
