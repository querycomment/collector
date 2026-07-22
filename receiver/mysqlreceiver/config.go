// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package mysqlreceiver

import (
	"errors"
	"strings"
	"time"

	upstream "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/mysqlreceiver"
	"go.opentelemetry.io/collector/confmap"
	"go.uber.org/multierr"

	"github.com/querycomment/collector/internal/querymetrics"
	"github.com/querycomment/collector/receiver/mysqlreceiver/internal/metadata"
)

const (
	QUERY_METRICS_KEY = "query_metrics"
	SERVICE_NAME_KEY  = "service_name"
)

type QueryMetricsConfig struct {
	querymetrics.Config           `mapstructure:",squash"`
	metadata.MetricsBuilderConfig `mapstructure:",squash"`
	CandidateLimit                int           `mapstructure:"candidate_limit"`
	LookbackTime                  time.Duration `mapstructure:"lookback_time"`
}

const (
	defaultMySQLCandidateLimit = 10_000
	maxMySQLCandidateLimit     = 10_000
	defaultMySQLLookbackTime   = time.Minute
)

func defaultQueryMetricsConfig() QueryMetricsConfig {
	return QueryMetricsConfig{
		Config:               querymetrics.DefaultConfig(),
		MetricsBuilderConfig: metadata.NewDefaultMetricsBuilderConfig(),
		CandidateLimit:       defaultMySQLCandidateLimit,
		LookbackTime:         defaultMySQLLookbackTime,
	}
}

func (c QueryMetricsConfig) Validate() error {
	err := c.Config.Validate()
	if !c.Enabled {
		return err
	}
	err = multierr.Append(err, querymetrics.ValidateCandidateLimit(
		c.Limit, c.CandidateLimit, maxMySQLCandidateLimit,
	))
	if c.LookbackTime < time.Second {
		err = multierr.Append(err, errors.New("query_metrics.lookback_time must be at least 1s"))
	}
	return err
}

type Config struct {
	upstream.Config `mapstructure:",squash"`
	ServiceName     string             `mapstructure:"service_name"`
	QueryMetrics    QueryMetricsConfig `mapstructure:"query_metrics"`
}

func (c *Config) Unmarshal(conf *confmap.Conf) error {
	values := conf.ToStringMap()
	if serviceValue, ok := values[SERVICE_NAME_KEY]; ok {
		delete(values, SERVICE_NAME_KEY)
		serviceName, ok := serviceValue.(string)
		if !ok {
			return errors.New("service_name must be a string")
		}
		c.ServiceName = serviceName
	}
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
	err := c.QueryMetrics.Validate()
	if strings.TrimSpace(c.ServiceName) == "" {
		err = multierr.Append(err, errors.New("service_name is required"))
	}
	if c.QueryMetrics.Enabled && c.Database == "" {
		err = multierr.Append(err, errors.New("query_metrics requires database"))
	}
	return err
}
