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
}

func defaultQueryMetricsConfig() QueryMetricsConfig {
	return QueryMetricsConfig{
		Config:               querymetrics.DefaultConfig(),
		MetricsBuilderConfig: metadata.NewDefaultMetricsBuilderConfig(),
	}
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
