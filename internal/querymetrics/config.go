// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"errors"
	"fmt"
)

const DefaultLimit = 250

type Config struct {
	Enabled bool `mapstructure:"enabled"`
	Limit   int  `mapstructure:"limit"`
}

func DefaultConfig() Config {
	return Config{Limit: DefaultLimit}
}

func (c Config) Validate() error {
	if !c.Enabled {
		return nil
	}
	if c.Limit <= 0 {
		return errors.New("query_metrics.limit must be greater than zero")
	}
	if c.Limit > 10_000 {
		return fmt.Errorf("query_metrics.limit must not exceed 10000, got %d", c.Limit)
	}
	return nil
}
