// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package receiverutil

import (
	"context"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/multierr"
)

// Metrics combines receivers that feed the same downstream consumer.
type Metrics struct {
	receivers []receiver.Metrics
}

func NewMetrics(receivers ...receiver.Metrics) *Metrics {
	return &Metrics{receivers: receivers}
}

func (m *Metrics) Start(ctx context.Context, host component.Host) error {
	started := 0
	for _, r := range m.receivers {
		if err := r.Start(ctx, host); err != nil {
			for i := started - 1; i >= 0; i-- {
				_ = m.receivers[i].Shutdown(ctx)
			}
			return err
		}
		started++
	}
	return nil
}

func (m *Metrics) Shutdown(ctx context.Context) error {
	var err error
	for i := len(m.receivers) - 1; i >= 0; i-- {
		err = multierr.Append(err, m.receivers[i].Shutdown(ctx))
	}
	return err
}
