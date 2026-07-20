// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package receiverutil

import (
	"context"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/multierr"
)

// CompositeMetrics combines receivers that feed the same downstream consumer.
type CompositeMetrics struct {
	receivers []receiver.Metrics
}

func NewCompositeMetrics(receivers ...receiver.Metrics) *CompositeMetrics {
	return &CompositeMetrics{receivers: receivers}
}

func (m *CompositeMetrics) Start(ctx context.Context, host component.Host) error {
	started := 0
	for _, r := range m.receivers {
		if err := r.Start(ctx, host); err != nil {
			err = multierr.Append(err, r.Shutdown(ctx))
			for i := started - 1; i >= 0; i-- {
				err = multierr.Append(err, m.receivers[i].Shutdown(ctx))
			}
			return err
		}
		started++
	}
	return nil
}

func (m *CompositeMetrics) Shutdown(ctx context.Context) error {
	var err error
	for i := len(m.receivers) - 1; i >= 0; i-- {
		err = multierr.Append(err, m.receivers[i].Shutdown(ctx))
	}
	return err
}

// CompositeLogs combines receivers that feed the same downstream consumer.
type CompositeLogs struct {
	receivers []receiver.Logs
}

func NewCompositeLogs(receivers ...receiver.Logs) *CompositeLogs {
	return &CompositeLogs{receivers: receivers}
}

func (l *CompositeLogs) Start(ctx context.Context, host component.Host) error {
	started := 0
	for _, r := range l.receivers {
		if err := r.Start(ctx, host); err != nil {
			err = multierr.Append(err, r.Shutdown(ctx))
			for i := started - 1; i >= 0; i-- {
				err = multierr.Append(err, l.receivers[i].Shutdown(ctx))
			}
			return err
		}
		started++
	}
	return nil
}

func (l *CompositeLogs) Shutdown(ctx context.Context) error {
	var err error
	for i := len(l.receivers) - 1; i >= 0; i-- {
		err = multierr.Append(err, l.receivers[i].Shutdown(ctx))
	}
	return err
}
