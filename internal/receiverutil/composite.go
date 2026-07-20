// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package receiverutil

import (
	"context"
	"sync"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/multierr"
)

// composite owns the lifecycle of a group of Collector components.
type composite struct {
	components []component.Component

	shutdownOnce sync.Once
	shutdownErr  error
}

func newComposite(components []component.Component) composite {
	return composite{components: components}
}

func (c *composite) Start(ctx context.Context, host component.Host) error {
	for _, child := range c.components {
		if err := child.Start(ctx, host); err != nil {
			return multierr.Append(err, c.Shutdown(ctx))
		}
	}
	return nil
}

func (c *composite) Shutdown(ctx context.Context) error {
	c.shutdownOnce.Do(func() {
		// Shutdown must be safe before Start, so clean up every constructed child.
		for i := len(c.components) - 1; i >= 0; i-- {
			c.shutdownErr = multierr.Append(c.shutdownErr, c.components[i].Shutdown(ctx))
		}
	})
	return c.shutdownErr
}

// CompositeMetrics combines metrics receivers that feed the same downstream consumer.
type CompositeMetrics struct {
	composite
}

func NewCompositeMetrics(receivers ...receiver.Metrics) *CompositeMetrics {
	components := make([]component.Component, len(receivers))
	for i, child := range receivers {
		components[i] = child
	}
	return &CompositeMetrics{composite: newComposite(components)}
}

// CompositeLogs combines logs receivers that feed the same downstream consumer.
type CompositeLogs struct {
	composite
}

func NewCompositeLogs(receivers ...receiver.Logs) *CompositeLogs {
	components := make([]component.Component, len(receivers))
	for i, child := range receivers {
		components[i] = child
	}
	return &CompositeLogs{composite: newComposite(components)}
}

var (
	_ receiver.Metrics = (*CompositeMetrics)(nil)
	_ receiver.Logs    = (*CompositeLogs)(nil)
)
