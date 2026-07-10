// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package receiverutil

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
)

type testMetrics struct {
	name          string
	events        *[]string
	startErr      error
	shutdownCount int
}

func (m *testMetrics) Start(context.Context, component.Host) error {
	*m.events = append(*m.events, "start "+m.name)
	return m.startErr
}

func (m *testMetrics) Shutdown(context.Context) error {
	*m.events = append(*m.events, "shutdown "+m.name)
	m.shutdownCount++
	return nil
}

func TestMetricsStartsAndStopsInLifecycleOrder(t *testing.T) {
	events := []string{}
	first := &testMetrics{name: "first", events: &events}
	second := &testMetrics{name: "second", events: &events}
	receiver := NewCompositeMetrics(first, second)
	require.NoError(t, receiver.Start(context.Background(), nil))
	require.NoError(t, receiver.Shutdown(context.Background()))
	require.Equal(t, []string{
		"start first",
		"start second",
		"shutdown second",
		"shutdown first",
	}, events)
}

func TestMetricsCleansUpStartedReceiversWhenStartFails(t *testing.T) {
	events := []string{}
	first := &testMetrics{name: "first", events: &events}
	second := &testMetrics{name: "second", events: &events, startErr: errors.New("boom")}
	receiver := NewCompositeMetrics(first, second)

	require.ErrorContains(t, receiver.Start(context.Background(), nil), "boom")
	require.Equal(t, []string{"start first", "start second", "shutdown first"}, events)
	require.Equal(t, 1, first.shutdownCount)
}
