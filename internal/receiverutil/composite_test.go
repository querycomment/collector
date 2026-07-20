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

type testLogs struct {
	name          string
	events        *[]string
	startErr      error
	shutdownErr   error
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

func (l *testLogs) Start(context.Context, component.Host) error {
	*l.events = append(*l.events, "start "+l.name)
	return l.startErr
}

func (l *testLogs) Shutdown(context.Context) error {
	*l.events = append(*l.events, "shutdown "+l.name)
	l.shutdownCount++
	return l.shutdownErr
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
	require.Equal(t, []string{"start first", "start second", "shutdown second", "shutdown first"}, events)
	require.Equal(t, 1, first.shutdownCount)
	require.Equal(t, 1, second.shutdownCount)
}

func TestLogsStartsAndStopsInLifecycleOrder(t *testing.T) {
	events := []string{}
	first := &testLogs{name: "first", events: &events}
	second := &testLogs{name: "second", events: &events}
	receiver := NewCompositeLogs(first, second)
	require.NoError(t, receiver.Start(context.Background(), nil))
	require.NoError(t, receiver.Shutdown(context.Background()))
	require.Equal(t, []string{
		"start first",
		"start second",
		"shutdown second",
		"shutdown first",
	}, events)
}

func TestLogsCleansUpStartedReceiversWhenStartFails(t *testing.T) {
	events := []string{}
	startErr := errors.New("boom")
	cleanupErr := errors.New("cleanup")
	first := &testLogs{name: "first", events: &events}
	second := &testLogs{name: "second", events: &events, startErr: startErr, shutdownErr: cleanupErr}
	receiver := NewCompositeLogs(first, second)

	err := receiver.Start(context.Background(), nil)
	require.ErrorIs(t, err, startErr)
	require.ErrorIs(t, err, cleanupErr)
	require.Equal(t, []string{"start first", "start second", "shutdown second", "shutdown first"}, events)
	require.Equal(t, 1, first.shutdownCount)
	require.Equal(t, 1, second.shutdownCount)
}

func TestLogsCombinesShutdownErrors(t *testing.T) {
	events := []string{}
	firstErr := errors.New("first")
	secondErr := errors.New("second")
	receiver := NewCompositeLogs(
		&testLogs{name: "first", events: &events, shutdownErr: firstErr},
		&testLogs{name: "second", events: &events, shutdownErr: secondErr},
	)

	err := receiver.Shutdown(context.Background())
	require.ErrorIs(t, err, firstErr)
	require.ErrorIs(t, err, secondErr)
	require.Equal(t, []string{"shutdown second", "shutdown first"}, events)
}
