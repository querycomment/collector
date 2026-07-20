// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver/receivertest"
)

func TestPollingReceiverConsumerLeasesDetachIndependently(t *testing.T) {
	var collectCalls atomic.Int64
	plans := make(chan bool, 3)
	receiver, err := NewPollingReceiver(
		receivertest.NewNopSettings(component.MustNewType("test")),
		time.Hour,
		func(context.Context, component.Host) error { return nil },
		func(context.Context) error { return nil },
		func(_ context.Context, includePlanLogs bool) (Signals, error) {
			collectCalls.Add(1)
			plans <- includePlanLogs
			return testSignals(), nil
		},
	)
	require.NoError(t, err)
	metrics := new(consumertest.MetricsSink)
	logs := new(consumertest.LogsSink)
	releaseMetrics, err := receiver.AcquireMetricsConsumer(metrics)
	require.NoError(t, err)
	releaseLogs, err := receiver.AcquireLogsConsumer(logs)
	require.NoError(t, err)

	receiver.collectOnce(context.Background())
	assert.True(t, <-plans)
	require.Len(t, metrics.AllMetrics(), 1)
	require.Len(t, logs.AllLogs(), 1)

	releaseLogs()
	releaseLogs()
	receiver.collectOnce(context.Background())
	assert.False(t, <-plans)
	require.Len(t, metrics.AllMetrics(), 2)
	require.Len(t, logs.AllLogs(), 1)

	// Releasing one signal permits a new pipeline for that signal while the
	// other signal remains registered on the same polling runtime.
	replacementLogs := new(consumertest.LogsSink)
	releaseReplacement, err := receiver.AcquireLogsConsumer(replacementLogs)
	require.NoError(t, err)
	receiver.collectOnce(context.Background())
	assert.True(t, <-plans)
	require.Len(t, metrics.AllMetrics(), 3)
	require.Len(t, replacementLogs.AllLogs(), 1)

	releaseMetrics()
	releaseReplacement()
	assert.Equal(t, int64(3), collectCalls.Load())
}

func TestConsumerReleaseWaitsForInFlightDeliveryAndPreventsFutureDelivery(t *testing.T) {
	entered := make(chan struct{})
	unblock := make(chan struct{})
	var deliveries atomic.Int64
	next, err := consumer.NewMetrics(func(context.Context, pmetric.Metrics) error {
		deliveries.Add(1)
		close(entered)
		<-unblock
		return nil
	})
	require.NoError(t, err)
	receiver, err := NewPollingReceiver(
		receivertest.NewNopSettings(component.MustNewType("test")),
		time.Hour,
		func(context.Context, component.Host) error { return nil },
		func(context.Context) error { return nil },
		func(context.Context, bool) (Signals, error) { return testSignals(), nil },
	)
	require.NoError(t, err)
	release, err := receiver.AcquireMetricsConsumer(next)
	require.NoError(t, err)

	collectionDone := make(chan struct{})
	go func() {
		receiver.collectOnce(context.Background())
		close(collectionDone)
	}()
	<-entered

	releaseDone := make(chan struct{})
	go func() {
		release()
		close(releaseDone)
	}()
	select {
	case <-releaseDone:
		t.Fatal("consumer release returned during an in-flight delivery")
	case <-time.After(10 * time.Millisecond):
	}
	close(unblock)
	<-collectionDone
	<-releaseDone

	receiver.collectOnce(context.Background())
	assert.Equal(t, int64(1), deliveries.Load())
}

func TestConsumerReleaseCancelsInFlightDeliveryContext(t *testing.T) {
	entered := make(chan struct{})
	exited := make(chan struct{})
	next, err := consumer.NewMetrics(func(ctx context.Context, _ pmetric.Metrics) error {
		close(entered)
		<-ctx.Done()
		close(exited)
		return ctx.Err()
	})
	require.NoError(t, err)
	receiver, err := NewPollingReceiver(
		receivertest.NewNopSettings(component.MustNewType("test")),
		time.Hour,
		func(context.Context, component.Host) error { return nil },
		func(context.Context) error { return nil },
		func(context.Context, bool) (Signals, error) { return testSignals(), nil },
	)
	require.NoError(t, err)
	release, err := receiver.AcquireMetricsConsumer(next)
	require.NoError(t, err)

	collectionDone := make(chan struct{})
	go func() {
		receiver.collectOnce(context.Background())
		close(collectionDone)
	}()
	<-entered
	release()

	select {
	case <-exited:
	case <-time.After(time.Second):
		t.Fatal("consumer release did not cancel the in-flight delivery context")
	}
	<-collectionDone
}

func TestConsumerRegistrationAndReleaseRace(t *testing.T) {
	receiver, err := NewPollingReceiver(
		receivertest.NewNopSettings(component.MustNewType("test")),
		time.Hour,
		func(context.Context, component.Host) error { return nil },
		func(context.Context) error { return nil },
		func(context.Context, bool) (Signals, error) { return testSignals(), nil },
	)
	require.NoError(t, err)

	const iterations = 100
	var wg sync.WaitGroup
	for range iterations {
		next := new(consumertest.MetricsSink)
		release, acquireErr := receiver.AcquireMetricsConsumer(next)
		require.NoError(t, acquireErr)
		wg.Add(2)
		go func() {
			defer wg.Done()
			receiver.collectOnce(context.Background())
		}()
		go func() {
			defer wg.Done()
			release()
			release()
		}()
		wg.Wait()
	}
}
