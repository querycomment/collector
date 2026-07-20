// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/querycomment/collector/internal/sharedcomponent"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver/receivertest"
)

func TestPollingReceiverCollectsOnceForMetricsAndLogs(t *testing.T) {
	collected := make(chan bool, 1)
	receiver, err := NewPollingReceiver(
		receivertest.NewNopSettings(component.MustNewType("test")),
		time.Hour,
		func(context.Context, component.Host) error { return nil },
		func(context.Context) error { return nil },
		func(_ context.Context, plans bool) (Signals, error) {
			collected <- plans
			return testSignals(), nil
		},
	)
	require.NoError(t, err)
	metrics := new(consumertest.MetricsSink)
	logs := new(consumertest.LogsSink)
	require.NoError(t, receiver.RegisterMetricsConsumer(metrics))
	require.NoError(t, receiver.RegisterLogsConsumer(logs))
	require.NoError(t, receiver.Start(context.Background(), nil))
	t.Cleanup(func() { require.NoError(t, receiver.Shutdown(context.Background())) })

	select {
	case plans := <-collected:
		assert.True(t, plans)
	case <-time.After(time.Second):
		t.Fatal("collection did not run")
	}
	require.Eventually(t, func() bool {
		return len(metrics.AllMetrics()) == 1 && len(logs.AllLogs()) == 1
	}, time.Second, time.Millisecond)
}

func TestPollingReceiverSkipsPlanWorkWithoutLogsConsumer(t *testing.T) {
	collected := make(chan bool, 1)
	receiver, err := NewPollingReceiver(
		receivertest.NewNopSettings(component.MustNewType("test")),
		time.Hour,
		func(context.Context, component.Host) error { return nil },
		func(context.Context) error { return nil },
		func(_ context.Context, plans bool) (Signals, error) {
			collected <- plans
			return testSignals(), nil
		},
	)
	require.NoError(t, err)
	require.NoError(t, receiver.RegisterMetricsConsumer(new(consumertest.MetricsSink)))
	require.NoError(t, receiver.Start(context.Background(), nil))
	t.Cleanup(func() { require.NoError(t, receiver.Shutdown(context.Background())) })
	assert.False(t, <-collected)
}

func TestPollingReceiverLifecycleAndRegistrationValidation(t *testing.T) {
	var starts atomic.Int64
	var shutdowns atomic.Int64
	receiver, err := NewPollingReceiver(
		receivertest.NewNopSettings(component.MustNewType("test")),
		time.Hour,
		func(context.Context, component.Host) error { starts.Add(1); return nil },
		func(context.Context) error { shutdowns.Add(1); return nil },
		func(context.Context, bool) (Signals, error) { return Signals{}, errors.New("collect") },
	)
	require.NoError(t, err)
	require.Error(t, receiver.RegisterMetricsConsumer(nil))
	require.Error(t, receiver.RegisterLogsConsumer(nil))
	require.NoError(t, receiver.RegisterMetricsConsumer(new(consumertest.MetricsSink)))
	require.Error(t, receiver.RegisterMetricsConsumer(new(consumertest.MetricsSink)))
	require.NoError(t, receiver.Start(context.Background(), nil))
	require.Error(t, receiver.Start(context.Background(), nil))
	require.NoError(t, receiver.Shutdown(context.Background()))
	require.NoError(t, receiver.Shutdown(context.Background()))
	require.ErrorContains(t, receiver.Start(context.Background(), nil), "stopped")
	_, err = receiver.AcquireMetricsConsumer(new(consumertest.MetricsSink))
	require.ErrorContains(t, err, "stopped")
	_, err = receiver.AcquireLogsConsumer(new(consumertest.LogsSink))
	require.ErrorContains(t, err, "stopped")
	assert.Equal(t, int64(1), starts.Load())
	assert.Equal(t, int64(1), shutdowns.Load())
}

func TestSharedPollingReceiverSignalLifecycle(t *testing.T) {
	var starts atomic.Int64
	var shutdowns atomic.Int64
	plans := make(chan bool, 2)
	runtime, err := NewPollingReceiver(
		receivertest.NewNopSettings(component.MustNewType("test")),
		time.Hour,
		func(context.Context, component.Host) error { starts.Add(1); return nil },
		func(context.Context) error { shutdowns.Add(1); return nil },
		func(_ context.Context, includePlanLogs bool) (Signals, error) {
			plans <- includePlanLogs
			return testSignals(), nil
		},
		WithInitialDelay(time.Hour),
	)
	require.NoError(t, err)

	shared := sharedcomponent.NewMap[string, *PollingReceiver]()
	metricsLease, err := shared.LoadOrStore("database", func() (*PollingReceiver, error) {
		return runtime, nil
	})
	require.NoError(t, err)
	logsLease, err := shared.LoadOrStore("database", func() (*PollingReceiver, error) {
		return nil, errors.New("must share the polling runtime")
	})
	require.NoError(t, err)
	metrics := new(consumertest.MetricsSink)
	logs := new(consumertest.LogsSink)
	releaseMetrics, err := runtime.AcquireMetricsConsumer(metrics)
	require.NoError(t, err)
	require.NoError(t, metricsLease.AddReleaseHook(releaseMetrics))
	releaseLogs, err := runtime.AcquireLogsConsumer(logs)
	require.NoError(t, err)
	require.NoError(t, logsLease.AddReleaseHook(releaseLogs))

	host := componenttest.NewNopHost()
	require.NoError(t, metricsLease.Start(context.Background(), host))
	require.NoError(t, logsLease.Start(context.Background(), host))
	assert.Equal(t, int64(1), starts.Load())
	runtime.collectOnce(context.Background())
	assert.True(t, <-plans)
	require.Len(t, metrics.AllMetrics(), 1)
	require.Len(t, logs.AllLogs(), 1)

	require.NoError(t, logsLease.Shutdown(context.Background()))
	assert.Zero(t, shutdowns.Load(), "metrics still owns a runtime lease")
	runtime.collectOnce(context.Background())
	assert.False(t, <-plans)
	require.Len(t, metrics.AllMetrics(), 2)
	require.Len(t, logs.AllLogs(), 1)

	require.NoError(t, metricsLease.Shutdown(context.Background()))
	assert.Equal(t, int64(1), shutdowns.Load())
}

func TestNewPollingReceiverValidatesInputs(t *testing.T) {
	settings := receivertest.NewNopSettings(component.MustNewType("test"))
	_, err := NewPollingReceiver(settings, 0, func(context.Context, component.Host) error { return nil }, func(context.Context) error { return nil }, func(context.Context, bool) (Signals, error) { return Signals{}, nil })
	require.Error(t, err)
	_, err = NewPollingReceiver(settings, time.Second, nil, func(context.Context) error { return nil }, func(context.Context, bool) (Signals, error) { return Signals{}, nil })
	require.Error(t, err)
	_, err = NewPollingReceiver(
		settings,
		time.Second,
		func(context.Context, component.Host) error { return nil },
		func(context.Context) error { return nil },
		func(context.Context, bool) (Signals, error) { return Signals{}, nil },
		WithCollectionTimeout(-time.Second),
	)
	require.Error(t, err)
}

func TestPollingReceiverAppliesInitialDelayAndCollectionTimeout(t *testing.T) {
	collected := make(chan time.Duration, 1)
	receiver, err := NewPollingReceiver(
		receivertest.NewNopSettings(component.MustNewType("test")),
		time.Hour,
		func(context.Context, component.Host) error { return nil },
		func(context.Context) error { return nil },
		func(ctx context.Context, _ bool) (Signals, error) {
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			collected <- time.Until(deadline)
			return Signals{}, nil
		},
		WithInitialDelay(50*time.Millisecond),
		WithCollectionTimeout(time.Second),
	)
	require.NoError(t, err)
	require.NoError(t, receiver.Start(context.Background(), nil))
	t.Cleanup(func() { require.NoError(t, receiver.Shutdown(context.Background())) })

	select {
	case <-collected:
		t.Fatal("collection ignored its initial delay")
	case <-time.After(10 * time.Millisecond):
	}
	select {
	case remaining := <-collected:
		require.Positive(t, remaining)
		require.LessOrEqual(t, remaining, time.Second)
	case <-time.After(time.Second):
		t.Fatal("delayed collection did not run")
	}
}

func testSignals() Signals {
	metrics := pmetric.NewMetrics()
	metric := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	metric.SetName("test")
	metric.SetEmptyGauge().DataPoints().AppendEmpty().SetIntValue(1)
	logs := plog.NewLogs()
	logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("test")
	return Signals{Metrics: metrics, Logs: logs}
}
