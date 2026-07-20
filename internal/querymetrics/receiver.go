// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/zap"
)

type Signals struct {
	Metrics pmetric.Metrics
	Logs    plog.Logs
}

type CollectFunc func(context.Context, bool) (Signals, error)

// PollingReceiver owns one collection loop and can feed both signal pipelines.
// The collect callback receives true only when a logs consumer is registered,
// allowing database plan work to be skipped in metrics-only deployments.
type PollingReceiver struct {
	logger       *zap.Logger
	interval     time.Duration
	initialDelay time.Duration
	timeout      time.Duration
	start        func(context.Context, component.Host) error
	shutdown     func(context.Context) error
	collect      CollectFunc

	consumersMu     sync.RWMutex
	metricsConsumer *consumerRegistration[consumer.Metrics]
	logsConsumer    *consumerRegistration[consumer.Logs]
	consumersClosed bool

	lifecycleMu sync.Mutex
	cancel      context.CancelFunc
	done        chan struct{}
	stopped     bool
	shutdownErr error
}

type PollingOption func(*PollingReceiver) error

func WithInitialDelay(delay time.Duration) PollingOption {
	return func(receiver *PollingReceiver) error {
		if delay < 0 {
			return fmt.Errorf("query initial delay must not be negative, got %s", delay)
		}
		receiver.initialDelay = delay
		return nil
	}
}

func WithCollectionTimeout(timeout time.Duration) PollingOption {
	return func(receiver *PollingReceiver) error {
		if timeout < 0 {
			return fmt.Errorf("query collection timeout must not be negative, got %s", timeout)
		}
		receiver.timeout = timeout
		return nil
	}
}

func NewPollingReceiver(
	settings receiver.Settings,
	interval time.Duration,
	start func(context.Context, component.Host) error,
	shutdown func(context.Context) error,
	collect CollectFunc,
	options ...PollingOption,
) (*PollingReceiver, error) {
	if interval <= 0 {
		return nil, fmt.Errorf("query collection interval must be greater than zero, got %s", interval)
	}
	if start == nil || shutdown == nil || collect == nil {
		return nil, errors.New("query receiver requires start, shutdown, and collect callbacks")
	}
	pollingReceiver := &PollingReceiver{
		logger:   settings.Logger,
		interval: interval,
		start:    start,
		shutdown: shutdown,
		collect:  collect,
	}
	for _, option := range options {
		if option == nil {
			return nil, errors.New("query receiver polling option is nil")
		}
		if err := option(pollingReceiver); err != nil {
			return nil, err
		}
	}
	return pollingReceiver, nil
}

func (r *PollingReceiver) Start(ctx context.Context, host component.Host) error {
	r.lifecycleMu.Lock()
	defer r.lifecycleMu.Unlock()
	if r.stopped {
		return errors.New("query receiver is already stopped")
	}
	if r.cancel != nil {
		return errors.New("query receiver is already started")
	}
	if err := r.start(ctx, host); err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	r.done = make(chan struct{})
	go r.run(runCtx, r.done)
	return nil
}

func (r *PollingReceiver) run(ctx context.Context, done chan struct{}) {
	defer close(done)
	if r.initialDelay > 0 {
		timer := time.NewTimer(r.initialDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
	r.collectOnce(ctx)
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.collectOnce(ctx)
		}
	}
}

func (r *PollingReceiver) collectOnce(ctx context.Context) {
	r.consumersMu.RLock()
	metricsConsumer := r.metricsConsumer
	logsConsumer := r.logsConsumer
	r.consumersMu.RUnlock()

	collectCtx := ctx
	cancel := func() {}
	if r.timeout > 0 {
		collectCtx, cancel = context.WithTimeout(ctx, r.timeout)
	}
	signals, err := r.collect(collectCtx, logsConsumer != nil)
	cancel()
	if err != nil {
		r.logger.Error("query collection failed", zap.Error(err))
		return
	}
	if metricsConsumer != nil && signals.Metrics.DataPointCount() > 0 {
		if delivered, err := metricsConsumer.consume(ctx, func(deliveryCtx context.Context, next consumer.Metrics) error {
			return next.ConsumeMetrics(deliveryCtx, signals.Metrics)
		}); delivered && err != nil {
			r.logger.Error("query metrics consumer failed", zap.Error(err))
		}
	}
	if logsConsumer != nil && signals.Logs.LogRecordCount() > 0 {
		if delivered, err := logsConsumer.consume(ctx, func(deliveryCtx context.Context, next consumer.Logs) error {
			return next.ConsumeLogs(deliveryCtx, signals.Logs)
		}); delivered && err != nil {
			r.logger.Error("query logs consumer failed", zap.Error(err))
		}
	}
}

func (r *PollingReceiver) Shutdown(ctx context.Context) error {
	r.lifecycleMu.Lock()
	defer r.lifecycleMu.Unlock()
	if r.stopped {
		return r.shutdownErr
	}
	r.stopped = true
	cancel := r.cancel
	done := r.done
	r.cancel = nil
	r.done = nil

	var waitErr error
	if cancel != nil {
		cancel()
		select {
		case <-done:
		case <-ctx.Done():
			waitErr = ctx.Err()
		}
	}
	r.closeConsumers()
	r.shutdownErr = errors.Join(waitErr, r.shutdown(ctx))
	return r.shutdownErr
}

func (r *PollingReceiver) closeConsumers() {
	r.consumersMu.Lock()
	metricsConsumer := r.metricsConsumer
	logsConsumer := r.logsConsumer
	r.metricsConsumer = nil
	r.logsConsumer = nil
	r.consumersClosed = true
	r.consumersMu.Unlock()
	if metricsConsumer != nil {
		metricsConsumer.close()
	}
	if logsConsumer != nil {
		logsConsumer.close()
	}
}

var (
	_ receiver.Metrics = (*PollingReceiver)(nil)
	_ receiver.Logs    = (*PollingReceiver)(nil)
)
