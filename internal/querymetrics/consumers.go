// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"context"
	"errors"
	"sync"

	"go.opentelemetry.io/collector/consumer"
)

func (r *PollingReceiver) RegisterMetricsConsumer(next consumer.Metrics) error {
	_, err := r.AcquireMetricsConsumer(next)
	return err
}

// AcquireMetricsConsumer registers a metrics consumer and returns an
// idempotent function that unregisters it. Shared component leases should bind
// the returned function to their release lifecycle.
func (r *PollingReceiver) AcquireMetricsConsumer(next consumer.Metrics) (func(), error) {
	if next == nil {
		return nil, errors.New("metrics consumer is nil")
	}
	registration := newConsumerRegistration(next)
	r.consumersMu.Lock()
	if r.consumersClosed {
		r.consumersMu.Unlock()
		return nil, errors.New("query receiver is already stopped")
	}
	if r.metricsConsumer != nil {
		r.consumersMu.Unlock()
		return nil, errors.New("metrics consumer is already registered")
	}
	r.metricsConsumer = registration
	r.consumersMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			r.consumersMu.Lock()
			if r.metricsConsumer == registration {
				r.metricsConsumer = nil
			}
			r.consumersMu.Unlock()
			registration.close()
		})
	}, nil
}

func (r *PollingReceiver) RegisterLogsConsumer(next consumer.Logs) error {
	_, err := r.AcquireLogsConsumer(next)
	return err
}

// AcquireLogsConsumer registers a logs consumer and returns an idempotent
// function that unregisters it. Once the function returns, no in-flight or
// future delivery can call that consumer.
func (r *PollingReceiver) AcquireLogsConsumer(next consumer.Logs) (func(), error) {
	if next == nil {
		return nil, errors.New("logs consumer is nil")
	}
	registration := newConsumerRegistration(next)
	r.consumersMu.Lock()
	if r.consumersClosed {
		r.consumersMu.Unlock()
		return nil, errors.New("query receiver is already stopped")
	}
	if r.logsConsumer != nil {
		r.consumersMu.Unlock()
		return nil, errors.New("logs consumer is already registered")
	}
	r.logsConsumer = registration
	r.consumersMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			r.consumersMu.Lock()
			if r.logsConsumer == registration {
				r.logsConsumer = nil
			}
			r.consumersMu.Unlock()
			registration.close()
		})
	}, nil
}

// consumerRegistration prevents a signal consumer from being called after its
// owning lease has released it. close waits only for deliveries that already
// acquired the registration; new deliveries fail closed.
type consumerRegistration[T any] struct {
	mu             sync.Mutex
	consumer       T
	lifetimeCtx    context.Context
	cancelLifetime context.CancelFunc
	closed         bool
	closeDone      chan struct{}
	inFlight       sync.WaitGroup
}

func newConsumerRegistration[T any](next T) *consumerRegistration[T] {
	lifetimeCtx, cancelLifetime := context.WithCancel(context.Background())
	return &consumerRegistration[T]{
		consumer:       next,
		lifetimeCtx:    lifetimeCtx,
		cancelLifetime: cancelLifetime,
		closeDone:      make(chan struct{}),
	}
}

func (r *consumerRegistration[T]) consume(
	ctx context.Context,
	consume func(context.Context, T) error,
) (bool, error) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return false, nil
	}
	r.inFlight.Add(1)
	next := r.consumer
	lifetimeCtx := r.lifetimeCtx
	r.mu.Unlock()

	defer r.inFlight.Done()
	deliveryCtx, cancelDelivery := context.WithCancel(ctx)
	stopCancellation := context.AfterFunc(lifetimeCtx, cancelDelivery)
	defer func() {
		stopCancellation()
		cancelDelivery()
	}()
	return true, consume(deliveryCtx, next)
}

func (r *consumerRegistration[T]) close() {
	r.mu.Lock()
	if r.closed {
		closeDone := r.closeDone
		r.mu.Unlock()
		<-closeDone
		return
	}
	r.closed = true
	cancelLifetime := r.cancelLifetime
	closeDone := r.closeDone
	r.mu.Unlock()
	cancelLifetime()
	r.inFlight.Wait()
	close(closeDone)
}
