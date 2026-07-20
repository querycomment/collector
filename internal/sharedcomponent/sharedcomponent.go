// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// Package sharedcomponent allows receiver factories for different signals to
// share one underlying component keyed by their common configuration.
package sharedcomponent

import (
	"container/ring"
	"context"
	"errors"
	"sync"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componentstatus"
)

// Map owns shared component runtimes. Every LoadOrStore call returns a distinct
// lifecycle lease, while Unwrap returns the one underlying component shared by
// all leases for a key.
type Map[K comparable, V component.Component] struct {
	mu         sync.Mutex
	components map[K]*shared[V]
}

func NewMap[K comparable, V component.Component]() *Map[K, V] {
	return &Map[K, V]{components: make(map[K]*shared[V])}
}

// LoadOrStore returns a new lease for the existing component at key or creates
// the component atomically. A lease must be started and shut down independently
// from every other lease returned for the same key.
func (m *Map[K, V]) LoadOrStore(key K, create func() (V, error)) (*Component[V], error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if existing, ok := m.components[key]; ok {
		if existing.addLease() {
			return newComponent(existing), nil
		}
		// A terminal runtime may still be in the map while its final lifecycle
		// callback is returning. Do not hand it to a newly constructed pipeline.
		delete(m.components, key)
	}

	underlying, err := create()
	if err != nil {
		return nil, err
	}
	runtime := &shared[V]{
		component:  underlying,
		accepting:  true,
		openLeases: 1,
	}
	runtime.remove = func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		// A failed runtime can be replaced before its original leases are
		// released. Never let an old runtime remove its replacement.
		if m.components[key] == runtime {
			delete(m.components, key)
		}
	}
	m.components[key] = runtime
	return newComponent(runtime), nil
}

type leaseState uint8

const (
	leaseNew leaseState = iota
	leaseStarted
	leaseStartFailed
	leaseReleased
)

// Component is one lifecycle lease on a shared underlying component. Calling
// Start or Shutdown more than once on this value can never acquire or release
// another lease.
type Component[V component.Component] struct {
	shared *shared[V]

	mu          sync.Mutex
	state       leaseState
	startErr    error
	shutdownErr error
	reporterID  uint64
	release     []func()
}

func newComponent[V component.Component](runtime *shared[V]) *Component[V] {
	return &Component[V]{shared: runtime}
}

func (c *Component[V]) Unwrap() V {
	return c.shared.component
}

// AddReleaseHook registers cleanup belonging to this lease. Hooks run exactly
// once, in reverse registration order, before this lease releases the shared
// runtime. This is intended for signal-specific registrations on the shared
// component, such as a metrics or logs consumer.
func (c *Component[V]) AddReleaseHook(hook func()) error {
	if hook == nil {
		return errors.New("shared component release hook is nil")
	}

	c.mu.Lock()
	if c.state != leaseReleased {
		c.release = append(c.release, hook)
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()

	// Avoid leaking a resource if construction races with teardown. The caller
	// still receives an error because the hook was not bound to the lease.
	hook()
	return errors.New("shared component lease is already released")
}

func (c *Component[V]) Start(ctx context.Context, host component.Host) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch c.state {
	case leaseStarted:
		return errors.New("shared component lease is already started")
	case leaseStartFailed:
		return c.startErr
	case leaseReleased:
		return errors.New("shared component lease is already released")
	}

	reporterID, err := c.shared.acquire(ctx, host)
	c.reporterID = reporterID
	if err != nil {
		c.state = leaseStartFailed
		c.startErr = err
		return err
	}
	c.state = leaseStarted
	return nil
}

func (c *Component[V]) Shutdown(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.state == leaseReleased {
		return c.shutdownErr
	}

	for i := len(c.release) - 1; i >= 0; i-- {
		c.release[i]()
	}
	c.release = nil

	c.shutdownErr = c.shared.releaseLease(ctx, c.state == leaseStarted, c.reporterID)
	c.state = leaseReleased
	return c.shutdownErr
}

type shared[V component.Component] struct {
	component V
	remove    func()

	mu             sync.Mutex
	accepting      bool
	startAttempted bool
	startErr       error
	shutdownErr    error
	openLeases     int
	activeLeases   int
	stopped        bool
	host           *hostWrapper
}

// addLease is called while the owning map is locked. Lifecycle methods never
// hold this mutex while acquiring the map mutex, which keeps lock ordering safe.
func (s *shared[V]) addLease() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.accepting {
		return false
	}
	s.openLeases++
	return true
}

func (s *shared[V]) acquire(ctx context.Context, host component.Host) (uint64, error) {
	s.mu.Lock()
	if s.startErr != nil {
		reporterID := s.addReporter(host)
		err := s.startErr
		s.mu.Unlock()
		return reporterID, err
	}
	if s.stopped || !s.accepting {
		s.mu.Unlock()
		return 0, errors.New("shared component runtime is already stopped")
	}
	if s.startAttempted {
		reporterID := s.addReporter(host)
		s.activeLeases++
		s.mu.Unlock()
		return reporterID, nil
	}

	s.startAttempted = true
	s.host = newHostWrapper(host)
	reporterID := s.addReporter(host)
	s.host.Report(componentstatus.NewEvent(componentstatus.StatusStarting))
	err := s.component.Start(ctx, s.host)
	if err != nil {
		s.startErr = err
		s.accepting = false
		s.host.Report(componentstatus.NewPermanentErrorEvent(err))
		s.mu.Unlock()
		s.remove()
		return reporterID, err
	}
	s.activeLeases = 1
	s.mu.Unlock()
	return reporterID, nil
}

func (s *shared[V]) addReporter(host component.Host) uint64 {
	if s.host == nil {
		return 0
	}
	reporter, ok := host.(componentstatus.Reporter)
	if !ok {
		return 0
	}
	return s.host.addReporter(reporter)
}

func (s *shared[V]) releaseLease(ctx context.Context, started bool, reporterID uint64) error {
	s.mu.Lock()
	if s.openLeases > 0 {
		s.openLeases--
	}

	if !started {
		if s.host != nil {
			s.host.removeReporter(reporterID)
		}
		remove := s.openLeases == 0 && !s.startAttempted && s.accepting
		if remove {
			s.accepting = false
			s.stopped = true
		}
		err := s.shutdownErr
		s.mu.Unlock()
		if remove {
			s.remove()
		}
		return err
	}

	// A started Component owns exactly one active lease, so this cannot be
	// decremented by an unstarted or already-released Component.
	if s.activeLeases > 0 {
		s.activeLeases--
	}
	if s.activeLeases > 0 {
		if s.host != nil {
			s.host.removeReporter(reporterID)
		}
		s.mu.Unlock()
		return nil
	}

	s.accepting = false
	s.stopped = true
	if s.host != nil {
		s.host.Report(componentstatus.NewEvent(componentstatus.StatusStopping))
	}
	s.shutdownErr = s.component.Shutdown(ctx)
	if s.host != nil {
		if s.shutdownErr != nil {
			s.host.Report(componentstatus.NewPermanentErrorEvent(s.shutdownErr))
		} else {
			s.host.Report(componentstatus.NewEvent(componentstatus.StatusStopped))
		}
		s.host.removeReporter(reporterID)
	}
	err := s.shutdownErr
	s.mu.Unlock()
	s.remove()
	return err
}

type hostWrapper struct {
	component.Host

	mu             sync.Mutex
	nextReporterID uint64
	reporters      map[uint64]componentstatus.Reporter
	history        *ring.Ring
}

func newHostWrapper(host component.Host) *hostWrapper {
	return &hostWrapper{
		Host:      host,
		reporters: make(map[uint64]componentstatus.Reporter, 2),
		history:   ring.New(5),
	}
}

func (h *hostWrapper) Report(event *componentstatus.Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.history.Value = event
	h.history = h.history.Next()
	for _, reporter := range h.reporters {
		reporter.Report(event)
	}
}

func (h *hostWrapper) addReporter(reporter componentstatus.Reporter) uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.nextReporterID++
	reporterID := h.nextReporterID
	h.history.Do(func(value any) {
		if event, ok := value.(*componentstatus.Event); ok {
			reporter.Report(event)
		}
	})
	h.reporters[reporterID] = reporter
	return reporterID
}

func (h *hostWrapper) removeReporter(reporterID uint64) {
	if reporterID == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.reporters, reporterID)
}

var (
	_ component.Host           = (*hostWrapper)(nil)
	_ componentstatus.Reporter = (*hostWrapper)(nil)
)
