// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package querymetrics

import (
	"context"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/collector/component"
)

type Snapshot[T any] struct {
	CollectedAt time.Time
	Rows        []T
}

type SnapshotStore[T any] struct {
	current atomic.Pointer[Snapshot[T]]
}

func NewSnapshotStore[T any]() *SnapshotStore[T] {
	return &SnapshotStore[T]{}
}

func (s *SnapshotStore[T]) Publish(rows []T, collectedAt time.Time) {
	copied := append([]T(nil), rows...)
	s.current.Store(&Snapshot[T]{
		CollectedAt: collectedAt,
		Rows:        copied,
	})
}

func (s *SnapshotStore[T]) Load() Snapshot[T] {
	current := s.current.Load()
	if current == nil {
		return Snapshot[T]{}
	}
	return Snapshot[T]{
		CollectedAt: current.CollectedAt,
		Rows:        append([]T(nil), current.Rows...),
	}
}

func (*SnapshotStore[T]) Start(context.Context, component.Host) error {
	return nil
}

func (*SnapshotStore[T]) Shutdown(context.Context) error {
	return nil
}

var _ component.Component = (*SnapshotStore[struct{}])(nil)
