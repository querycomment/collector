// Copyright QueryComment Authors
// SPDX-License-Identifier: Apache-2.0

package receiverutil

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/receiver"
)

type testReceiver struct {
	name          string
	events        *[]string
	startErr      error
	shutdownErr   error
	shutdownCount int
}

func (r *testReceiver) Start(context.Context, component.Host) error {
	*r.events = append(*r.events, "start "+r.name)
	return r.startErr
}

func (r *testReceiver) Shutdown(context.Context) error {
	*r.events = append(*r.events, "shutdown "+r.name)
	r.shutdownCount++
	return r.shutdownErr
}

type compositeFactory func(...*testReceiver) component.Component

func compositeFactories() map[string]compositeFactory {
	return map[string]compositeFactory{
		"metrics": func(children ...*testReceiver) component.Component {
			receivers := make([]receiver.Metrics, len(children))
			for i, child := range children {
				receivers[i] = child
			}
			return NewCompositeMetrics(receivers...)
		},
		"logs": func(children ...*testReceiver) component.Component {
			receivers := make([]receiver.Logs, len(children))
			for i, child := range children {
				receivers[i] = child
			}
			return NewCompositeLogs(receivers...)
		},
	}
}

func TestCompositeStartsAndStopsInLifecycleOrder(t *testing.T) {
	for name, newComposite := range compositeFactories() {
		t.Run(name, func(t *testing.T) {
			events := []string{}
			first := &testReceiver{name: "first", events: &events}
			second := &testReceiver{name: "second", events: &events}
			composite := newComposite(first, second)

			require.NoError(t, composite.Start(context.Background(), nil))
			require.NoError(t, composite.Shutdown(context.Background()))
			require.NoError(t, composite.Shutdown(context.Background()))
			require.Equal(t, []string{
				"start first",
				"start second",
				"shutdown second",
				"shutdown first",
			}, events)
			require.Equal(t, 1, first.shutdownCount)
			require.Equal(t, 1, second.shutdownCount)
		})
	}
}

func TestCompositeStartFailureShutsDownEveryChildOnce(t *testing.T) {
	for name, newComposite := range compositeFactories() {
		t.Run(name, func(t *testing.T) {
			events := []string{}
			startErr := errors.New("start")
			firstCleanupErr := errors.New("first cleanup")
			secondCleanupErr := errors.New("second cleanup")
			thirdCleanupErr := errors.New("third cleanup")
			first := &testReceiver{name: "first", events: &events, shutdownErr: firstCleanupErr}
			second := &testReceiver{
				name:        "second",
				events:      &events,
				startErr:    startErr,
				shutdownErr: secondCleanupErr,
			}
			third := &testReceiver{name: "third", events: &events, shutdownErr: thirdCleanupErr}
			composite := newComposite(first, second, third)

			err := composite.Start(context.Background(), nil)
			require.ErrorIs(t, err, startErr)
			require.ErrorIs(t, err, firstCleanupErr)
			require.ErrorIs(t, err, secondCleanupErr)
			require.ErrorIs(t, err, thirdCleanupErr)
			require.Equal(t, []string{
				"start first",
				"start second",
				"shutdown third",
				"shutdown second",
				"shutdown first",
			}, events)

			shutdownErr := composite.Shutdown(context.Background())
			require.ErrorIs(t, shutdownErr, firstCleanupErr)
			require.ErrorIs(t, shutdownErr, secondCleanupErr)
			require.ErrorIs(t, shutdownErr, thirdCleanupErr)
			require.Equal(t, 1, first.shutdownCount)
			require.Equal(t, 1, second.shutdownCount)
			require.Equal(t, 1, third.shutdownCount)
		})
	}
}

func TestCompositeShutdownBeforeStartIsSafe(t *testing.T) {
	for name, newComposite := range compositeFactories() {
		t.Run(name, func(t *testing.T) {
			events := []string{}
			firstErr := errors.New("first")
			secondErr := errors.New("second")
			first := &testReceiver{name: "first", events: &events, shutdownErr: firstErr}
			second := &testReceiver{name: "second", events: &events, shutdownErr: secondErr}
			composite := newComposite(first, second)

			err := composite.Shutdown(context.Background())
			require.ErrorIs(t, err, firstErr)
			require.ErrorIs(t, err, secondErr)
			require.Equal(t, []string{"shutdown second", "shutdown first"}, events)

			err = composite.Shutdown(context.Background())
			require.ErrorIs(t, err, firstErr)
			require.ErrorIs(t, err, secondErr)
			require.Equal(t, 1, first.shutdownCount)
			require.Equal(t, 1, second.shutdownCount)
		})
	}
}
