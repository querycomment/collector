// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package sharedcomponent

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
)

type testComponent struct {
	component.StartFunc
	component.ShutdownFunc
}

func TestLoadOrStoreSharesRuntimeThroughDistinctLeasesConcurrently(t *testing.T) {
	components := NewMap[string, *testComponent]()
	var creations atomic.Int64
	results := make([]*Component[*testComponent], 32)

	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			shared, err := components.LoadOrStore("database", func() (*testComponent, error) {
				creations.Add(1)
				return &testComponent{}, nil
			})
			require.NoError(t, err)
			results[i] = shared
		}()
	}
	wg.Wait()

	require.Equal(t, int64(1), creations.Load())
	for _, result := range results[1:] {
		assert.NotSame(t, results[0], result)
		assert.Same(t, results[0].Unwrap(), result.Unwrap())
	}
}

func TestCreationErrorIsNotCached(t *testing.T) {
	components := NewMap[string, *testComponent]()
	wantErr := errors.New("create")
	_, err := components.LoadOrStore("database", func() (*testComponent, error) {
		return nil, wantErr
	})
	require.ErrorIs(t, err, wantErr)

	created := &testComponent{}
	shared, err := components.LoadOrStore("database", func() (*testComponent, error) {
		return created, nil
	})
	require.NoError(t, err)
	assert.Same(t, created, shared.Unwrap())
}

func TestLifecycleRunsOnceAndShutdownAllowsRecreation(t *testing.T) {
	components := NewMap[string, *testComponent]()
	var starts atomic.Int64
	var shutdowns atomic.Int64
	underlying := &testComponent{
		StartFunc: func(context.Context, component.Host) error {
			starts.Add(1)
			return nil
		},
		ShutdownFunc: func(context.Context) error {
			shutdowns.Add(1)
			return nil
		},
	}
	first, err := components.LoadOrStore("database", func() (*testComponent, error) {
		return underlying, nil
	})
	require.NoError(t, err)
	second, err := components.LoadOrStore("database", func() (*testComponent, error) {
		return nil, errors.New("must not create twice")
	})
	require.NoError(t, err)

	host := componenttest.NewNopHost()
	require.NoError(t, first.Start(context.Background(), host))
	require.NoError(t, second.Start(context.Background(), host))
	require.ErrorContains(t, first.Start(context.Background(), host), "already started")
	require.NoError(t, first.Shutdown(context.Background()))
	assert.Equal(t, int64(0), shutdowns.Load(), "the first lease release must keep the runtime running")
	require.NoError(t, first.Shutdown(context.Background()))
	assert.Equal(t, int64(0), shutdowns.Load(), "double shutdown must not release a second lease")
	require.NoError(t, second.Shutdown(context.Background()))
	assert.Equal(t, int64(1), starts.Load())
	assert.Equal(t, int64(1), shutdowns.Load())

	recreated, err := components.LoadOrStore("database", func() (*testComponent, error) {
		return underlying, nil
	})
	require.NoError(t, err)
	assert.NotSame(t, first, recreated, "a new lease wrapper is always returned")
	assert.Same(t, underlying, recreated.Unwrap())
}

func TestUnstartedLeaseCannotReleaseStartedLease(t *testing.T) {
	components := NewMap[string, *testComponent]()
	var shutdowns atomic.Int64
	started, err := components.LoadOrStore("database", func() (*testComponent, error) {
		return &testComponent{ShutdownFunc: func(context.Context) error {
			shutdowns.Add(1)
			return nil
		}}, nil
	})
	require.NoError(t, err)
	unstarted, err := components.LoadOrStore("database", func() (*testComponent, error) {
		return nil, errors.New("must not create twice")
	})
	require.NoError(t, err)

	require.NoError(t, started.Start(context.Background(), componenttest.NewNopHost()))
	require.NoError(t, unstarted.Shutdown(context.Background()))
	require.NoError(t, unstarted.Shutdown(context.Background()))
	assert.Zero(t, shutdowns.Load())
	require.NoError(t, started.Shutdown(context.Background()))
	assert.Equal(t, int64(1), shutdowns.Load())
	require.ErrorContains(t, unstarted.Start(context.Background(), componenttest.NewNopHost()), "released")
}

func TestStartErrorIsRetainedForExistingLeasesAndRuntimeIsReplaced(t *testing.T) {
	components := NewMap[string, *testComponent]()
	wantErr := errors.New("start")
	var starts atomic.Int64
	first, err := components.LoadOrStore("database", func() (*testComponent, error) {
		return &testComponent{StartFunc: func(context.Context, component.Host) error {
			starts.Add(1)
			return wantErr
		}}, nil
	})
	require.NoError(t, err)
	second, err := components.LoadOrStore("database", func() (*testComponent, error) {
		return nil, errors.New("must not create twice")
	})
	require.NoError(t, err)

	require.ErrorIs(t, first.Start(context.Background(), componenttest.NewNopHost()), wantErr)
	require.ErrorIs(t, first.Start(context.Background(), componenttest.NewNopHost()), wantErr)
	require.ErrorIs(t, second.Start(context.Background(), componenttest.NewNopHost()), wantErr)
	assert.Equal(t, int64(1), starts.Load())

	replacement := &testComponent{}
	recreated, err := components.LoadOrStore("database", func() (*testComponent, error) {
		return replacement, nil
	})
	require.NoError(t, err)
	assert.Same(t, replacement, recreated.Unwrap())
	require.NoError(t, first.Shutdown(context.Background()))
	require.NoError(t, second.Shutdown(context.Background()))
}

func TestUnstartedFinalLeaseAllowsRecreation(t *testing.T) {
	components := NewMap[string, *testComponent]()
	firstUnderlying := &testComponent{}
	first, err := components.LoadOrStore("database", func() (*testComponent, error) {
		return firstUnderlying, nil
	})
	require.NoError(t, err)
	require.NoError(t, first.Shutdown(context.Background()))

	secondUnderlying := &testComponent{}
	second, err := components.LoadOrStore("database", func() (*testComponent, error) {
		return secondUnderlying, nil
	})
	require.NoError(t, err)
	assert.Same(t, secondUnderlying, second.Unwrap())
}

func TestReleaseHooksRunOnceForEveryLeaseState(t *testing.T) {
	components := NewMap[string, *testComponent]()
	lease, err := components.LoadOrStore("database", func() (*testComponent, error) {
		return &testComponent{}, nil
	})
	require.NoError(t, err)

	var calls atomic.Int64
	require.Error(t, lease.AddReleaseHook(nil))
	require.NoError(t, lease.AddReleaseHook(func() { calls.Add(1) }))
	require.NoError(t, lease.Shutdown(context.Background()))
	require.NoError(t, lease.Shutdown(context.Background()))
	assert.Equal(t, int64(1), calls.Load())

	require.ErrorContains(t, lease.AddReleaseHook(func() { calls.Add(1) }), "already released")
	assert.Equal(t, int64(2), calls.Load(), "a late hook is released immediately instead of leaking")
}

func TestConcurrentLeaseLifecycle(t *testing.T) {
	components := NewMap[string, *testComponent]()
	var starts atomic.Int64
	var shutdowns atomic.Int64
	const leaseCount = 64
	leases := make([]*Component[*testComponent], leaseCount)
	for i := range leases {
		lease, err := components.LoadOrStore("database", func() (*testComponent, error) {
			return &testComponent{
				StartFunc: func(context.Context, component.Host) error {
					starts.Add(1)
					return nil
				},
				ShutdownFunc: func(context.Context) error {
					shutdowns.Add(1)
					return nil
				},
			}, nil
		})
		require.NoError(t, err)
		leases[i] = lease
	}

	var wg sync.WaitGroup
	for _, lease := range leases {
		wg.Add(1)
		go func() {
			defer wg.Done()
			require.NoError(t, lease.Start(context.Background(), componenttest.NewNopHost()))
		}()
	}
	wg.Wait()
	for _, lease := range leases {
		wg.Add(1)
		go func() {
			defer wg.Done()
			require.NoError(t, lease.Shutdown(context.Background()))
			require.NoError(t, lease.Shutdown(context.Background()))
		}()
	}
	wg.Wait()

	assert.Equal(t, int64(1), starts.Load())
	assert.Equal(t, int64(1), shutdowns.Load())
}

func TestDifferentKeysCreateDifferentComponents(t *testing.T) {
	components := NewMap[string, *testComponent]()
	first, err := components.LoadOrStore("first", func() (*testComponent, error) {
		return &testComponent{}, nil
	})
	require.NoError(t, err)
	second, err := components.LoadOrStore("second", func() (*testComponent, error) {
		return &testComponent{}, nil
	})
	require.NoError(t, err)
	assert.NotSame(t, first.Unwrap(), second.Unwrap())
}
