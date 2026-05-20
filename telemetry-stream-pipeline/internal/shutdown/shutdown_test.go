package shutdown

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRun_PriorityOrder(t *testing.T) {
	r := NewRegistry()
	var mu sync.Mutex
	var seq []string
	mark := func(name string) HookFunc {
		return func(ctx context.Context) error {
			mu.Lock()
			seq = append(seq, name)
			mu.Unlock()
			return nil
		}
	}
	r.Register(Hook{Name: "low", Priority: 1, Fn: mark("low")})
	r.Register(Hook{Name: "high", Priority: 10, Fn: mark("high")})
	r.Register(Hook{Name: "mid", Priority: 5, Fn: mark("mid")})

	_, err := r.Run(context.Background(), time.Second)
	require.NoError(t, err)
	assert.Equal(t, []string{"high", "mid", "low"}, seq)
}

func TestRun_SamePriorityRunsConcurrently(t *testing.T) {
	r := NewRegistry()
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32

	hook := func(ctx context.Context) error {
		now := inFlight.Add(1)
		for {
			cur := maxInFlight.Load()
			if cur >= now || maxInFlight.CompareAndSwap(cur, now) {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
		inFlight.Add(-1)
		return nil
	}
	r.Register(Hook{Name: "a", Priority: 1, Fn: hook})
	r.Register(Hook{Name: "b", Priority: 1, Fn: hook})
	r.Register(Hook{Name: "c", Priority: 1, Fn: hook})

	_, err := r.Run(context.Background(), time.Second)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, maxInFlight.Load(), int32(2),
		"same-priority hooks should run concurrently")
}

func TestRun_HookErrorsAggregated(t *testing.T) {
	r := NewRegistry()
	r.Register(Hook{Name: "ok", Priority: 1, Fn: func(context.Context) error { return nil }})
	r.Register(Hook{Name: "boom", Priority: 1, Fn: func(context.Context) error { return errors.New("kaboom") }})

	_, err := r.Run(context.Background(), time.Second)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "boom")
}

func TestRun_PerHookTimeoutCancelsLongHook(t *testing.T) {
	r := NewRegistry()
	r.Register(Hook{
		Name:    "slow",
		Timeout: 50 * time.Millisecond,
		Fn: func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(2 * time.Second):
				return nil
			}
		},
	})
	start := time.Now()
	res, err := r.Run(context.Background(), time.Second)
	elapsed := time.Since(start)
	require.Error(t, err)
	assert.Less(t, elapsed, 500*time.Millisecond)
	require.Len(t, res, 1)
	assert.ErrorIs(t, res[0].Err, context.DeadlineExceeded)
}

func TestRun_NilHookFnIgnored(t *testing.T) {
	r := NewRegistry()
	r.Register(Hook{Name: "nil-fn", Fn: nil})
	res, err := r.Run(context.Background(), time.Second)
	require.NoError(t, err)
	assert.Empty(t, res)
}
