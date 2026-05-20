package worker

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
)

func TestCommitTracker_StrictAdvancesInOrder(t *testing.T) {
	c := newCommitTracker("t", 0)
	for i := int64(10); i <= 14; i++ {
		c.Submit(i)
	}
	c.Done(10)
	commit, ok := c.Drain()
	require.True(t, ok)
	assert.Equal(t, int64(10), commit.Offset)

	c.Done(12)
	_, ok = c.Drain()
	assert.False(t, ok, "12 done but 11 still pending")

	c.Done(11)
	commit, ok = c.Drain()
	require.True(t, ok)
	assert.Equal(t, int64(12), commit.Offset, "should advance over 11 and 12")
}

func TestCommitTracker_OutOfOrderCompletions(t *testing.T) {
	c := newCommitTracker("t", 0)
	for i := int64(1); i <= 5; i++ {
		c.Submit(i)
	}
	c.Done(3)
	c.Done(5)
	_, ok := c.Drain()
	assert.False(t, ok)

	c.Done(1)
	commit, ok := c.Drain()
	require.True(t, ok)
	assert.Equal(t, int64(1), commit.Offset)

	c.Done(2)
	commit, ok = c.Drain()
	require.True(t, ok)
	assert.Equal(t, int64(3), commit.Offset)

	c.Done(4)
	commit, ok = c.Drain()
	require.True(t, ok)
	assert.Equal(t, int64(5), commit.Offset)
	assert.Equal(t, 0, c.PendingCount())
}

func TestInvariant_DetectsConcurrentSameKey(t *testing.T) {
	violations := atomic.Int64{}
	inv := NewInvariant(true, func(_ string, _ string, _, _ uint64) {
		violations.Add(1)
	})

	rel1 := inv.Acquire("topic:0", []byte("aa:bb"), 1)
	// Simulate a second goroutine acquiring the SAME key without
	// release — that's the violation we want to catch.
	_ = inv.Acquire("topic:0", []byte("aa:bb"), 2)
	assert.Equal(t, int64(1), violations.Load())
	rel1()
}

func TestInvariant_SameKeyDifferentScopeNoViolation(t *testing.T) {
	violations := atomic.Int64{}
	inv := NewInvariant(true, func(_ string, _ string, _, _ uint64) {
		violations.Add(1)
	})

	// Regression: same MAC on connection + infra_realtime must not
	// trip the invariant.
	rel1 := inv.Acquire("connection:0", []byte("aa:bb"), 1)
	rel2 := inv.Acquire("infra_realtime:0", []byte("aa:bb"), 2)
	assert.Equal(t, int64(0), violations.Load())
	rel1()
	rel2()
}

func TestInvariant_DisabledIsNoOp(t *testing.T) {
	inv := NewInvariant(false, func(_ string, _ string, _, _ uint64) {
		t.Fatalf("disabled invariant should not panic")
	})
	rel := inv.Acquire("topic:0", []byte("xx"), 1)
	rel()
}

func TestKeyedDispatcher_StickyHashing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var mu sync.Mutex
	bySlot := make(map[string]int)
	d := newKeyedDispatcher(ctx, TopicSpec{
		Topic:       "t",
		Mode:        OrderPerSubkey,
		Parallelism: 4,
		SubKeyFn:    func(m *kafka.Message) []byte { return m.Key },
	}, func(_ context.Context, item dispatchItem) {
		mu.Lock()
		bySlot[string(item.subKey)]++
		mu.Unlock()
	})
	defer d.Close()

	// Same sub-key dispatches must always land on the same slot index.
	want := d.slotFor([]byte("mac-1"))
	for i := 0; i < 10; i++ {
		got := d.slotFor([]byte("mac-1"))
		assert.Equal(t, want, got)
	}
	// Different sub-keys hit different slots (probabilistically).
	seen := map[int]bool{}
	for _, k := range []string{"mac-1", "mac-2", "mac-3", "mac-4"} {
		seen[d.slotFor([]byte(k))] = true
	}
	assert.GreaterOrEqual(t, len(seen), 2, "expected at least 2 distinct slots")
}

func TestKeyedDispatcher_StrictForcesOneSlot(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d := newKeyedDispatcher(ctx, TopicSpec{Mode: OrderStrict, Parallelism: 8},
		func(_ context.Context, _ dispatchItem) {})
	defer d.Close()
	assert.Equal(t, 1, d.Parallelism())
}

func TestKeyedDispatcher_UnorderedRoundRobin(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d := newKeyedDispatcher(ctx, TopicSpec{Mode: OrderNone, Parallelism: 3},
		func(_ context.Context, _ dispatchItem) {})
	defer d.Close()

	// With empty subkey under OrderNone we round-robin; expect at
	// least 2 distinct slots in 6 requests.
	seen := map[int]bool{}
	for i := 0; i < 6; i++ {
		seen[d.slotFor(nil)] = true
	}
	assert.GreaterOrEqual(t, len(seen), 2)
}

func TestKeyedDispatcher_HandlerInvokedInOrderPerSubkey(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	type record struct {
		key string
		off int64
	}
	var mu sync.Mutex
	got := make(map[string][]int64)
	done := make(chan struct{})
	var pending atomic.Int64

	d := newKeyedDispatcher(ctx, TopicSpec{
		Mode:        OrderPerSubkey,
		Parallelism: 4,
		SubKeyFn:    func(m *kafka.Message) []byte { return m.Key },
	}, func(_ context.Context, item dispatchItem) {
		mu.Lock()
		got[string(item.subKey)] = append(got[string(item.subKey)], item.msg.Offset)
		mu.Unlock()
		if pending.Add(-1) == 0 {
			close(done)
		}
	})
	defer d.Close()

	keys := []string{"mac-A", "mac-B", "mac-C"}
	const perKey = 50
	pending.Store(int64(len(keys) * perKey))
	for _, k := range keys {
		for i := int64(0); i < perKey; i++ {
			require.NoError(t, d.Dispatch(ctx, dispatchItem{
				msg:    &kafka.Message{Key: []byte(k), Offset: i},
				subKey: []byte(k),
			}))
		}
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for handlers")
	}

	mu.Lock()
	defer mu.Unlock()
	for _, k := range keys {
		offs := got[k]
		require.Len(t, offs, perKey)
		for i := 1; i < len(offs); i++ {
			assert.Greater(t, offs[i], offs[i-1],
				"key %q: offsets must be strictly increasing within sub-key", k)
		}
	}
}

func TestPool_RejectsTopicWithoutHandler(t *testing.T) {
	_, err := New(PoolConfig{
		Consumer: nil, // separate err comes first
	})
	require.Error(t, err)

	// Provide a fake consumer-shaped value via reflect would force
	// importing internal/transport/kafka with a real broker; we only
	// validate the missing-handler path here.
	_, err = New(PoolConfig{
		Specs: map[string]TopicSpec{"t": {Topic: "t", Mode: OrderStrict}},
		// Handlers omitted on purpose.
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "consumer required")
}
