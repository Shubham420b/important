package worker

import (
	"context"
	"hash/fnv"
	"sync"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
)

// keyedDispatcher fans out messages within a partition across N
// goroutines while preserving FIFO order per sub-key. Same sub-key
// always lands on the same goroutine (sticky hashing into a fixed
// pool of channels), so no synchronization between workers is needed.
//
// This is the OrderPerSubkey implementation. For OrderStrict we run
// a single goroutine; for OrderNone we round-robin without honoring
// the sub-key.
type keyedDispatcher struct {
	mode       OrderingMode
	subKeyFn   SubKeyFn
	parallel   int
	channels   []chan dispatchItem
	wg         sync.WaitGroup
	rrCounter  uint64
}

type dispatchItem struct {
	msg     *kafka.Message
	tracker *commitTracker
	subKey  []byte
}

// newKeyedDispatcher allocates the channel pool and starts the
// per-slot worker goroutines. The worker function is called once per
// message via fn.
func newKeyedDispatcher(ctx context.Context, spec TopicSpec, fn func(ctx context.Context, item dispatchItem)) *keyedDispatcher {
	parallel := spec.Parallelism
	if parallel < 1 {
		parallel = 1
	}
	if spec.Mode == OrderStrict {
		parallel = 1
	}

	d := &keyedDispatcher{
		mode:     spec.Mode,
		subKeyFn: spec.SubKeyFn,
		parallel: parallel,
		channels: make([]chan dispatchItem, parallel),
	}
	for i := 0; i < parallel; i++ {
		d.channels[i] = make(chan dispatchItem, 8)
	}

	for i := 0; i < parallel; i++ {
		ch := d.channels[i]
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case item, ok := <-ch:
					if !ok {
						return
					}
					fn(ctx, item)
				}
			}
		}()
	}
	return d
}

// Dispatch routes a message to its sticky slot. Blocks if the slot
// channel is full — that's the per-partition backpressure mechanism.
func (d *keyedDispatcher) Dispatch(ctx context.Context, item dispatchItem) error {
	idx := d.slotFor(item.subKey)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case d.channels[idx] <- item:
		return nil
	}
}

func (d *keyedDispatcher) slotFor(subKey []byte) int {
	if d.parallel == 1 {
		return 0
	}
	if d.mode == OrderNone || len(subKey) == 0 {
		// Round-robin across slots.
		idx := int(d.rrCounter % uint64(d.parallel))
		// Atomic-free increment is fine: at-worst skews distribution
		// under heavy contention, doesn't affect correctness.
		d.rrCounter++
		return idx
	}
	h := fnv.New32a()
	_, _ = h.Write(subKey)
	return int(h.Sum32() % uint32(d.parallel))
}

// Close stops accepting new dispatches and waits for in-flight slots
// to drain. Caller is expected to have already canceled ctx.
func (d *keyedDispatcher) Close() {
	for _, ch := range d.channels {
		close(ch)
	}
	d.wg.Wait()
}

// Parallelism returns the configured slot count (after normalization).
func (d *keyedDispatcher) Parallelism() int { return d.parallel }
