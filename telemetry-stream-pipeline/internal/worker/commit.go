package worker

import (
	"sort"
	"sync"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
)

// commitTracker tracks completion of in-flight messages per partition
// so we can advance the committed offset to the highest contiguous
// completed offset, even when handlers complete out of order (under
// OrderPerSubkey or OrderNone).
//
// Concurrency:
//   - One commitTracker per partition. Methods are guarded by mu.
//   - Submit is called when a message is dispatched.
//   - Done is called when a handler returns (success or failure).
//   - Drain returns the next-commit offset, advancing past any
//     contiguous completions and clearing them from the tracker.
type commitTracker struct {
	mu       sync.Mutex
	pending  map[int64]bool // offset -> done?
	smallest int64          // smallest offset still in pending
	hasAny   bool

	// committed is the last offset we returned via Drain. Defaults to
	// -1 so the first Drain returns the smallest done offset.
	committed int64

	topic     string
	partition int32
}

func newCommitTracker(topic string, partition int32) *commitTracker {
	return &commitTracker{
		pending:   make(map[int64]bool),
		committed: -1,
		topic:     topic,
		partition: partition,
	}
}

// Submit registers an in-flight offset. Must be called BEFORE the
// handler is dispatched, in offset order.
func (c *commitTracker) Submit(offset int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pending[offset] = false
	if !c.hasAny || offset < c.smallest {
		c.smallest = offset
		c.hasAny = true
	}
}

// Done marks a previously-submitted offset as completed.
func (c *commitTracker) Done(offset int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.pending[offset]; ok {
		c.pending[offset] = true
	}
}

// Drain returns the next-to-commit topic/partition/offset triple if
// any contiguous completions have occurred since the last Drain.
// ok=false means no commit is needed right now.
//
// Algorithm: iterate offsets from smallest upward; for each offset
// that is present and done, advance committed and remove it. Stop at
// the first hole.
func (c *commitTracker) Drain() (kafka.OffsetCommit, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.hasAny {
		return kafka.OffsetCommit{}, false
	}
	// Sort the offsets we currently track ascending. With a small
	// per-partition window (bounded by the worker's in-flight cap)
	// this is cheap.
	offsets := make([]int64, 0, len(c.pending))
	for off := range c.pending {
		offsets = append(offsets, off)
	}
	sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })

	advanced := false
	for _, off := range offsets {
		if !c.pending[off] {
			break
		}
		delete(c.pending, off)
		c.committed = off
		advanced = true
	}
	if !advanced {
		return kafka.OffsetCommit{}, false
	}
	if len(c.pending) == 0 {
		c.hasAny = false
	} else {
		// Smallest remaining offset.
		min := int64(-1)
		for off := range c.pending {
			if min == -1 || off < min {
				min = off
			}
		}
		c.smallest = min
	}
	return kafka.OffsetCommit{
		Topic:     c.topic,
		Partition: c.partition,
		Offset:    c.committed,
	}, true
}

// PendingCount is exposed for tests/metrics.
func (c *commitTracker) PendingCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pending)
}
