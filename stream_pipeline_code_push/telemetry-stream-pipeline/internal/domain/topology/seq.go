package topology

import (
	"container/list"
	"sync"
)

// SeqDetector tracks per-(partition, infra_group_id) sequence numbers
// and detects gaps. The detector is an in-memory LRU bounded to
// 10000 entries by default.
//
// Per-pod scope: each process has its own SeqDetector. Cross-pod
// dedup would require Redis; the per-pod design keeps the
// gap-detection cost local.
type SeqDetector struct {
	mu       sync.Mutex
	maxLen   int
	entries  map[seqKey]*list.Element
	order    *list.List
}

const defaultMaxLen = 10000

type seqKey struct {
	Partition    int32
	InfraGroupID int64
}

type seqEntry struct {
	Key seqKey
	Val int64
}

// NewSeqDetector constructs a detector bounded to maxLen entries.
// Pass 0 to use the default (10000).
func NewSeqDetector(maxLen int) *SeqDetector {
	if maxLen <= 0 {
		maxLen = defaultMaxLen
	}
	return &SeqDetector{
		maxLen:  maxLen,
		entries: make(map[seqKey]*list.Element, maxLen),
		order:   list.New(),
	}
}

// Outcome describes what happened on a Track call. Callers use this
// to decide whether to fire the topomap-generate trigger.
type Outcome int

const (
	OutcomeFirst    Outcome = iota // never seen this key before
	OutcomeAdvance                  // seq == last+1
	OutcomeReplay                   // seq <= last (duplicate / out-of-order)
	OutcomeGap                      // seq > last+1
)

// Track records a sequence number for the given (partition, group).
// Returns the outcome and the prior sequence (last) — useful for
// logging the missing range on a gap.
func (d *SeqDetector) Track(partition int32, infraGroupID int64, seq int64) (Outcome, int64) {
	d.mu.Lock()
	defer d.mu.Unlock()

	key := seqKey{Partition: partition, InfraGroupID: infraGroupID}
	if elem, ok := d.entries[key]; ok {
		entry := elem.Value.(*seqEntry)
		last := entry.Val
		switch {
		case seq == last+1:
			entry.Val = seq
			d.order.MoveToFront(elem)
			return OutcomeAdvance, last
		case seq <= last:
			// Replay or duplicate — surface the outcome so the
			// caller can log/meter if it cares.
			return OutcomeReplay, last
		default:
			// Gap detected. Advance past the gap (set last_seq to
			// the new seq); the missing range is logged but not
			// refetched at the per-message level — the topomap
			// regenerate trigger handles recovery.
			entry.Val = seq
			d.order.MoveToFront(elem)
			return OutcomeGap, last
		}
	}

	// First time we've seen this key. Insert + evict if at cap.
	entry := &seqEntry{Key: key, Val: seq}
	elem := d.order.PushFront(entry)
	d.entries[key] = elem
	if d.order.Len() > d.maxLen {
		oldest := d.order.Back()
		if oldest != nil {
			oe := oldest.Value.(*seqEntry)
			delete(d.entries, oe.Key)
			d.order.Remove(oldest)
		}
	}
	return OutcomeFirst, 0
}
