package worker

import (
	"fmt"
	"sync"
)

// Invariant enforces "at most one goroutine processing a given
// (scope, ordering-key) tuple at a time". Scope is per-(topic,
// partition) — the same device_serial may run concurrently on
// `connection` and `infra_realtime` because Kafka only orders within
// one (topic, partition).
type Invariant struct {
	enabled  bool
	violations func(scope string, key string, owner uint64, intruder uint64)

	owners sync.Map // map[string]uint64; key = "<scope>|<orderkey>"
}

// NewInvariant constructs the tracker. When disabled, all methods
// no-op without taking the map lock.
func NewInvariant(enabled bool, onViolation func(scope string, key string, owner, intruder uint64)) *Invariant {
	if onViolation == nil {
		onViolation = func(scope, key string, owner, intruder uint64) {
			panic(fmt.Sprintf("worker: ordering invariant violated for scope=%s key=%q; owner=%d intruder=%d", scope, key, owner, intruder))
		}
	}
	return &Invariant{enabled: enabled, violations: onViolation}
}

// Acquire records goroutine `who` as the owner of (scope, key); fires
// the violation callback if another goroutine already owns it. Caller
// must defer the returned release.
func (i *Invariant) Acquire(scope string, key []byte, who uint64) func() {
	if i == nil || !i.enabled || len(key) == 0 {
		return func() {}
	}
	k := scope + "|" + string(key)
	if prev, loaded := i.owners.LoadOrStore(k, who); loaded {
		if owner, ok := prev.(uint64); ok && owner != who {
			i.violations(scope, string(key), owner, who)
		}
	}
	return func() {
		// CompareAndDelete: only delete if we still own it.
		i.owners.CompareAndDelete(k, who)
	}
}
