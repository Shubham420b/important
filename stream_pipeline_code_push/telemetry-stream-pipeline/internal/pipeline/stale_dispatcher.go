package pipeline

import (
	"context"
	"sync"
	"time"
)

// StaleDispatcher schedules a callback to fire after a fixed delay,
// dedup'd by key. If the same key is enqueued again before the timer
// fires, the timer is reset (sliding window).
//
// Background sweeper for stale infrastructure/client records. Used
// by topology-style flows where shard startup must wait 10 minutes
// before sweeping stale infra.
type StaleDispatcher struct {
	delay   time.Duration
	onFire  func(ctx context.Context, key string)

	mu      sync.Mutex
	timers  map[string]*time.Timer
	closed  bool
	pending sync.WaitGroup
}

// NewStaleDispatcher constructs the dispatcher. onFire runs on its
// own goroutine so a slow callback doesn't stall sibling timers.
func NewStaleDispatcher(delay time.Duration, onFire func(ctx context.Context, key string)) *StaleDispatcher {
	if onFire == nil {
		onFire = func(context.Context, string) {}
	}
	return &StaleDispatcher{
		delay:  delay,
		onFire: onFire,
		timers: make(map[string]*time.Timer),
	}
}

// Enqueue schedules (or reschedules) the callback for `key`. Resets
// the timer if `key` is already pending.
func (s *StaleDispatcher) Enqueue(ctx context.Context, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || key == "" {
		return
	}
	if t, ok := s.timers[key]; ok {
		t.Reset(s.delay)
		return
	}
	s.pending.Add(1)
	t := time.AfterFunc(s.delay, func() {
		defer s.pending.Done()
		s.fire(ctx, key)
	})
	s.timers[key] = t
}

func (s *StaleDispatcher) fire(ctx context.Context, key string) {
	s.mu.Lock()
	delete(s.timers, key)
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return
	}
	s.onFire(ctx, key)
}

// Close stops all timers and waits for any already-firing callbacks
// to finish. Safe to call multiple times.
func (s *StaleDispatcher) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	for k, t := range s.timers {
		if t.Stop() {
			s.pending.Done()
		}
		delete(s.timers, k)
	}
	s.mu.Unlock()
	s.pending.Wait()
}

// PendingCount is exposed for tests.
func (s *StaleDispatcher) PendingCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.timers)
}
