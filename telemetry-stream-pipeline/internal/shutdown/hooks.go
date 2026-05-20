// Package shutdown sequences the graceful stop of every dependency
// during process termination. Hook order matters: batchers must flush
// before Kafka commits, Kafka commits before connections close.
package shutdown

import (
	"context"
	"sort"
	"sync"
	"time"
)

// HookFunc runs during shutdown. It is given a context with the
// configured deadline and must respect it (returning ctx.Err() is
// acceptable; the orchestrator records the error and proceeds).
type HookFunc func(ctx context.Context) error

// Hook is one registered shutdown step.
type Hook struct {
	Name     string
	Priority int    // higher runs first; equal priorities run concurrently
	Timeout  time.Duration // 0 → use orchestrator default
	Fn       HookFunc
}

// Registry holds the registered hooks.
type Registry struct {
	mu    sync.Mutex
	hooks []Hook
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry { return &Registry{} }

// Register adds a hook. Safe for concurrent registration during DI
// wiring.
func (r *Registry) Register(h Hook) {
	if h.Fn == nil {
		return
	}
	if h.Name == "" {
		h.Name = "anonymous"
	}
	r.mu.Lock()
	r.hooks = append(r.hooks, h)
	r.mu.Unlock()
}

// Snapshot returns the hooks sorted by descending priority. Used by
// the orchestrator at run time so registration order doesn't matter.
func (r *Registry) Snapshot() []Hook {
	r.mu.Lock()
	out := make([]Hook, len(r.hooks))
	copy(out, r.hooks)
	r.mu.Unlock()
	sort.SliceStable(out, func(i, j int) bool {
		return out[i].Priority > out[j].Priority
	})
	return out
}
