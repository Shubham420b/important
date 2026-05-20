// Package health hosts the HTTP server exposing /healthz, /readyz, and
// /debug/pprof/* endpoints, plus the readiness probe registry used by
// every dependency (DB, Redis, Kafka, etc.).
//
// Probes are registered at construction time. The server treats
// /healthz as a liveness signal (always 200 once running) and /readyz
// as the aggregated readiness signal — any probe failure produces 503.
package health

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Probe is implemented by every dependency that wants to influence the
// /readyz response. Check is invoked with a per-call timeout; impls
// should respect ctx.Done() and return promptly on cancellation.
type Probe interface {
	Name() string
	Check(ctx context.Context) error
}

// ProbeFunc adapts a function to Probe. Useful for trivial checks
// where defining a struct would be overkill.
type ProbeFunc struct {
	N string
	F func(ctx context.Context) error
}

func (p ProbeFunc) Name() string                    { return p.N }
func (p ProbeFunc) Check(ctx context.Context) error { return p.F(ctx) }

// Registry holds the active probes. Safe for concurrent registration
// (typically all probes register at startup), but Run order is not
// guaranteed — independent probes execute concurrently for fairness.
type Registry struct {
	mu     sync.RWMutex
	probes []Probe

	// CheckTimeout bounds each probe call. Default 2s. Set to a smaller
	// value for liveness-style checks that must not block readiness.
	CheckTimeout time.Duration
}

// NewRegistry returns an empty registry with sensible defaults.
func NewRegistry() *Registry {
	return &Registry{CheckTimeout: 2 * time.Second}
}

// Register adds p to the registry. Probes added after the server is
// running take effect on the next /readyz call.
func (r *Registry) Register(p Probe) {
	if p == nil {
		return
	}
	r.mu.Lock()
	r.probes = append(r.probes, p)
	r.mu.Unlock()
}

// Result is the per-probe outcome surfaced via the /readyz response.
type Result struct {
	Name string `json:"name"`
	OK   bool   `json:"ok"`
	Err  string `json:"err,omitempty"`
}

// Run executes every probe concurrently and returns their results plus
// an aggregated error (joined). Aggregated err is nil iff every probe
// reports nil.
func (r *Registry) Run(ctx context.Context) ([]Result, error) {
	r.mu.RLock()
	probes := make([]Probe, len(r.probes))
	copy(probes, r.probes)
	r.mu.RUnlock()

	timeout := r.CheckTimeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}

	results := make([]Result, len(probes))
	errs := make([]error, len(probes))

	var wg sync.WaitGroup
	wg.Add(len(probes))
	for i, p := range probes {
		i, p := i, p
		go func() {
			defer wg.Done()
			cctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			err := p.Check(cctx)
			results[i] = Result{Name: p.Name(), OK: err == nil}
			if err != nil {
				results[i].Err = err.Error()
				errs[i] = err
			}
		}()
	}
	wg.Wait()

	return results, errors.Join(errs...)
}
