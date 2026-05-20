package shutdown

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Result records the outcome of one hook. Returned by Run for
// diagnostic logging by the caller.
type Result struct {
	Name     string
	Err      error
	Duration time.Duration
}

// Run invokes every registered hook in priority order. Hooks at the
// same priority run concurrently; the function returns once all
// priority levels have completed (or the per-hook timeout elapsed).
//
// Returns a slice of per-hook results plus a joined error built from
// the non-nil hook errors so the caller can decide how to log them.
func (r *Registry) Run(ctx context.Context, defaultTimeout time.Duration) ([]Result, error) {
	if defaultTimeout <= 0 {
		defaultTimeout = 10 * time.Second
	}
	hooks := r.Snapshot()
	if len(hooks) == 0 {
		return nil, nil
	}

	results := make([]Result, len(hooks))
	errs := make([]error, len(hooks))

	// Group hooks by priority and run each group concurrently.
	i := 0
	for i < len(hooks) {
		j := i + 1
		for j < len(hooks) && hooks[j].Priority == hooks[i].Priority {
			j++
		}
		batch := hooks[i:j]
		var wg sync.WaitGroup
		wg.Add(len(batch))
		for k, h := range batch {
			idx := i + k
			h := h
			go func() {
				defer wg.Done()
				timeout := h.Timeout
				if timeout <= 0 {
					timeout = defaultTimeout
				}
				cctx, cancel := context.WithTimeout(ctx, timeout)
				defer cancel()
				start := time.Now()
				err := h.Fn(cctx)
				results[idx] = Result{Name: h.Name, Err: err, Duration: time.Since(start)}
				if err != nil {
					errs[idx] = fmt.Errorf("hook %q: %w", h.Name, err)
				}
			}()
		}
		wg.Wait()
		i = j
	}
	return results, errors.Join(errs...)
}
