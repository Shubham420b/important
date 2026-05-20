package db

import (
	"context"
	"errors"
	"math/rand"
	"net"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
)

// RetryPolicy controls transient-error retry behavior.
type RetryPolicy struct {
	MaxAttempts  int
	InitialDelay time.Duration
	MaxDelay     time.Duration
}

// DefaultRetryPolicy mirrors the values config/tuning.go ships by
// default. Standalone constant so callers without a Config in hand
// (e.g. unit tests) still get sane behavior.
var DefaultRetryPolicy = RetryPolicy{
	MaxAttempts:  3,
	InitialDelay: 100 * time.Millisecond,
	MaxDelay:     5 * time.Second,
}

// Retry runs fn under the given policy. fn must be idempotent — the
// caller is responsible for ensuring writes can be safely re-attempted
// (e.g. wrapped in WithTx, using ON CONFLICT, or guarded by a unique
// index). Non-transient errors return immediately.
func Retry(ctx context.Context, p RetryPolicy, fn func(ctx context.Context) error) error {
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = 1
	}
	delay := p.InitialDelay
	var lastErr error
	for attempt := 1; attempt <= p.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := fn(ctx)
		if err == nil {
			return nil
		}
		lastErr = err
		if !IsTransient(err) {
			return err
		}
		if attempt == p.MaxAttempts {
			break
		}
		// Sleep with full jitter, capped at MaxDelay.
		jitter := time.Duration(rand.Int63n(int64(delay) + 1)) //nolint:gosec // non-crypto jitter
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(jitter):
		}
		delay *= 2
		if p.MaxDelay > 0 && delay > p.MaxDelay {
			delay = p.MaxDelay
		}
	}
	return lastErr
}

// IsTransient reports whether an error should trigger a retry. It
// recognizes:
//
//   - pgconn errors with serialization, deadlock, or admin shutdown codes
//   - connection-level errors (lost connection, broken pipe)
//   - context cancellation is NOT transient
//   - net.Error with Timeout()
func IsTransient(err error) bool {
	if err == nil {
		return false
	}
	// Context errors are not transient — caller decides.
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case pgerrcode.SerializationFailure,
			pgerrcode.DeadlockDetected,
			pgerrcode.AdminShutdown,
			pgerrcode.CrashShutdown,
			pgerrcode.CannotConnectNow,
			pgerrcode.ConnectionException,
			pgerrcode.ConnectionFailure,
			pgerrcode.SQLClientUnableToEstablishSQLConnection:
			return true
		}
		return false
	}
	// pgx wraps low-level connection issues without a PgError code.
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	// Heuristic: connection closed, broken pipe — pgx may surface as plain error.
	msg := err.Error()
	for _, hint := range []string{
		"conn closed",
		"broken pipe",
		"connection reset",
		"unexpected EOF",
		"failed to connect",
	} {
		if containsCI(msg, hint) {
			return true
		}
	}
	return false
}

// containsCI is a tiny case-insensitive contains helper to avoid
// importing strings just for one call site.
func containsCI(haystack, needle string) bool {
	if len(needle) > len(haystack) {
		return false
	}
	for i := 0; i+len(needle) <= len(haystack); i++ {
		match := true
		for j := 0; j < len(needle); j++ {
			a := haystack[i+j]
			b := needle[j]
			if a >= 'A' && a <= 'Z' {
				a += 32
			}
			if b >= 'A' && b <= 'Z' {
				b += 32
			}
			if a != b {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}
