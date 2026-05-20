package db

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsTransient_Codes(t *testing.T) {
	transient := []string{
		pgerrcode.SerializationFailure,
		pgerrcode.DeadlockDetected,
		pgerrcode.AdminShutdown,
		pgerrcode.CrashShutdown,
		pgerrcode.CannotConnectNow,
		pgerrcode.ConnectionException,
	}
	for _, code := range transient {
		err := &pgconn.PgError{Code: code}
		assert.True(t, IsTransient(err), "code %s should be transient", code)
	}

	nonTransient := []string{
		pgerrcode.UniqueViolation,
		pgerrcode.NotNullViolation,
		pgerrcode.SyntaxError,
	}
	for _, code := range nonTransient {
		err := &pgconn.PgError{Code: code}
		assert.False(t, IsTransient(err), "code %s should NOT be transient", code)
	}
}

func TestIsTransient_ContextErrors(t *testing.T) {
	assert.False(t, IsTransient(context.Canceled))
	assert.False(t, IsTransient(context.DeadlineExceeded))
}

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "i/o timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }

var _ net.Error = timeoutErr{}

func TestIsTransient_NetTimeout(t *testing.T) {
	assert.True(t, IsTransient(timeoutErr{}))
}

func TestIsTransient_StringHints(t *testing.T) {
	for _, msg := range []string{
		"conn closed",
		"BROKEN PIPE",
		"connection reset by peer",
		"unexpected EOF while reading",
	} {
		assert.True(t, IsTransient(errors.New(msg)), "msg %q should be transient", msg)
	}
}

func TestRetry_SucceedsAfterTransient(t *testing.T) {
	var attempts int32
	err := Retry(context.Background(), RetryPolicy{
		MaxAttempts:  5,
		InitialDelay: time.Millisecond,
		MaxDelay:     5 * time.Millisecond,
	}, func(_ context.Context) error {
		n := atomic.AddInt32(&attempts, 1)
		if n < 3 {
			return &pgconn.PgError{Code: pgerrcode.SerializationFailure}
		}
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, int32(3), atomic.LoadInt32(&attempts))
}

func TestRetry_StopsOnPermanent(t *testing.T) {
	var attempts int32
	err := Retry(context.Background(), RetryPolicy{
		MaxAttempts: 5, InitialDelay: time.Millisecond,
	}, func(_ context.Context) error {
		atomic.AddInt32(&attempts, 1)
		return &pgconn.PgError{Code: pgerrcode.UniqueViolation}
	})
	require.Error(t, err)
	assert.Equal(t, int32(1), atomic.LoadInt32(&attempts))
}

func TestRetry_ExhaustsAndReturnsLast(t *testing.T) {
	var attempts int32
	last := &pgconn.PgError{Code: pgerrcode.DeadlockDetected, Message: "boom"}
	err := Retry(context.Background(), RetryPolicy{
		MaxAttempts: 3, InitialDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond,
	}, func(_ context.Context) error {
		atomic.AddInt32(&attempts, 1)
		return last
	})
	require.Error(t, err)
	assert.ErrorIs(t, err, last)
	assert.Equal(t, int32(3), atomic.LoadInt32(&attempts))
}

func TestRetry_RespectsCanceledCtx(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := Retry(ctx, DefaultRetryPolicy, func(_ context.Context) error {
		t.Fatalf("fn should not be called when ctx already canceled")
		return nil
	})
	assert.ErrorIs(t, err, context.Canceled)
}

func TestRetry_ZeroMaxAttempts(t *testing.T) {
	var attempts int32
	err := Retry(context.Background(), RetryPolicy{MaxAttempts: 0}, func(_ context.Context) error {
		atomic.AddInt32(&attempts, 1)
		return errors.New("should run once")
	})
	require.Error(t, err)
	assert.Equal(t, int32(1), atomic.LoadInt32(&attempts), "MaxAttempts=0 normalizes to 1")
}
