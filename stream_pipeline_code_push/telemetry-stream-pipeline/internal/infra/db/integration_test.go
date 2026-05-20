//go:build integration

package db

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

// startPostgres spins a fresh Postgres container per test run. The
// caller defers the cleanup. Returns the DSN.
func startPostgres(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	c, err := postgres.Run(ctx, "postgres:16-alpine",
		postgres.WithDatabase("telemetry"),
		postgres.WithUsername("shasta"),
		postgres.WithPassword("shasta"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(60*time.Second),
		),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Terminate(ctx) })
	dsn, err := c.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)
	return dsn
}

func newTestPool(t *testing.T, dsn string) *Pool {
	t.Helper()
	p, err := New(context.Background(), Config{
		DSN:               dsn,
		MinConns:          1,
		MaxConns:          5,
		ConnectTimeout:    10 * time.Second,
		StatementTimeout:  5 * time.Second,
		HealthCheckPeriod: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(p.Close)
	return p
}

func TestPool_Ping(t *testing.T) {
	dsn := startPostgres(t)
	p := newTestPool(t, dsn)
	require.NoError(t, p.Ping(context.Background()))
}

func TestPool_HealthProbe(t *testing.T) {
	dsn := startPostgres(t)
	p := newTestPool(t, dsn)
	pr := p.Probe()
	assert.Equal(t, "postgres", pr.Name())
	assert.NoError(t, pr.Check(context.Background()))
}

func TestWithTx_Commit(t *testing.T) {
	dsn := startPostgres(t)
	p := newTestPool(t, dsn)
	ctx := context.Background()
	_, err := p.Exec(ctx, "CREATE TABLE t (n INT)")
	require.NoError(t, err)

	require.NoError(t, p.WithTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO t VALUES (1), (2)")
		return err
	}))

	var n int
	require.NoError(t, p.QueryRow(ctx, "SELECT count(*) FROM t").Scan(&n))
	assert.Equal(t, 2, n)
}

func TestWithTx_RollbackOnError(t *testing.T) {
	dsn := startPostgres(t)
	p := newTestPool(t, dsn)
	ctx := context.Background()
	_, _ = p.Exec(ctx, "CREATE TABLE t (n INT)")

	err := p.WithTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "INSERT INTO t VALUES (42)"); err != nil {
			return err
		}
		return errors.New("user error")
	})
	require.Error(t, err)

	var n int
	require.NoError(t, p.QueryRow(ctx, "SELECT count(*) FROM t").Scan(&n))
	assert.Equal(t, 0, n, "row inserted before error must be rolled back")
}

func TestWithTx_RollbackOnPanic(t *testing.T) {
	dsn := startPostgres(t)
	p := newTestPool(t, dsn)
	ctx := context.Background()
	_, _ = p.Exec(ctx, "CREATE TABLE t (n INT)")

	defer func() {
		recover() //nolint:errcheck
		var n int
		require.NoError(t, p.QueryRow(ctx, "SELECT count(*) FROM t").Scan(&n))
		assert.Equal(t, 0, n)
	}()

	_ = p.WithTx(ctx, func(tx pgx.Tx) error {
		_, _ = tx.Exec(ctx, "INSERT INTO t VALUES (1)")
		panic("kaboom")
	})
}

func TestBatcher_FlushBySize(t *testing.T) {
	dsn := startPostgres(t)
	p := newTestPool(t, dsn)
	ctx := context.Background()
	_, _ = p.Exec(ctx, "CREATE TABLE rows (n INT)")

	var hookCalls int32
	hook := func(reason FlushReason, n int, err error) {
		atomic.AddInt32(&hookCalls, 1)
		assert.NoError(t, err)
		assert.Equal(t, FlushSize, reason)
		assert.Equal(t, 3, n)
	}

	b := NewBatcher[int](p.Pool, BatcherConfig{Table: "rows", MaxRows: 3, MaxAge: time.Hour},
		func(ctx context.Context, tx pgx.Tx, rows []int) error {
			for _, r := range rows {
				if _, err := tx.Exec(ctx, "INSERT INTO rows VALUES ($1)", r); err != nil {
					return err
				}
			}
			return nil
		}, hook)
	t.Cleanup(func() { _ = b.Close(ctx) })

	for i := 1; i <= 3; i++ {
		require.NoError(t, b.Save(ctx, i))
	}

	var n int
	require.NoError(t, p.QueryRow(ctx, "SELECT count(*) FROM rows").Scan(&n))
	assert.Equal(t, 3, n)
	assert.Equal(t, int32(1), atomic.LoadInt32(&hookCalls))
}

func TestBatcher_FlushByTime(t *testing.T) {
	dsn := startPostgres(t)
	p := newTestPool(t, dsn)
	ctx := context.Background()
	_, _ = p.Exec(ctx, "CREATE TABLE rows (n INT)")

	b := NewBatcher[int](p.Pool, BatcherConfig{Table: "rows", MaxRows: 1000, MaxAge: 100 * time.Millisecond},
		func(ctx context.Context, tx pgx.Tx, rows []int) error {
			for _, r := range rows {
				if _, err := tx.Exec(ctx, "INSERT INTO rows VALUES ($1)", r); err != nil {
					return err
				}
			}
			return nil
		}, nil)
	t.Cleanup(func() { _ = b.Close(ctx) })

	require.NoError(t, b.Save(ctx, 7))
	assert.Equal(t, 1, b.Pending())

	// Wait beyond MaxAge for the timer to fire.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && b.Pending() != 0 {
		time.Sleep(20 * time.Millisecond)
	}
	assert.Equal(t, 0, b.Pending(), "timer should have flushed pending rows")

	var n int
	require.NoError(t, p.QueryRow(ctx, "SELECT count(*) FROM rows").Scan(&n))
	assert.Equal(t, 1, n)
}

func TestBatcher_ExplicitFlush(t *testing.T) {
	dsn := startPostgres(t)
	p := newTestPool(t, dsn)
	ctx := context.Background()
	_, _ = p.Exec(ctx, "CREATE TABLE rows (n INT)")

	b := NewBatcher[int](p.Pool, BatcherConfig{Table: "rows", MaxRows: 1000, MaxAge: time.Hour},
		func(ctx context.Context, tx pgx.Tx, rows []int) error {
			for _, r := range rows {
				if _, err := tx.Exec(ctx, "INSERT INTO rows VALUES ($1)", r); err != nil {
					return err
				}
			}
			return nil
		}, nil)
	t.Cleanup(func() { _ = b.Close(ctx) })

	require.NoError(t, b.Save(ctx, 1))
	require.NoError(t, b.Save(ctx, 2))
	require.NoError(t, b.Flush(ctx))
	assert.Equal(t, 0, b.Pending())

	var n int
	require.NoError(t, p.QueryRow(ctx, "SELECT count(*) FROM rows").Scan(&n))
	assert.Equal(t, 2, n)
}

func TestBatcher_FlushOnShutdown(t *testing.T) {
	dsn := startPostgres(t)
	p := newTestPool(t, dsn)
	ctx := context.Background()
	_, _ = p.Exec(ctx, "CREATE TABLE rows (n INT)")

	b := NewBatcher[int](p.Pool, BatcherConfig{Table: "rows", MaxRows: 1000, MaxAge: time.Hour},
		func(ctx context.Context, tx pgx.Tx, rows []int) error {
			for _, r := range rows {
				if _, err := tx.Exec(ctx, "INSERT INTO rows VALUES ($1)", r); err != nil {
					return err
				}
			}
			return nil
		}, nil)

	require.NoError(t, b.Save(ctx, 9))
	require.NoError(t, b.Close(ctx))

	// After close, Save must error.
	err := b.Save(ctx, 10)
	require.Error(t, err)

	var n int
	require.NoError(t, p.QueryRow(ctx, "SELECT count(*) FROM rows").Scan(&n))
	assert.Equal(t, 1, n)
}

func TestMigrate_BaselineApplies(t *testing.T) {
	dsn := startPostgres(t)
	p := newTestPool(t, dsn)
	ctx := context.Background()

	// Resolve the migrations directory relative to the repo root.
	wd, err := os.Getwd()
	require.NoError(t, err)
	root := filepath.Join(wd, "..", "..", "..", "migrations")
	require.DirExists(t, root)

	require.NoError(t, Migrate(ctx, p, os.DirFS(root), "."))

	var exists bool
	require.NoError(t, p.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = 'Infrastructure')`,
	).Scan(&exists))
	assert.True(t, exists, "Infrastructure table should exist after migrations")
}
