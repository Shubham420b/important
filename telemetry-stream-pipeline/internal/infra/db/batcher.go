package db

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// FlushReason classifies why a flush ran. Surfaced as a metric attribute
// so dashboards can spot pathological patterns (e.g. mostly time-based
// flushes means BatchMaxRows is too high).
type FlushReason string

const (
	FlushSize     FlushReason = "size"
	FlushTime     FlushReason = "time"
	FlushExplicit FlushReason = "explicit"
	FlushShutdown FlushReason = "shutdown"
)

// BatcherConfig governs flush triggers. Zero values map to safe defaults.
type BatcherConfig struct {
	MaxRows int
	MaxAge  time.Duration

	// Table is the destination identifier used for metric attributes
	// and error messages. Not the SQL identifier — the writer decides
	// the actual SQL.
	Table string
}

// Writer performs the actual SQL upon flush. It receives the rows in
// insertion order and must be idempotent if used with a retry policy.
//
// Implementations typically use pgx.Batch for INSERT pipelining or
// pgxpool.Pool.CopyFrom for raw bulk loads.
type Writer[T any] func(ctx context.Context, tx pgx.Tx, rows []T) error

// FlushHook is invoked after every flush attempt with the result. It's
// where the metrics package wires in BatchFlushSize/Reason. Optional.
type FlushHook func(reason FlushReason, rows int, err error)

// Batcher buffers rows and flushes by size, time, explicit Flush, or
// shutdown — whichever happens first. Save returns once the row is
// queued; durability is guaranteed only after a successful Flush.
type Batcher[T any] struct {
	pool   *pgxpool.Pool
	cfg    BatcherConfig
	writer Writer[T]
	hook   FlushHook

	mu    sync.Mutex
	buf   []T
	timer *time.Timer

	// stop coordinates the time-based flusher with Close.
	stopOnce sync.Once
	stopped  chan struct{}
}

// NewBatcher constructs a Batcher and starts its background ticker.
// Callers must invoke Close (typically through shutdown.Hooks) to
// drain pending rows.
func NewBatcher[T any](pool *pgxpool.Pool, cfg BatcherConfig, writer Writer[T], hook FlushHook) *Batcher[T] {
	if cfg.MaxRows <= 0 {
		cfg.MaxRows = 500
	}
	if cfg.MaxAge <= 0 {
		cfg.MaxAge = 200 * time.Millisecond
	}
	if cfg.Table == "" {
		cfg.Table = "unknown"
	}
	if writer == nil {
		panic("db: batcher writer is required")
	}
	b := &Batcher[T]{
		pool:    pool,
		cfg:     cfg,
		writer:  writer,
		hook:    hook,
		stopped: make(chan struct{}),
	}
	return b
}

// Save queues a row. Returns nil unless the batcher is stopped.
func (b *Batcher[T]) Save(ctx context.Context, row T) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	if b.isStoppedLocked() {
		b.mu.Unlock()
		return errors.New("db: batcher is closed")
	}
	b.buf = append(b.buf, row)
	overflow := len(b.buf) >= b.cfg.MaxRows
	if b.timer == nil {
		b.timer = time.AfterFunc(b.cfg.MaxAge, b.timeFire)
	}
	b.mu.Unlock()

	if overflow {
		return b.flush(ctx, FlushSize)
	}
	return nil
}

// Flush forces a synchronous flush of the current buffer. Safe to call
// even when the buffer is empty (no-op).
func (b *Batcher[T]) Flush(ctx context.Context) error {
	return b.flush(ctx, FlushExplicit)
}

// Close stops the time-based flusher and performs a final shutdown
// flush. After Close returns, Save will refuse new rows.
func (b *Batcher[T]) Close(ctx context.Context) error {
	var err error
	b.stopOnce.Do(func() {
		close(b.stopped)
		err = b.flush(ctx, FlushShutdown)
	})
	return err
}

func (b *Batcher[T]) timeFire() {
	// Use a fresh context bounded by MaxAge*2 so an overloaded DB can't
	// stall the ticker indefinitely; if this fires the next Save will
	// re-arm the timer naturally.
	ctx, cancel := context.WithTimeout(context.Background(), b.cfg.MaxAge*4)
	defer cancel()
	_ = b.flush(ctx, FlushTime)
}

func (b *Batcher[T]) flush(ctx context.Context, reason FlushReason) error {
	b.mu.Lock()
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
	if len(b.buf) == 0 {
		b.mu.Unlock()
		return nil
	}
	rows := b.buf
	b.buf = nil
	b.mu.Unlock()

	err := b.runWriter(ctx, rows)
	if b.hook != nil {
		b.hook(reason, len(rows), err)
	}
	if err != nil {
		return fmt.Errorf("db: batcher %s flush (%d rows): %w", b.cfg.Table, len(rows), err)
	}
	return nil
}

func (b *Batcher[T]) runWriter(ctx context.Context, rows []T) error {
	tx, err := b.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback(ctx)
		}
	}()
	if err = b.writer(ctx, tx, rows); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (b *Batcher[T]) isStoppedLocked() bool {
	select {
	case <-b.stopped:
		return true
	default:
		return false
	}
}

// Pending returns the current buffer depth. Mostly for tests/metrics.
func (b *Batcher[T]) Pending() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.buf)
}
