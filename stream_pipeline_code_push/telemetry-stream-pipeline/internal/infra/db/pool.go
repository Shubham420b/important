// Package db owns the Postgres connection pool, transaction helpers,
// transient-error retry policy, and the batcher used by high-volume
// stores. Concrete per-entity stores live in internal/infra/db/store.
package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/logging"
)

// Config is the subset of internal/config.DB that the pool needs.
// Passing this flat struct avoids importing the config package and
// inverts the dependency the architecture rules require.
type Config struct {
	DSN              string
	MinConns         int
	MaxConns         int
	ConnectTimeout   time.Duration
	StatementTimeout time.Duration
	IdleInTxTimeout  time.Duration
	HealthCheckPeriod time.Duration
}

// Pool wraps *pgxpool.Pool. We expose the raw pool for callers that
// need pgx-specific operations (CopyFrom, batch send, NotificationListener)
// while still owning lifecycle here.
type Pool struct {
	*pgxpool.Pool
	cfg Config
}

// New connects, applies session-level timeouts, and returns the pool.
// The connection check (Ping) runs with the configured ConnectTimeout
// so a misconfigured DSN fails fast rather than blocking forever.
func New(ctx context.Context, cfg Config) (*Pool, error) {
	if cfg.DSN == "" {
		return nil, errors.New("db: DSN required")
	}
	pcfg, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("db: parse dsn: %w", err)
	}
	if cfg.MinConns > 0 {
		pcfg.MinConns = int32(cfg.MinConns)
	}
	if cfg.MaxConns > 0 {
		pcfg.MaxConns = int32(cfg.MaxConns)
	}
	if cfg.ConnectTimeout > 0 {
		pcfg.ConnConfig.ConnectTimeout = cfg.ConnectTimeout
	}
	if cfg.HealthCheckPeriod > 0 {
		pcfg.HealthCheckPeriod = cfg.HealthCheckPeriod
	}

	// Apply per-session timeouts so misbehaving queries can't hang.
	if cfg.StatementTimeout > 0 || cfg.IdleInTxTimeout > 0 {
		afterConnect := pcfg.AfterConnect
		pcfg.AfterConnect = func(ctx context.Context, c *pgx.Conn) error {
			if afterConnect != nil {
				if err := afterConnect(ctx, c); err != nil {
					return err
				}
			}
			if cfg.StatementTimeout > 0 {
				if _, err := c.Exec(ctx, fmt.Sprintf("SET statement_timeout = %d", cfg.StatementTimeout.Milliseconds())); err != nil {
					return fmt.Errorf("db: set statement_timeout: %w", err)
				}
			}
			if cfg.IdleInTxTimeout > 0 {
				if _, err := c.Exec(ctx, fmt.Sprintf("SET idle_in_transaction_session_timeout = %d", cfg.IdleInTxTimeout.Milliseconds())); err != nil {
					return fmt.Errorf("db: set idle_in_transaction_session_timeout: %w", err)
				}
			}
			return nil
		}
	}

	logger := logging.FromContext(ctx)

	// Phase 1: pool construction. With MinConns>0, pgx eagerly opens
	// MinConns sockets here — slow DNS, TCP retries, or TLS handshakes
	// surface as latency in this call rather than in Ping.
	poolStart := time.Now()
	logger.Debug("db: pgxpool construction starting",
		"min_conns", cfg.MinConns,
		"max_conns", cfg.MaxConns,
		"connect_timeout_ms", cfg.ConnectTimeout.Milliseconds(),
	)
	pool, err := pgxpool.NewWithConfig(ctx, pcfg)
	poolMs := time.Since(poolStart).Milliseconds()
	if err != nil {
		logger.Debug("db: pgxpool construction failed", "elapsed_ms", poolMs, "err", err)
		return nil, fmt.Errorf("db: connect: %w", err)
	}
	logger.Debug("db: pgxpool construction ok", "elapsed_ms", poolMs)

	// Phase 2: explicit ping. Distinct timing here tells us whether the
	// flake is in pool warmup (above) or in the round-trip itself.
	pingStart := time.Now()
	pingCtx, cancel := context.WithTimeout(ctx, cfg.ConnectTimeout)
	defer cancel()
	logger.Debug("db: ping starting", "timeout_ms", cfg.ConnectTimeout.Milliseconds())
	if err := pool.Ping(pingCtx); err != nil {
		pingMs := time.Since(pingStart).Milliseconds()
		logger.Debug("db: ping failed",
			"elapsed_ms", pingMs,
			"pool_construct_ms", poolMs,
			"err", err,
		)
		pool.Close()
		return nil, fmt.Errorf("db: ping: %w", err)
	}
	pingMs := time.Since(pingStart).Milliseconds()
	logger.Debug("db: ping ok", "elapsed_ms", pingMs, "pool_construct_ms", poolMs)
	return &Pool{Pool: pool, cfg: cfg}, nil
}

// Close drains and closes the pool. Safe to call multiple times.
func (p *Pool) Close() {
	if p.Pool != nil {
		p.Pool.Close()
	}
}
