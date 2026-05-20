// Package redis wraps go-redis/v9 with the connection settings the
// pipeline cares about (TLS for ElastiCache, sane timeouts, retry on
// transient errors). Concrete cache stores live in
// internal/infra/redis/cache.
package redis

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Config is the subset of internal/config.Redis the client needs.
type Config struct {
	Host         string
	Port         int
	Password     string
	UseTLS       bool
	DB           int
	PoolSize     int
	MinIdleConns int
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	PoolTimeout  time.Duration
	MaxRetries   int
}

// Client wraps *redis.Client. We re-export the inner so callers can
// run pipelines or scripts that aren't covered by helper methods.
type Client struct {
	*redis.Client
}

// New constructs and pings the Redis client. The Ping uses DialTimeout
// so a misconfigured host fails fast.
func New(ctx context.Context, cfg Config) (*Client, error) {
	if cfg.Host == "" {
		return nil, errors.New("redis: host required")
	}
	addr := fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)
	opts := &redis.Options{
		Addr:            addr,
		Password:        cfg.Password,
		DB:              cfg.DB,
		PoolSize:        cfg.PoolSize,
		MinIdleConns:    cfg.MinIdleConns,
		DialTimeout:     cfg.DialTimeout,
		ReadTimeout:     cfg.ReadTimeout,
		WriteTimeout:    cfg.WriteTimeout,
		PoolTimeout:     cfg.PoolTimeout,
		MaxRetries:      cfg.MaxRetries,
		MinRetryBackoff: 8 * time.Millisecond,
		MaxRetryBackoff: 512 * time.Millisecond,
	}
	if cfg.UseTLS {
		// AWS ElastiCache uses certificates issued from public CAs;
		// MinVersion 1.2 is the floor for any modern deployment.
		opts.TLSConfig = &tls.Config{
			MinVersion: tls.VersionTLS12,
		}
	}
	c := redis.NewClient(opts)
	pingCtx, cancel := context.WithTimeout(ctx, cfg.DialTimeout)
	defer cancel()
	if err := c.Ping(pingCtx).Err(); err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("redis: ping: %w", err)
	}
	return &Client{Client: c}, nil
}

// Close gracefully closes the underlying client. Safe to call
// repeatedly.
func (c *Client) Close() error {
	if c == nil || c.Client == nil {
		return nil
	}
	return c.Client.Close()
}
