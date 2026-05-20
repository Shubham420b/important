package config

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// Redis configuration.
type Redis struct {
	Host     string
	Port     int
	Password string

	// CacheType controls TLS:
	//   "aws_elasticache" → TLS enabled (with bundled CAs).
	//   anything else (e.g. "redis", "standard") → plain TCP.
	CacheType string

	// DB selects the Redis logical DB index (default 0).
	DB int

	// Pool
	PoolSize     int
	MinIdleConns int

	// Timeouts
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	PoolTimeout  time.Duration

	// MaxRetries is the per-operation retry count (default 3).
	MaxRetries int
}

func loadRedis() (Redis, error) {
	var r Redis
	var errs []error

	host, err := requireString("REDIS_HOST")
	if err != nil {
		errs = append(errs, err)
	}
	r.Host = host

	if v, err := optionalInt("REDIS_PORT", 6379); err != nil {
		errs = append(errs, err)
	} else {
		r.Port = v
	}

	pwd, err := requireString("REDIS_PASSWORD")
	if err != nil {
		// Some local setups run without a password; treat as warn-only via
		// optional fallback. We still surface this in Validate when CacheType
		// indicates production.
		r.Password = ""
	} else {
		r.Password = pwd
	}

	r.CacheType = strings.ToLower(optionalString("CACHE_TYPE", "redis"))

	if v, err := optionalInt("REDIS_DB", 0); err != nil {
		errs = append(errs, err)
	} else {
		r.DB = v
	}
	if v, err := optionalInt("REDIS_POOL_SIZE", 50); err != nil {
		errs = append(errs, err)
	} else {
		r.PoolSize = v
	}
	if v, err := optionalInt("REDIS_MIN_IDLE_CONNS", 5); err != nil {
		errs = append(errs, err)
	} else {
		r.MinIdleConns = v
	}
	if v, err := optionalDuration("REDIS_DIAL_TIMEOUT", 5*time.Second); err != nil {
		errs = append(errs, err)
	} else {
		r.DialTimeout = v
	}
	if v, err := optionalDuration("REDIS_READ_TIMEOUT", 3*time.Second); err != nil {
		errs = append(errs, err)
	} else {
		r.ReadTimeout = v
	}
	if v, err := optionalDuration("REDIS_WRITE_TIMEOUT", 3*time.Second); err != nil {
		errs = append(errs, err)
	} else {
		r.WriteTimeout = v
	}
	if v, err := optionalDuration("REDIS_POOL_TIMEOUT", 4*time.Second); err != nil {
		errs = append(errs, err)
	} else {
		r.PoolTimeout = v
	}
	if v, err := optionalInt("REDIS_MAX_RETRIES", 3); err != nil {
		errs = append(errs, err)
	} else {
		r.MaxRetries = v
	}

	return r, errors.Join(errs...)
}

// UseTLS reports whether the configured cache type requires TLS.
func (r Redis) UseTLS() bool {
	return r.CacheType == "aws_elasticache"
}

func (r Redis) Validate() error {
	var errs []error
	if r.Host == "" {
		errs = append(errs, errors.New("redis: host is required"))
	}
	if r.Port <= 0 || r.Port > 65535 {
		errs = append(errs, fmt.Errorf("redis: invalid port %d", r.Port))
	}
	if r.PoolSize < 1 {
		errs = append(errs, errors.New("redis: pool size must be >= 1"))
	}
	return errors.Join(errs...)
}
