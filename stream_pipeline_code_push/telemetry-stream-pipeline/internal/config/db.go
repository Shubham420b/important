package config

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

// DB holds Postgres connection settings. The operator may set
// TELEMETRY_DB_* pieces or provide a single DATABASE_URL.
type DB struct {
	// DSN is the resolved connection string in URL form, suitable for pgx.
	DSN string

	// Tuning
	PoolMinConns       int
	PoolMaxConns       int
	ConnectTimeout     time.Duration
	StatementTimeout   time.Duration
	IdleInTxTimeout    time.Duration
	HealthCheckPeriod  time.Duration

	// SSLMode is propagated into the DSN if not already present.
	SSLMode string
}

func loadDB() (DB, error) {
	var d DB
	var errs []error

	// Either an explicit DATABASE_URL, or assembled from parts.
	if raw := strings.TrimSpace(getenv("DATABASE_URL")); raw != "" {
		d.DSN = raw
	} else {
		host, err := requireString("TELEMETRY_DB_URL")
		if err != nil {
			errs = append(errs, err)
		}
		name, err := requireString("TELEMETRY_DB_NAME")
		if err != nil {
			errs = append(errs, err)
		}
		user, err := requireString("TELEMETRY_DB_USERNAME")
		if err != nil {
			errs = append(errs, err)
		}
		pass, err := requireString("TELEMETRY_DB_PASSWORD")
		if err != nil {
			errs = append(errs, err)
		}
		d.SSLMode = optionalString("TELEMETRY_DB_SSLMODE", "require")
		if len(errs) == 0 {
			d.DSN = fmt.Sprintf("postgres://%s:%s@%s/%s?sslmode=%s",
				url.QueryEscape(user),
				url.QueryEscape(pass),
				host,
				url.PathEscape(name),
				d.SSLMode,
			)
		}
	}

	if v, err := optionalInt("DB_POOL_MIN_CONNS", 2); err != nil {
		errs = append(errs, err)
	} else {
		d.PoolMinConns = v
	}
	if v, err := optionalInt("DB_POOL_MAX_CONNS", 20); err != nil {
		errs = append(errs, err)
	} else {
		d.PoolMaxConns = v
	}
	if v, err := optionalDuration("DB_CONNECT_TIMEOUT", 5*time.Second); err != nil {
		errs = append(errs, err)
	} else {
		d.ConnectTimeout = v
	}
	if v, err := optionalDuration("DB_STATEMENT_TIMEOUT", 30*time.Second); err != nil {
		errs = append(errs, err)
	} else {
		d.StatementTimeout = v
	}
	if v, err := optionalDuration("DB_IDLE_IN_TX_TIMEOUT", 60*time.Second); err != nil {
		errs = append(errs, err)
	} else {
		d.IdleInTxTimeout = v
	}
	if v, err := optionalDuration("DB_HEALTHCHECK_PERIOD", 30*time.Second); err != nil {
		errs = append(errs, err)
	} else {
		d.HealthCheckPeriod = v
	}

	return d, errors.Join(errs...)
}

func (d DB) Validate() error {
	var errs []error
	if d.DSN == "" {
		errs = append(errs, errors.New("db: DSN is empty"))
	}
	if d.PoolMaxConns < d.PoolMinConns {
		errs = append(errs, fmt.Errorf("db: pool max (%d) < min (%d)", d.PoolMaxConns, d.PoolMinConns))
	}
	if d.PoolMinConns < 1 {
		errs = append(errs, errors.New("db: pool min must be >= 1"))
	}
	return errors.Join(errs...)
}

// getenv is split out for testability — env.go uses os.Getenv directly.
var getenv = func(key string) string { return optionalString(key, "") }
