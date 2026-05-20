// Package config provides typed, validated configuration loaded from
// environment variables (with optional AWS Secrets Manager hydration).
//
// Contract:
//   - Required env vars produce a non-nil error from Load. The error
//     joins every missing/invalid var so the operator sees them all in
//     one shot rather than fixing-and-retrying.
//   - Validate is called by Load and may also be invoked manually by
//     tests after constructing a Config directly.
//   - All optional fields have explicit defaults that match the
//     documented production behavior wherever practical.
package config

import (
	"context"
	"errors"

	"github.com/joho/godotenv"
)

// Config is the root struct passed (or pointed at) by every constructor
// in internal/. Sub-structs are flat — no maps — to keep callers honest
// about what they read.
type Config struct {
	Tuning     Tuning
	Kafka      Kafka
	DB         DB
	Redis      Redis
	OpenSearch OpenSearch
}

// Load reads env (optionally hydrated from AWS Secrets Manager when
// ENV != "local") and returns a validated Config. In local mode the
// function additionally attempts to load a .env file from the working
// directory; production deployments should rely on the platform to
// inject env vars and have no .env file present.
func Load(ctx context.Context) (*Config, error) {
	// Best-effort .env hydration for local dev. Existing env wins.
	_ = godotenv.Load()

	if err := LoadSecretsIntoEnv(ctx); err != nil {
		return nil, err
	}

	tuning, errT := loadTuning()
	kafka, errK := loadKafka()
	db, errD := loadDB()
	redis, errR := loadRedis()
	os_, errO := loadOpenSearch()

	if joined := errors.Join(errT, errK, errD, errR, errO); joined != nil {
		return nil, joined
	}

	cfg := &Config{
		Tuning:     tuning,
		Kafka:      kafka,
		DB:         db,
		Redis:      redis,
		OpenSearch: os_,
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// Validate runs invariants across every sub-config and aggregates errors.
func (c *Config) Validate() error {
	return errors.Join(
		c.Tuning.Validate(),
		c.Kafka.Validate(),
		c.DB.Validate(),
		c.Redis.Validate(),
		c.OpenSearch.Validate(),
	)
}
