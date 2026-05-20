// Package config loads and validates runtime configuration for the
// telemetry stream service.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// envMissing is returned for required env vars that are not set.
type envMissing struct{ key string }

func (e envMissing) Error() string { return fmt.Sprintf("required env var not set: %s", e.key) }

// requireString reads an env var and returns an error if it is unset
// or empty after trimming whitespace.
func requireString(key string) (string, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return "", envMissing{key: key}
	}
	return v, nil
}

// optionalString returns the env value or fallback when unset/empty.
func optionalString(key, fallback string) string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	return v
}

// optionalInt parses an integer env var or returns fallback.
func optionalInt(key string, fallback int) (int, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("env %s: invalid int %q: %w", key, v, err)
	}
	return n, nil
}

// optionalBool parses a boolean env var or returns fallback.
// Accepts: 1/0, true/false, yes/no, on/off (case-insensitive).
func optionalBool(key string, fallback bool) (bool, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback, nil
	}
	switch strings.ToLower(v) {
	case "1", "true", "yes", "on":
		return true, nil
	case "0", "false", "no", "off":
		return false, nil
	default:
		return false, fmt.Errorf("env %s: invalid bool %q", key, v)
	}
}

// optionalDuration parses a Go duration string (e.g. "200ms", "5s").
func optionalDuration(key string, fallback time.Duration) (time.Duration, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("env %s: invalid duration %q: %w", key, v, err)
	}
	return d, nil
}
