package metrics

import "go.opentelemetry.io/otel/metric"

// RedisMeters covers cache hit/miss and per-op latency.
//
// Attributes:
//
//	"op"   — short op identifier (e.g. "infra.get", "stats.set", "stale.clear")
//	"hit"  — "true" | "false" for the get/lookup ops
//	"error" — short error category
type RedisMeters struct {
	OpDuration metric.Float64Histogram // by op
	OpErrors   metric.Int64Counter     // by op, error
	CacheHits  metric.Int64Counter     // by op, hit
}

func newRedisMeters(m metric.Meter) (*RedisMeters, error) {
	d, err := m.Float64Histogram("redis.op.duration",
		metric.WithDescription("Per-op Redis latency"),
		metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	// `redis_errors_total` keeps the production metric name so
	// existing dashboards continue to bind.
	e, err := m.Int64Counter("redis_errors_total",
		metric.WithDescription("Redis op errors"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	h, err := m.Int64Counter("redis.cache.lookups",
		metric.WithDescription("Cache lookups, labeled by hit boolean"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	return &RedisMeters{
		OpDuration: d,
		OpErrors:   e,
		CacheHits:  h,
	}, nil
}
