package metrics

import "go.opentelemetry.io/otel/metric"

// DBMeters covers Postgres pool stats and per-query observations.
//
// Attributes:
//
//	"op"     — short query identifier (e.g. "infrastructure.get_context",
//	           "connection.update_status"). Set by the store layer.
//	"reason" — for batch flushes: "size" | "time" | "explicit" | "shutdown"
//	"error"  — error class (e.g. "serialization", "deadlock", "conn")
type DBMeters struct {
	QueryDuration   metric.Float64Histogram // by op
	QueryErrors     metric.Int64Counter     // by op, error
	RetryTotal      metric.Int64Counter     // by op, error
	BatchFlushSize  metric.Int64Histogram   // by table, reason
	BatchFlushReason metric.Int64Counter    // by table, reason
	PoolAcquired    metric.Int64Counter
	PoolAcquireWait metric.Float64Histogram
}

func newDBMeters(m metric.Meter) (*DBMeters, error) {
	qd, err := m.Float64Histogram("db.query.duration",
		metric.WithDescription("Per-query duration"),
		metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	// `database_errors_total` keeps the production metric name.
	qe, err := m.Int64Counter("database_errors_total",
		metric.WithDescription("DB query errors"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	rt, err := m.Int64Counter("db.retry.total",
		metric.WithDescription("Transient DB retries"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	bs, err := m.Int64Histogram("db.batch.flush.size",
		metric.WithDescription("Rows per batcher flush"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	br, err := m.Int64Counter("db.batch.flush.reason",
		metric.WithDescription("Batcher flush reason counter"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	pa, err := m.Int64Counter("db.pool.acquired",
		metric.WithDescription("Pool connection acquisitions"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	pw, err := m.Float64Histogram("db.pool.acquire.wait",
		metric.WithDescription("Time spent waiting for a pool connection"),
		metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	return &DBMeters{
		QueryDuration:    qd,
		QueryErrors:      qe,
		RetryTotal:       rt,
		BatchFlushSize:   bs,
		BatchFlushReason: br,
		PoolAcquired:     pa,
		PoolAcquireWait:  pw,
	}, nil
}
