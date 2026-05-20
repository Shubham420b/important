package metrics

import "go.opentelemetry.io/otel/metric"

// WorkerMeters tracks per-partition concurrency behavior. Hot-key
// detection is the early-warning signal for venue-keyed topics; sample
// rate aggregated by venue/MAC is published as a histogram.
//
// Attributes:
//
//	"topic"     — Kafka topic
//	"partition" — partition index
type WorkerMeters struct {
	InFlight     metric.Int64Gauge       // by topic, partition (current depth)
	QueueDepth   metric.Int64Gauge       // by topic, partition
	HotKeyRate   metric.Int64Histogram   // by topic; sub-key processing count per window
	InvariantHit metric.Int64Counter     // by topic; runtime ordering-violation panics caught (should be 0)
}

func newWorkerMeters(m metric.Meter) (*WorkerMeters, error) {
	inf, err := m.Int64Gauge("worker.inflight",
		metric.WithDescription("In-flight messages per partition"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	qd, err := m.Int64Gauge("worker.queue.depth",
		metric.WithDescription("Pending message channel depth per partition"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	hk, err := m.Int64Histogram("worker.hotkey.rate",
		metric.WithDescription("Per-window message count per sub-key (hot-key indicator)"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	iv, err := m.Int64Counter("worker.invariant.violations",
		metric.WithDescription("Runtime ordering invariant violations (should be 0)"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	return &WorkerMeters{
		InFlight:     inf,
		QueueDepth:   qd,
		HotKeyRate:   hk,
		InvariantHit: iv,
	}, nil
}
