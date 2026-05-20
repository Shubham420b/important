package metrics

import "go.opentelemetry.io/otel/metric"

// PipelineMeters covers per-flow timing and outcome counters.
// Recorded by the middleware in internal/pipeline.
//
// Attributes:
//
//	"flow"  — flow name (e.g. "connection", "state")
//	"outcome" — "success" | "transient_retry" | "permanent_dlq" | "skip"
//	"error" — error class (when outcome != success)
type PipelineMeters struct {
	FlowDuration metric.Float64Histogram
	FlowOutcome  metric.Int64Counter
	ParseErrors  metric.Int64Counter
}

func newPipelineMeters(m metric.Meter) (*PipelineMeters, error) {
	d, err := m.Float64Histogram("pipeline.flow.duration",
		metric.WithDescription("Per-flow processing duration"),
		metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	o, err := m.Int64Counter("pipeline.flow.outcome",
		metric.WithDescription("Flow outcome counter"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	pe, err := m.Int64Counter("pipeline.parse.errors",
		metric.WithDescription("Parser errors (always classified as Permanent)"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	return &PipelineMeters{
		FlowDuration: d,
		FlowOutcome:  o,
		ParseErrors:  pe,
	}, nil
}
