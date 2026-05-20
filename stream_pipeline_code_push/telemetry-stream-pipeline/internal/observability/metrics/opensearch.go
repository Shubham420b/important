package metrics

import "go.opentelemetry.io/otel/metric"

// OpenSearchMeters tracks bulk indexer behavior. Registered up-front
// even when OpenSearch is disabled: meter registration is cheap and
// keeps the wiring consistent.
type OpenSearchMeters struct {
	BulkFlushSize    metric.Int64Histogram   // by index, reason
	BulkFlushDuration metric.Float64Histogram // by index
	BulkErrors       metric.Int64Counter     // by index, error
}

func newOpenSearchMeters(m metric.Meter) (*OpenSearchMeters, error) {
	s, err := m.Int64Histogram("opensearch.bulk.flush.size",
		metric.WithDescription("Documents per OpenSearch bulk flush"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	d, err := m.Float64Histogram("opensearch.bulk.duration",
		metric.WithDescription("OpenSearch bulk flush duration"),
		metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	e, err := m.Int64Counter("opensearch.bulk.errors",
		metric.WithDescription("OpenSearch bulk errors"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	return &OpenSearchMeters{
		BulkFlushSize:     s,
		BulkFlushDuration: d,
		BulkErrors:        e,
	}, nil
}
