package metrics

import (
	"go.opentelemetry.io/otel/metric"
)

// KafkaMeters exposes consumer/producer instruments. Attribute keys
// used at recording sites:
//
//	"topic"     — the Kafka topic name
//	"partition" — partition index as int64
//	"error"     — short error category (when applicable)
type KafkaMeters struct {
	MessagesConsumed metric.Int64Counter   // by topic
	MessagesProduced metric.Int64Counter   // by topic
	ConsumeErrors    metric.Int64Counter   // by topic, error
	ProduceErrors    metric.Int64Counter   // by topic, error
	CommitsTotal     metric.Int64Counter   // by topic
	Lag              metric.Int64Gauge     // by topic, partition (latest committed→high-water)
	ProcessingTime   metric.Float64Histogram // by topic; seconds
	DLQTotal         metric.Int64Counter   // by topic, reason
}

func newKafkaMeters(m metric.Meter) (*KafkaMeters, error) {
	// Names match the production metric set so existing dashboards
	// and alerts continue to bind. Newer meters use dot-namespaced
	// names.
	consumed, err := m.Int64Counter("kafka_messages_consumed_total",
		metric.WithDescription("Number of Kafka messages consumed"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	produced, err := m.Int64Counter("kafka_produced_messages_total",
		metric.WithDescription("Number of Kafka messages produced"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	consumeErr, err := m.Int64Counter("kafka_consume_errors_total",
		metric.WithDescription("Kafka consume errors"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	produceErr, err := m.Int64Counter("kafka_produce_errors_total",
		metric.WithDescription("Kafka produce errors"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	commits, err := m.Int64Counter("kafka.commits.total",
		metric.WithDescription("Successful Kafka offset commits"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	lag, err := m.Int64Gauge("kafka_consumer_lag",
		metric.WithDescription("Per-partition consumer lag (high-water minus committed)"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	procTime, err := m.Float64Histogram("message_processing_time",
		metric.WithDescription("End-to-end per-message processing time"),
		metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	dlq, err := m.Int64Counter("kafka.dlq.total",
		metric.WithDescription("Messages routed to the dead-letter topic"),
		metric.WithUnit("1"))
	if err != nil {
		return nil, err
	}
	return &KafkaMeters{
		MessagesConsumed: consumed,
		MessagesProduced: produced,
		ConsumeErrors:    consumeErr,
		ProduceErrors:    produceErr,
		CommitsTotal:     commits,
		Lag:              lag,
		ProcessingTime:   procTime,
		DLQTotal:         dlq,
	}, nil
}
