// Package kafka wraps confluent-kafka-go (librdkafka). The transport
// layer is intentionally thin: consumer, producer, DLQ, header
// adapters, and lag metrics. Per-message orchestration lives in
// internal/pipeline; per-partition concurrency lives in internal/worker.
package kafka

import (
	"time"

	ck "github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/tracing"
)

// Header is a Kafka message header. Mirrors the neutral form defined
// in observability/tracing so trace context flows without either side
// importing the other.
type Header = tracing.Header

// Message is the internal representation. We avoid leaking
// confluent-kafka-go types out of the transport package so consumers
// of this layer don't drag in a CGo dependency at API time.
type Message struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []Header
	Timestamp time.Time
}

// fromCK converts a librdkafka message into our internal struct.
// Only used by the consumer; producers build Messages directly.
func fromCK(m *ck.Message) *Message {
	if m == nil {
		return nil
	}
	out := &Message{
		Key:       m.Key,
		Value:     m.Value,
		Timestamp: m.Timestamp,
	}
	if m.TopicPartition.Topic != nil {
		out.Topic = *m.TopicPartition.Topic
	}
	out.Partition = m.TopicPartition.Partition
	out.Offset = int64(m.TopicPartition.Offset)
	if len(m.Headers) > 0 {
		out.Headers = make([]Header, 0, len(m.Headers))
		for _, h := range m.Headers {
			out.Headers = append(out.Headers, Header{Key: h.Key, Value: h.Value})
		}
	}
	return out
}

// toCKHeaders converts our headers to librdkafka's format for produce.
func toCKHeaders(headers []Header) []ck.Header {
	if len(headers) == 0 {
		return nil
	}
	out := make([]ck.Header, 0, len(headers))
	for _, h := range headers {
		out = append(out, ck.Header{Key: h.Key, Value: h.Value})
	}
	return out
}

// HeaderValue returns the value of the named header, or nil when absent.
func (m *Message) HeaderValue(key string) []byte {
	if m == nil {
		return nil
	}
	for _, h := range m.Headers {
		if h.Key == key {
			return h.Value
		}
	}
	return nil
}

// SetHeader replaces or appends a header value in place.
func (m *Message) SetHeader(key string, value []byte) {
	for i := range m.Headers {
		if m.Headers[i].Key == key {
			m.Headers[i].Value = value
			return
		}
	}
	m.Headers = append(m.Headers, Header{Key: key, Value: value})
}
