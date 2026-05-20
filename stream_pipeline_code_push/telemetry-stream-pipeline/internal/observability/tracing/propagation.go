package tracing

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// Header is one Kafka message header. We avoid importing the Kafka
// transport package to keep this layer dependency-free; the transport
// package adapts its native header type to/from this slice.
type Header struct {
	Key   string
	Value []byte
}

// kafkaCarrier adapts a header slice to TextMapCarrier. The carrier
// is stable across iteration; mutations happen through Set, which
// appends or replaces matching keys.
type kafkaCarrier struct {
	headers *[]Header
}

func (c kafkaCarrier) Get(key string) string {
	for _, h := range *c.headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c kafkaCarrier) Set(key, value string) {
	for i, h := range *c.headers {
		if h.Key == key {
			(*c.headers)[i].Value = []byte(value)
			return
		}
	}
	*c.headers = append(*c.headers, Header{Key: key, Value: []byte(value)})
}

func (c kafkaCarrier) Keys() []string {
	keys := make([]string, 0, len(*c.headers))
	for _, h := range *c.headers {
		keys = append(keys, h.Key)
	}
	return keys
}

// Inject writes the active span context (and baggage) into the headers
// slice. The slice is mutated in place and the same pointer is
// returned for convenience.
func Inject(ctx context.Context, headers *[]Header) *[]Header {
	if headers == nil {
		h := []Header{}
		headers = &h
	}
	otel.GetTextMapPropagator().Inject(ctx, kafkaCarrier{headers: headers})
	return headers
}

// Extract reads any propagated trace context from the headers and
// returns a new context carrying it. If no headers are present the
// original ctx is returned unchanged.
func Extract(ctx context.Context, headers []Header) context.Context {
	c := kafkaCarrier{headers: &headers}
	return otel.GetTextMapPropagator().Extract(ctx, c)
}

// Carrier returns the underlying TextMapCarrier for callers that need
// to compose with other propagators.
func Carrier(headers *[]Header) propagation.TextMapCarrier {
	return kafkaCarrier{headers: headers}
}
