package logging

import (
	"context"
	"crypto/rand"
	"encoding/hex"
)

// Standard log keys. These are the only fields the pipeline middleware
// is expected to attach to every flow context. Topic-specific code may
// add its own (e.g. "device_serial", "venue_id") via With.
const (
	KeyCorrelationID = "cid"
	KeyTopic         = "topic"
	KeyPartition     = "partition"
	KeyOffset        = "offset"
	KeyKafkaKey      = "kafka_key"
	KeyMessageType   = "message_type"
)

// correlationIDKey is a separate ctx key from the logger so callers can
// retrieve the correlation ID directly without parsing the logger's
// attribute list. This matters for Kafka producer headers and for span
// attributes — both consume the ID, neither wants the slog handle.
type correlationIDKey struct{}

// newCorrelationID returns a 16-hex-char (64-bit) random ID.
func newCorrelationID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// WithCorrelationID generates a new short correlation ID and binds it
// both as a dedicated context value and as the "cid" log field. The
// returned context's logger inherits any previously-bound fields.
//
// If a correlation ID already exists on ctx (e.g. propagated from an
// upstream Kafka header), it is reused rather than replaced.
func WithCorrelationID(ctx context.Context) context.Context {
	if id := CorrelationIDFromContext(ctx); id != "" {
		return ctx
	}
	id := newCorrelationID()
	ctx = context.WithValue(ctx, correlationIDKey{}, id)
	ctx = With(ctx, KeyCorrelationID, id)
	return ctx
}

// WithExistingCorrelationID binds an externally-provided correlation
// ID to ctx (e.g. one extracted from an inbound Kafka header). If id is
// empty, this is equivalent to WithCorrelationID.
func WithExistingCorrelationID(ctx context.Context, id string) context.Context {
	if id == "" {
		return WithCorrelationID(ctx)
	}
	ctx = context.WithValue(ctx, correlationIDKey{}, id)
	ctx = With(ctx, KeyCorrelationID, id)
	return ctx
}

// CorrelationIDFromContext returns the correlation ID bound to ctx, or
// the empty string if none is present.
func CorrelationIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v, ok := ctx.Value(correlationIDKey{}).(string); ok {
		return v
	}
	return ""
}
