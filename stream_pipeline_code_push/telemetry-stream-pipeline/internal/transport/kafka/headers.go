package kafka

import "github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/logging"

// Standard transport-level headers. Trace context headers (traceparent,
// tracestate, baggage) are managed by observability/tracing.Inject and
// are not enumerated here — that package owns their names.
const (
	// HeaderCorrelationID stores the pipeline correlation ID so log
	// lines on either side of a topic boundary can be joined. Mirrors
	// the field name slog uses (see observability/logging).
	HeaderCorrelationID = "x-correlation-id"

	// DLQ headers, set by dlq.go.
	HeaderDLQOriginalTopic = "x-dlq-original-topic"
	HeaderDLQError         = "x-dlq-error"
	HeaderDLQErrorClass    = "x-dlq-error-class"
	HeaderDLQTimestamp     = "x-dlq-timestamp"
	HeaderDLQAttempt       = "x-dlq-attempt"
)

// CorrelationFromMessage extracts the correlation ID from message
// headers. Returns "" when absent.
func CorrelationFromMessage(m *Message) string {
	if m == nil {
		return ""
	}
	return string(m.HeaderValue(HeaderCorrelationID))
}

// SetCorrelationOnMessage stamps the correlation ID into headers.
// Used by the producer when the caller has a fresh ID it wants
// downstream consumers to inherit.
func SetCorrelationOnMessage(m *Message, id string) {
	if m == nil || id == "" {
		return
	}
	m.SetHeader(HeaderCorrelationID, []byte(id))
	_ = logging.KeyCorrelationID // keep the import in use as a compile-time link
}
