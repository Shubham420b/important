package pipeline

import (
	"context"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/logging"
)

// FlowFields enumerates the structured fields the middleware binds
// onto the per-message context. Domain code can extend this with its
// own fields via logging.With after extracting the event.
type FlowFields struct {
	Flow      string // e.g. "connection"
	Topic     string
	Partition int32
	Offset    int64
	Key       string // hex MAC or venue ID
	MAC       string // optional, populated post-parse
	OrgID     int64
	VenueID   int64
}

// withFlowFields starts the correlation ID for this message and
// installs a summary slot on the context (see Summary). Routing
// fields (flow/topic/partition/offset/key) are intentionally NOT
// bound onto the per-message logger — they would repeat on every
// downstream line. The pipeline middleware emits them once on the
// "message received" entry log instead.
//
// We DO stash the Kafka partition on context for the rare flow that
// needs it inside Process — currently the topology consumer's
// per-(partition, infra_group_id) sequence-gap detector. Other
// flows can ignore it (PartitionFromContext returns -1 by default).
func withFlowFields(ctx context.Context, f FlowFields) context.Context {
	ctx = logging.WithCorrelationID(ctx)
	ctx = context.WithValue(ctx, partitionKey{}, f.Partition)
	return withSummarySlot(ctx)
}

type partitionKey struct{}

// PartitionFromContext returns the Kafka partition the current
// in-flight message was consumed from. Returns -1 when the context
// wasn't constructed by the pipeline middleware (e.g. background
// work, tests). The topology flow is the only known consumer of this.
func PartitionFromContext(ctx context.Context) int32 {
	if ctx == nil {
		return -1
	}
	v, ok := ctx.Value(partitionKey{}).(int32)
	if !ok {
		return -1
	}
	return v
}

// Summary is the per-message result a Processor can populate during
// Process() so the pipeline middleware can emit ONE final INFO line
// per message instead of two (one from the domain, one from the
// framework). The middleware appends `attempts` and total wall-clock
// before emitting; Processors should not include those themselves.
//
// Headline is the human-readable message ("infra_join processed for
// AP (no status change, still connected)"); Attrs is the structured
// payload (slog-style alternating key/value pairs).
type Summary struct {
	Headline string
	Attrs    []any
}

type summaryKey struct{}

// summarySlot is a pointer holder so SetSummary can mutate state
// reachable from a context the caller no longer holds a write
// reference to. Without the indirection, SetSummary would have to
// return a new context that the call site would then have to thread
// back out — but Process() can only return error, so the slot has to
// be writeable in place.
type summarySlot struct {
	value Summary
	set   bool
}

func withSummarySlot(ctx context.Context) context.Context {
	return context.WithValue(ctx, summaryKey{}, &summarySlot{})
}

// SetSummary records the per-message summary on ctx. The pipeline
// middleware reads it via getSummary after the processor returns nil
// and emits the merged INFO line. Calling SetSummary on a context
// that doesn't carry a slot (e.g. background work outside the
// pipeline middleware) is a silent no-op.
func SetSummary(ctx context.Context, headline string, attrs ...any) {
	slot, _ := ctx.Value(summaryKey{}).(*summarySlot)
	if slot == nil {
		return
	}
	slot.value = Summary{Headline: headline, Attrs: attrs}
	slot.set = true
}

// getSummary returns the summary set during Process(), or (Summary{},
// false) if the processor didn't call SetSummary.
func getSummary(ctx context.Context) (Summary, bool) {
	slot, _ := ctx.Value(summaryKey{}).(*summarySlot)
	if slot == nil || !slot.set {
		return Summary{}, false
	}
	return slot.value, true
}
