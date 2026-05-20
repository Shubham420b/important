// Package worker owns the concurrency model: one goroutine per Kafka
// partition, optional within-partition fan-out via keyed dispatcher,
// in-order offset commits, and runtime ordering invariant assertions.
//
// The package depends on internal/transport/kafka for Message + Consumer
// types and on internal/observability for metrics. It does not depend
// on internal/pipeline — the pipeline runs *on top of* this worker
// pool by registering a Handler.
package worker

import (
	"context"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
)

// Handler processes a single message. The pipeline package passes a
// closure that does parse + Process + classify + retry; the worker
// only cares whether nil came back.
//
// Handler must NOT swallow ctx cancellation — if it returns ctx.Err()
// during shutdown, the worker treats the message as undelivered and
// does NOT advance the commit pointer. The next consumer in the group
// will replay it.
type Handler func(ctx context.Context, m *kafka.Message) error

// OrderingMode specifies how messages within a single partition can
// be parallelized. Determined per topic by the registered Processor.
type OrderingMode int

const (
	// OrderStrict: messages execute sequentially in offset order.
	// Worker count per partition: 1.
	OrderStrict OrderingMode = iota

	// OrderPerSubkey: messages with the same sub-key execute
	// sequentially; different sub-keys may execute in parallel up to
	// Parallelism. Sub-key extraction is provided by KeyFn.
	OrderPerSubkey

	// OrderNone: no ordering required. Up to Parallelism workers may
	// execute concurrently.
	OrderNone
)

// SubKeyFn extracts the within-partition ordering key from a message.
// Required for OrderPerSubkey; ignored otherwise.
type SubKeyFn func(*kafka.Message) []byte

// TopicSpec configures the worker model for a single topic.
type TopicSpec struct {
	Topic       string
	Mode        OrderingMode
	SubKeyFn    SubKeyFn
	Parallelism int
}
