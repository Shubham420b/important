// Package pipeline owns orchestration: the Processor interface, the
// topic→processor router, error classification, retry policy, the
// flow context with correlation/MAC/venue fields, and the stale
// dispatcher used by topology-style flows.
//
// The Processor interface is intentionally minimal — three methods,
// no logging/metrics/retry inside Process. Cross-cutting concerns
// live in the middleware chain assembled by Pipeline.
package pipeline

import (
	"context"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/worker"
)

// Event is the typed in-memory representation a Processor produces
// from a raw Kafka payload. Each flow defines its own concrete type
// (e.g. connection.ConnectionEvent); the pipeline treats it as `any`.
type Event any

// Processor is the contract every topic handler implements. The
// interface is locked at three methods — do NOT add logging,
// metrics, retry, or error classification here. Those concerns belong
// in the middleware wrapped by Pipeline.
type Processor interface {
	// Parse converts the raw payload to a typed Event. Errors here
	// are always classified as Permanent (DLQ) — there's no point
	// retrying a malformed message.
	Parse(raw []byte) (Event, error)

	// Ordering tells the worker pool how to schedule messages from
	// this topic. See worker.OrderingMode for the choices.
	Ordering() worker.TopicSpec

	// Process executes the business logic. It must NOT log per-
	// message info (the middleware does that via the bound context),
	// must NOT increment metrics (middleware), and must NOT retry on
	// transient errors (middleware) — instead, return an error that
	// classify() recognizes as Transient.
	Process(ctx context.Context, event Event) error
}
