package app

import (
	"context"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/pipeline"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/worker"
)

// noopProcessor is a stand-in registered for topics that do not yet
// have a real Processor wired up. It passes Parse through as raw
// bytes and Process is an unconditional no-op so the platform
// substrate (Kafka + Worker + Pipeline middleware + commits) can run
// against real traffic.
//
// Replace with a topic-specific Processor once the flow is implemented.
type noopProcessor struct {
	topic string
}

func newNoopProcessor(topic string) *noopProcessor { return &noopProcessor{topic: topic} }

func (n *noopProcessor) Parse(raw []byte) (pipeline.Event, error) { return raw, nil }

func (n *noopProcessor) Ordering() worker.TopicSpec {
	// Strict per-MAC is the safest choice for a no-op:
	// 1 worker per partition, no cross-key fan-out concerns.
	return worker.TopicSpec{Topic: n.topic, Mode: worker.OrderStrict, Parallelism: 1}
}

func (n *noopProcessor) Process(_ context.Context, _ pipeline.Event) error { return nil }
