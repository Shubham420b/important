package flows

import (
	"context"
	"errors"
	"fmt"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/topology"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/pipeline"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/worker"
)

// TopologyProcessor is the pipeline.Processor for the topology
// consumer. The seq-gap detector is per-process; we don't share
// state across pods because the cross-pod coordination cost
// outweighs the marginal detection accuracy.
type TopologyProcessor struct {
	service *topology.Service
	topic   string
}

// NewTopologyProcessor constructs.
func NewTopologyProcessor(topic string, service *topology.Service) (*TopologyProcessor, error) {
	if service == nil {
		return nil, errors.New("topology processor: service required")
	}
	if topic == "" {
		return nil, errors.New("topology processor: topic required")
	}
	return &TopologyProcessor{topic: topic, service: service}, nil
}

// topologyEvent wraps the raw bytes; partition is read from the ctx
// at Process time (the pipeline middleware binds it via FlowFields
// before invoking processor.Process — see pipeline.PartitionFromContext).
type topologyEvent struct {
	raw []byte
}

// Parse implements pipeline.Processor.
func (p *TopologyProcessor) Parse(raw []byte) (pipeline.Event, error) {
	if len(raw) == 0 {
		return nil, pipeline.Permanent(errors.New("topology: empty payload"))
	}
	return &topologyEvent{raw: raw}, nil
}

// Ordering implements pipeline.Processor. Topology must process
// per-(partition, infra_group_id) in order so the seq-gap detector
// sees consistent state. Strict-per-partition ordering is the
// minimum guarantee.
func (p *TopologyProcessor) Ordering() worker.TopicSpec {
	return worker.TopicSpec{
		Topic:       p.topic,
		Mode:        worker.OrderStrict,
		Parallelism: 1,
	}
}

// Process implements pipeline.Processor. Partition is recovered from
// the ctx (bound by the pipeline middleware via FlowFields). Falls
// back to -1 only if the ctx wasn't built by the middleware (tests).
func (p *TopologyProcessor) Process(ctx context.Context, event pipeline.Event) error {
	ev, ok := event.(*topologyEvent)
	if !ok {
		return pipeline.Permanent(fmt.Errorf("topology processor: unexpected event type %T", event))
	}
	partition := pipeline.PartitionFromContext(ctx)
	return p.service.Process(ctx, partition, ev.raw)
}
