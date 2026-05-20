package flows

import (
	"context"
	"errors"
	"fmt"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/topomap"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/pipeline"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/worker"
)

// TopomapProcessor is the pipeline.Processor for cnc_res. Strict
// per-partition ordering: snapshots must not reorder ahead of live
// events. The service's type-filter handles non-topomap messages.
type TopomapProcessor struct {
	service topomap.Service
	topic   string
}

func NewTopomapProcessor(topic string, service topomap.Service) (*TopomapProcessor, error) {
	if service == nil {
		return nil, errors.New("topomap processor: service required")
	}
	if topic == "" {
		return nil, errors.New("topomap processor: topic required")
	}
	return &TopomapProcessor{topic: topic, service: service}, nil
}

// topomapEvent wraps the raw payload; service does the JSON decode.
type topomapEvent struct {
	raw []byte
}

func (p *TopomapProcessor) Parse(raw []byte) (pipeline.Event, error) {
	if len(raw) == 0 {
		return nil, pipeline.Permanent(errors.New("topomap: empty payload"))
	}
	return &topomapEvent{raw: raw}, nil
}

func (p *TopomapProcessor) Ordering() worker.TopicSpec {
	return worker.TopicSpec{
		Topic:       p.topic,
		Mode:        worker.OrderStrict,
		Parallelism: 1,
	}
}

func (p *TopomapProcessor) Process(ctx context.Context, event pipeline.Event) error {
	ev, ok := event.(*topomapEvent)
	if !ok {
		return pipeline.Permanent(fmt.Errorf("topomap processor: unexpected event type %T", event))
	}
	return p.service.Process(ctx, ev.raw)
}
