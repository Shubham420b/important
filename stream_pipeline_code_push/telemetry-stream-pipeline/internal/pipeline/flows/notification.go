package flows

import (
	"context"
	"errors"
	"fmt"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/notification"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/pipeline"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/worker"
)

// NotificationProcessor is the pipeline.Processor for the
// notification consumer. Unlike the connection / state processors,
// the notification flow does its own per-topic normalization in the
// service layer, so Parse just hands the raw bytes through to
// Process.
//
// The processor is registered for THREE topics simultaneously
// (device_event_queue, cloud_event_queue, infra_realtime). Each
// instance carries the topic name so service.Process can pick the
// right normalizer.
type NotificationProcessor struct {
	service *notification.Service
	topic   string
}

// NewNotificationProcessor constructs the processor for the given
// inbound topic.
func NewNotificationProcessor(topic string, service *notification.Service) (*NotificationProcessor, error) {
	if service == nil {
		return nil, errors.New("notification processor: service required")
	}
	if topic == "" {
		return nil, errors.New("notification processor: topic required")
	}
	return &NotificationProcessor{topic: topic, service: service}, nil
}

// notificationEvent is what Parse produces — the raw bytes wrapped so
// Process knows which topic the message came from. Carrying topic on
// the event lets the same processor handle multiple subscriptions.
type notificationEvent struct {
	topic string
	raw   []byte
}

// Parse implements pipeline.Processor. We don't decode JSON here —
// the service does its own permissive map-decode after picking the
// per-topic normalizer.
//
// We DO validate that the raw payload is non-empty, since an empty
// message body is unrecoverable (Permanent error → DLQ).
func (p *NotificationProcessor) Parse(raw []byte) (pipeline.Event, error) {
	if len(raw) == 0 {
		return nil, pipeline.Permanent(errors.New("notification: empty payload"))
	}
	return &notificationEvent{topic: p.topic, raw: raw}, nil
}

// Ordering implements pipeline.Processor. The notification flow uses
// strict-per-partition ordering so messages from the same device
// are processed in order.
func (p *NotificationProcessor) Ordering() worker.TopicSpec {
	return worker.TopicSpec{
		Topic:       p.topic,
		Mode:        worker.OrderStrict,
		Parallelism: 1,
	}
}

// Process implements pipeline.Processor. Type-asserts and delegates
// to the notification service.
func (p *NotificationProcessor) Process(ctx context.Context, event pipeline.Event) error {
	ev, ok := event.(*notificationEvent)
	if !ok {
		return pipeline.Permanent(fmt.Errorf("notification processor: unexpected event type %T", event))
	}
	return p.service.Process(ctx, ev.topic, ev.raw)
}
