package delivery

import (
	"context"
	"errors"
	"fmt"

	gojson "github.com/goccy/go-json"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/state"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
)

// StateDelivery emits the state-flow Kafka side-effects: today, only
// the reboot event when uptime regression is detected. It implements
// state.RebootSink.
type StateDelivery struct {
	producer         *kafka.Producer
	cloudEventsTopic string
}

// NewStateDelivery validates and constructs.
func NewStateDelivery(producer *kafka.Producer, cloudEventsTopic string) (*StateDelivery, error) {
	if producer == nil {
		return nil, errors.New("delivery: producer required")
	}
	if cloudEventsTopic == "" {
		return nil, errors.New("delivery: KAFKA_CLOUD_EVENTS_TOPIC required")
	}
	return &StateDelivery{producer: producer, cloudEventsTopic: cloudEventsTopic}, nil
}

// SendReboot publishes the pipeline.unit.boot-up event to
// KAFKA_CLOUD_EVENTS_TOPIC. The reboot is pipeline-detected (not
// emitted directly by CGW), so it uses the cloud_event_queue
// envelope rather than the infra_realtime JSON-RPC shape.
func (d *StateDelivery) SendReboot(ctx context.Context, p state.RebootEvent) error {
	body, err := encodeRebootEvent(p)
	if err != nil {
		return fmt.Errorf("delivery: encode reboot: %w", err)
	}
	return d.producer.ProduceSync(ctx, &kafka.Message{
		Topic: d.cloudEventsTopic,
		Key:   []byte(p.DeviceSerial.String()),
		Value: body,
	})
}

// encodeRebootEvent renders the cloud_event_queue envelope:
// {id, message: {category, data: {system, payload}}}.
// `id` left empty (consumers derive identity from serial+ts);
// `category=event` distinguishes from category=alert/alert_ack.
func encodeRebootEvent(p state.RebootEvent) ([]byte, error) {
	innerInner := map[string]any{
		"site_id":             p.SiteVenueID.Int64(),
		"infra_category_name": p.InfraType,
		"reason":              p.Reason,
	}

	payload := map[string]any{
		"payload":        innerInner,
		"timestamp":      p.Timestamp,
		"org_id":         p.OrgID.Int64(),
		"venue_id":       p.VenueID.Int64(),
		"infra_id":       p.InfraID.Int64(),
		"infra_name":     p.InfraName,
		"infra_category": p.InfraCategory,
		"serial":         p.DeviceSerial.String(),
		"type":           "pipeline.unit.boot-up",
	}

	out := map[string]any{
		"id": "",
		"message": map[string]any{
			"category": "event",
			"data": map[string]any{
				"system":  map[string]any{},
				"payload": payload,
			},
		},
	}
	return gojson.Marshal(out)
}
