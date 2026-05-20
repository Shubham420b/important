package delivery

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	gojson "github.com/goccy/go-json"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/state"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
)

// StateDelivery emits the state-flow Kafka side-effects: today, only
// the reboot event when uptime regression is detected. It implements
// state.RebootSink.
type StateDelivery struct {
	producer      *kafka.Producer
	apEventsTopic string
}

// NewStateDelivery validates and constructs.
func NewStateDelivery(producer *kafka.Producer, apEventsTopic string) (*StateDelivery, error) {
	if producer == nil {
		return nil, errors.New("delivery: producer required")
	}
	if apEventsTopic == "" {
		return nil, errors.New("delivery: KAFKA_AP_EVENTS_TOPIC required")
	}
	return &StateDelivery{producer: producer, apEventsTopic: apEventsTopic}, nil
}

// SendReboot publishes a reboot event in the CGW shape
// (method=event, type=pipeline.unit.boot-up).
func (d *StateDelivery) SendReboot(ctx context.Context, p state.RebootEvent) error {
	body, err := encodeRebootEvent(p)
	if err != nil {
		return fmt.Errorf("delivery: encode reboot: %w", err)
	}
	return d.producer.ProduceSync(ctx, &kafka.Message{
		Topic: d.apEventsTopic,
		Key:   []byte(p.DeviceSerial.String()),
		Value: body,
	})
}

// encodeRebootEvent builds the CGW envelope:
//
//	{
//	  "type": "infrastructure_realtime_event_message",
//	  "event_type": "pipeline.unit.boot-up",
//	  "timestamp": <epoch>,
//	  "payload": "<json-encoded inner>"   // STRING, not nested object
//	}
//
// where the inner JSON is:
//
//	{
//	  "method": "event",
//	  "params": {
//	    "serial": "<mac>",
//	    "data": {
//	      "event": [
//	        "<epoch>",                                        // STRING form of the epoch
//	        {
//	          "type": "pipeline.unit.boot-up",
//	          "payload": {
//	            "site_id": <site_venue_id>,
//	            "infra_category_name": "AP" | "Switch",
//	            "reason": "<reason>"
//	          },
//	          "cloud-header": {},
//	          "timestamp": <epoch>
//	        }
//	      ]
//	    }
//	  }
//	}
//
// Downstream consumers in production parse this exact shape; the
// double-encoded `payload` string and the [str(epoch), {...}] tuple
// inside `data.event` are NOT incidental.
func encodeRebootEvent(p state.RebootEvent) ([]byte, error) {
	innerEvent := map[string]any{
		"type": "pipeline.unit.boot-up",
		"payload": map[string]any{
			"site_id":             p.SiteVenueID.Int64(),
			"infra_category_name": p.InfraType,
			"reason":              p.Reason,
		},
		"cloud-header": map[string]any{},
		"timestamp":    p.Timestamp,
	}
	inner := map[string]any{
		"method": "event",
		"params": map[string]any{
			"serial": p.DeviceSerial.String(),
			"data": map[string]any{
				// Format: [str(payload_epoch), {...}] — first slot
				// is a STRING form of the epoch; the structured event
				// is the second.
				"event": []any{
					strconv.FormatInt(p.Timestamp, 10),
					innerEvent,
				},
			},
		},
	}
	innerBytes, err := gojson.Marshal(inner)
	if err != nil {
		return nil, err
	}
	out := map[string]any{
		"type":       "infrastructure_realtime_event_message",
		"event_type": "pipeline.unit.boot-up",
		"timestamp":  p.Timestamp,
		// payload is a JSON-encoded STRING.
		"payload": string(innerBytes),
	}
	return gojson.Marshal(out)
}
