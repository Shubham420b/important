package delivery

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	gojson "github.com/goccy/go-json"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/webhook"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
)

// WebhookPublisher implements webhook.Publisher. Wraps the inner
// webhook_json in the standard envelope:
//
//	{ "id": "unknown",
//	  "message": {
//	    "category": "send-webhook",          // WEBHOOK_PAYLOAD_CATEGORY
//	    "data": {
//	      "org_id":       <int>,
//	      "msp_id":       <int>,
//	      "webhook_json": <inner>,           // raw nested object
//	      "event_type":   "<string>"
//	    }
//	  }
//	}
//
// Key on the Kafka message is `msp_id` as a UTF-8 byte string and
// is used as the partition key by downstream consumers.
type WebhookPublisher struct {
	producer *kafka.Producer
	topic    string
}

// NewWebhookPublisher validates and constructs.
func NewWebhookPublisher(producer *kafka.Producer, topic string) (*WebhookPublisher, error) {
	if producer == nil {
		return nil, errors.New("delivery: producer required")
	}
	if topic == "" {
		return nil, errors.New("delivery: WEBHOOK_TOPIC required")
	}
	return &WebhookPublisher{producer: producer, topic: topic}, nil
}

// Publish encodes and ProduceSync's the envelope.
func (p *WebhookPublisher) Publish(ctx context.Context, env webhook.Envelope) error {
	body, err := encodeWebhookEnvelope(env)
	if err != nil {
		return fmt.Errorf("delivery: encode webhook envelope: %w", err)
	}
	return p.producer.ProduceSync(ctx, &kafka.Message{
		Topic: p.topic,
		Key:   []byte(strconv.FormatInt(env.MspID, 10)),
		Value: body,
	})
}

// encodeWebhookEnvelope renders the envelope. The webhook_json field
// is embedded raw (not re-encoded as a string) so jq can walk into
// data.webhook_json.payload.* directly.
//
// The outer structure is hand-rendered to keep the field order:
//
//	id, message{category, data{org_id, msp_id, webhook_json, event_type}}
//
// goccy/go-json with map[string]any randomizes key order; using a
// struct guarantees deterministic encoding.
func encodeWebhookEnvelope(env webhook.Envelope) ([]byte, error) {
	if !gojson.Valid(env.WebhookJSON) {
		// Defensive: every caller should hand us valid JSON, but a
		// future bug shouldn't poison the Kafka topic with malformed
		// payloads.
		return nil, errors.New("delivery: webhook_json is not valid JSON")
	}
	type data struct {
		OrgID       int64           `json:"org_id"`
		MspID       int64           `json:"msp_id"`
		WebhookJSON gojson.RawMessage `json:"webhook_json"`
		EventType   string          `json:"event_type"`
	}
	type message struct {
		Category string `json:"category"`
		Data     data   `json:"data"`
	}
	type envelope struct {
		ID      string  `json:"id"`
		Message message `json:"message"`
	}
	return gojson.Marshal(envelope{
		ID: "unknown",
		Message: message{
			Category: "send-webhook",
			Data: data{
				OrgID:       env.OrgID,
				MspID:       env.MspID,
				WebhookJSON: gojson.RawMessage(env.WebhookJSON),
				EventType:   env.EventType,
			},
		},
	})
}
