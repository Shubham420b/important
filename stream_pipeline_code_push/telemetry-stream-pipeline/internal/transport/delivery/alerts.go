package delivery

import (
	"context"
	"errors"
	"fmt"

	gojson "github.com/goccy/go-json"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/alerts"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
)

// AlertsNotifier produces webhook payloads to the WEBHOOK_TOPIC
// Kafka stream. Downstream services consume that topic and execute
// the actual HTTP delivery / push notification fan-out — keeping
// the hot path off any synchronous network I/O.
type AlertsNotifier struct {
	producer     *kafka.Producer
	webhookTopic string
}

// NewAlertsNotifier validates and constructs.
func NewAlertsNotifier(producer *kafka.Producer, webhookTopic string) (*AlertsNotifier, error) {
	if producer == nil {
		return nil, errors.New("delivery: producer required")
	}
	if webhookTopic == "" {
		return nil, errors.New("delivery: WEBHOOK_TOPIC required")
	}
	return &AlertsNotifier{producer: producer, webhookTopic: webhookTopic}, nil
}

// NotifyAlert wraps the alert in the webhook envelope
// (id="unknown", message.category="send-webhook", message.data.{...})
// and publishes to WEBHOOK_TOPIC.
func (n *AlertsNotifier) NotifyAlert(ctx context.Context, in alerts.Notification) error {
	if n == nil || n.producer == nil {
		return nil
	}
	body, err := encodeAlertWebhook(in)
	if err != nil {
		return fmt.Errorf("delivery: encode alert: %w", err)
	}
	return n.producer.ProduceSync(ctx, &kafka.Message{
		Topic: n.webhookTopic,
		Key:   []byte(fmt.Sprintf("%d", in.Alert.InfraID.Int64())),
		Value: body,
	})
}

func encodeAlertWebhook(in alerts.Notification) ([]byte, error) {
	status := "active"
	if in.Alert.Action == alerts.ActionAck {
		status = "inactive"
	}
	// Alert timestamp format is "YYYY-MM-DD HH:MM:SS.ffffff+00:00"
	// — microsecond precision with a tz suffix. Downstream consumers
	// parse this string directly, so the format must stay stable.
	const tzAwareDatetimeFmt = "2006-01-02 15:04:05.000000-07:00"
	tsString := in.Alert.Timestamp.UTC().Format(tzAwareDatetimeFmt)
	webhookJSON := map[string]any{
		"type":      "alarm",
		"timestamp": tsString,
		"payload": map[string]any{
			"org": map[string]any{
				"id":   in.Alert.OrgID.Int64(),
				"name": in.OrgName,
			},
			"venue": map[string]any{
				"id":   in.VenueID.Int64(),
				"name": in.VenueName,
			},
			"infra": infraField(in),
			// alarm_id is the alerts table primary key (NOT the infra
			// id). The alerts service populates Alert.AlertID from
			// the value returned by Raise / Acknowledge.
			"alarm_id":     in.Alert.AlertID,
			"display_name": in.Alert.DisplayName,
			"description":  in.Alert.Description,
			"severity":     in.Alert.Severity.String(),
			"status":       status,
		},
	}
	envelope := map[string]any{
		"id": "unknown",
		"message": map[string]any{
			"category": "send-webhook",
			"data": map[string]any{
				"org_id":       in.Alert.OrgID.Int64(),
				"webhook_json": webhookJSON,
				"event_type":   "alarm",
			},
		},
	}
	return gojson.Marshal(envelope)
}

// infraField mirrors Python state_service.py _build_webhook_payload_structure
// (lines 1528-1544): id/name/type are always included when the infra
// is provided; mac and model are conditional on the value being set.
// Building a fresh map keeps unset fields out of the JSON payload.
func infraField(in alerts.Notification) map[string]any {
	m := map[string]any{
		"id":   in.Alert.InfraID.Int64(),
		"name": in.InfraName,
		"type": lower(in.InfraType),
	}
	if in.InfraMAC != "" {
		m["mac"] = in.InfraMAC
	}
	if in.InfraModel != "" {
		m["model"] = in.InfraModel
	}
	return m
}

func lower(s string) string {
	out := make([]byte, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 32
		}
		out[i] = c
	}
	return string(out)
}
