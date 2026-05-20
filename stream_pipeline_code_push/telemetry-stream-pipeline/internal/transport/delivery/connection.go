// Package delivery produces outbound Kafka messages on behalf of
// each domain flow. Every method here serializes a typed payload to
// JSON in the shape downstream consumers expect, then hands it to
// the kafka.Producer. No HTTP calls, no websocket calls — the heavy
// fan-out lives in dedicated downstream services.
package delivery

import (
	"context"
	"errors"
	"fmt"

	gojson "github.com/goccy/go-json"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/connection"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
)

// ConnectionDelivery implements connection.Delivery using a shared
// Kafka producer and the configured topic names.
type ConnectionDelivery struct {
	producer         *kafka.Producer
	infraTopic       string
	cloudEventsTopic string
	infraCategory    string // INFRA_PAYLOAD_CATEGORY env var (e.g. "status-infrastructure")
}

// ConnectionDeliveryConfig bundles the construction args.
//
// CloudEventsTopic is where pipeline-raised alerts (e.g. the
// `pipeline.{ap|switch}.{up|down}` connection status alert) land.
// The infra_realtime topic is reserved for events arriving directly
// from CGW; everything the pipeline raises itself uses the
// cloud_event_queue envelope shape and topic.
type ConnectionDeliveryConfig struct {
	Producer         *kafka.Producer
	InfraTopic       string // INFRA_PAYLOAD_TOPIC
	CloudEventsTopic string // KAFKA_CLOUD_EVENTS_TOPIC
	InfraCategory    string // INFRA_PAYLOAD_CATEGORY
}

// NewConnectionDelivery validates and returns a ConnectionDelivery.
// All topic names are required — empty strings produce an error so a
// misconfigured deployment fails to start rather than silently
// dropping messages.
func NewConnectionDelivery(cfg ConnectionDeliveryConfig) (*ConnectionDelivery, error) {
	if cfg.Producer == nil {
		return nil, errors.New("delivery: producer required")
	}
	if cfg.InfraTopic == "" {
		return nil, errors.New("delivery: INFRA_PAYLOAD_TOPIC required")
	}
	if cfg.CloudEventsTopic == "" {
		return nil, errors.New("delivery: KAFKA_CLOUD_EVENTS_TOPIC required")
	}
	return &ConnectionDelivery{
		producer:         cfg.Producer,
		infraTopic:       cfg.InfraTopic,
		cloudEventsTopic: cfg.CloudEventsTopic,
		infraCategory:    cfg.InfraCategory,
	}, nil
}

// SendInfraPayload publishes to INFRA_PAYLOAD_TOPIC. The JSON shape
// mirrors connection_service.process_payload's payload_to_send dict.
// Producer key is the device serial so downstream consumers retain
// per-device ordering.
func (d *ConnectionDelivery) SendInfraPayload(ctx context.Context, p connection.InfraPayload) error {
	body, err := encodeInfraPayload(p, d.infraCategory)
	if err != nil {
		return fmt.Errorf("delivery: encode infra payload: %w", err)
	}
	return d.producer.ProduceSync(ctx, &kafka.Message{
		Topic: d.infraTopic,
		Key:   []byte(p.DeviceSerial.String()),
		Value: body,
	})
}

// SendAPEvent publishes the pipeline-raised connection-status alert
// to KAFKA_CLOUD_EVENTS_TOPIC. The cloud_event_queue envelope shape
// is used (see encodeAPEvent doc-comment for the exact form); the
// infra_realtime topic is reserved for events sourced directly from
// CGW and is not appropriate for messages the pipeline emits itself.
//
// Note: SendInfraPayload (the other connection-flow producer) is
// unchanged — it still targets INFRA_PAYLOAD_TOPIC with its existing
// envelope. Only the alert-raising path moves to cloud_event_queue.
func (d *ConnectionDelivery) SendAPEvent(ctx context.Context, p connection.APEvent) error {
	body, err := encodeAPEvent(p)
	if err != nil {
		return fmt.Errorf("delivery: encode ap event: %w", err)
	}
	return d.producer.ProduceSync(ctx, &kafka.Message{
		Topic: d.cloudEventsTopic,
		Key:   []byte(p.DeviceSerial.String()),
		Value: body,
	})
}

// encodeInfraPayload serializes the InfraPayload struct into the
// nested JSON shape downstream consumers expect. Empty/zero fields
// are still emitted so downstream parsers see a consistent layout
// regardless of whether the device reported every field.
func encodeInfraPayload(p connection.InfraPayload, category string) ([]byte, error) {
	cause := map[string]any{}
	if p.CauseDetail != "" {
		cause["cause"] = p.CauseDetail
	}
	// oldStatus is JSON null on first-ever message (no prior cached
	// status) — matching Python's payload_to_send.oldStatus = None.
	// Downstream consumers depend on this null vs string distinction.
	var oldStatus any
	if p.OldStatus != "" {
		oldStatus = string(p.OldStatus)
	}
	out := map[string]any{
		"id": "unknown",
		"message": map[string]any{
			"category":          category,
			"isStatusChanged":   p.IsStatusChanged,
			"reported_firmware": p.ReportedFirmware,
			"tip_infra_model":   p.TipInfraModel,
			"data": map[string]any{
				"serialNumber":     p.DeviceSerial.String(),
				"oldStatus":        oldStatus,
				"newStatus":        string(p.NewStatus),
				"infraItemId":      p.InfraID.Int64(),
				"orgId":            p.OrgID.Int64(),
				"venueId":          p.VenueID.Int64(),
				"infraName":        p.InfraName,
				"infraType":        p.InfraType,
				// "+00:00" UTC suffix is required: downstream parsers
				// rely on the trailing tz designator.
				"payloadTimestamp": p.PayloadTimestamp.UTC().Format("2006-01-02 15:04:05.000000-07:00"),
				"payload_epoch":    p.PayloadEpoch,
				"details":          cause,
			},
		},
	}
	if p.RebootReason != "" {
		out["message"].(map[string]any)["reboot_reason"] = p.RebootReason
	}
	return gojson.Marshal(out)
}

// encodeAPEvent renders the cloud_event_queue envelope:
// {id, message: {category, alert_code, data: {system, payload}}}.
// `id` is left empty — consumers derive identity from serial+ts.
func encodeAPEvent(p connection.APEvent) ([]byte, error) {
	eventType := fmt.Sprintf("pipeline.%s.%s", p.InfraTypeLower, statusVerb(p.NewStatus))

	innerInner := map[string]any{
		"infra_id":            p.InfraID.Int64(),
		"infra_category_name": p.InfraTypeTitle,
		"infra_name":          p.InfraName,
	}
	if p.CauseDetail != "" {
		innerInner["cause"] = p.CauseDetail
	}

	payload := map[string]any{
		"payload":        innerInner,
		"impact":         p.Impact,
		"description":    p.Description,
		"timestamp":      p.Timestamp,
		"alert_type":     "N0",
		"org_id":         p.OrgID.Int64(),
		"alert_id":       p.AlertID.Int64(),
		"infra_id":       p.InfraID.Int64(),
		"venue_id":       p.VenueID.Int64(),
		"infra_name":     p.InfraName,
		"infra_category": p.InfraTypeLower,
		"serial":         p.DeviceSerial.String(),
		"display_name":   p.DisplayName,
		"type":           eventType,
	}

	out := map[string]any{
		"id": "",
		"message": map[string]any{
			"category":   p.Category,
			"alert_code": p.AlertCode,
			"data": map[string]any{
				"system":  map[string]any{},
				"payload": payload,
			},
		},
	}
	return gojson.Marshal(out)
}

func statusVerb(s connection.Status) string {
	if s == connection.StatusConnected {
		return "up"
	}
	return "down"
}
