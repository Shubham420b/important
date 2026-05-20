package delivery

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	gojson "github.com/goccy/go-json"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/topomap"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
)

// TopomapDelivery publishes client.{join,leave}.pipeline and
// switch.{join,leave}.pipeline records on cloud_event_queue. Producer
// key is org_id.
type TopomapDelivery struct {
	producer *kafka.Producer
	topic    string
}

func NewTopomapDelivery(producer *kafka.Producer, topic string) (*TopomapDelivery, error) {
	if producer == nil {
		return nil, errors.New("delivery: producer required")
	}
	if topic == "" {
		return nil, errors.New("delivery: KAFKA_CLOUD_EVENTS_TOPIC required")
	}
	return &TopomapDelivery{producer: producer, topic: topic}, nil
}

func (d *TopomapDelivery) PublishClientJoin(ctx context.Context, e topomap.ClientEvent) error {
	body, err := encodeClientEvent(e, "client.join.pipeline")
	if err != nil {
		return fmt.Errorf("delivery: encode topomap client join: %w", err)
	}
	return d.producer.ProduceSync(ctx, &kafka.Message{
		Topic: d.topic,
		Key:   []byte(strconv.FormatInt(e.OrgID, 10)),
		Value: body,
	})
}

func (d *TopomapDelivery) PublishClientLeave(ctx context.Context, e topomap.ClientEvent) error {
	body, err := encodeClientEvent(e, "client.leave.pipeline")
	if err != nil {
		return fmt.Errorf("delivery: encode topomap client leave: %w", err)
	}
	return d.producer.ProduceSync(ctx, &kafka.Message{
		Topic: d.topic,
		Key:   []byte(strconv.FormatInt(e.OrgID, 10)),
		Value: body,
	})
}

// PublishSwitchJoin wraps the store-produced JSON payload in the
// cloud_event_queue envelope.
func (d *TopomapDelivery) PublishSwitchJoin(ctx context.Context, orgID int64, payload string) error {
	body, err := encodeSwitchBundle(orgID, payload, "switch.join.pipeline")
	if err != nil {
		return fmt.Errorf("delivery: encode topomap switch join: %w", err)
	}
	return d.producer.ProduceSync(ctx, &kafka.Message{
		Topic: d.topic,
		Key:   []byte(strconv.FormatInt(orgID, 10)),
		Value: body,
	})
}

func (d *TopomapDelivery) PublishSwitchLeave(ctx context.Context, orgID int64, payload string) error {
	body, err := encodeSwitchBundle(orgID, payload, "switch.leave.pipeline")
	if err != nil {
		return fmt.Errorf("delivery: encode topomap switch leave: %w", err)
	}
	return d.producer.ProduceSync(ctx, &kafka.Message{
		Topic: d.topic,
		Key:   []byte(strconv.FormatInt(orgID, 10)),
		Value: body,
	})
}

// encodeClientEvent renders the cloud_event_queue envelope shape:
// {id, message:{category, alert_code, data:{system, payload}}}.
func encodeClientEvent(e topomap.ClientEvent, eventType string) ([]byte, error) {
	payload := map[string]any{
		"type":          eventType,
		"timestamp":     e.Timestamp.UTC().Format("2006-01-02T15:04:05.000000Z"),
		"org_id":        e.OrgID,
		"venue_id":      e.VenueID,
		"infra_id":      e.InfraID,
		"device_serial": e.DeviceSerial,
		"mac":           e.MAC,
		"client_type":   e.ClientType,
		"ssid":          e.SSID,
		"band":          e.Band,
		"channel":       e.Channel,
		"port":          e.Port,
		"vendor":        e.Vendor,
		"infra_name":    e.InfraName,
	}
	if e.RSSI != nil {
		payload["rssi"] = *e.RSSI
	}
	if e.Vlan != nil {
		payload["vlan_id"] = *e.Vlan
	}
	if e.ClientName != "" {
		payload["client_name"] = e.ClientName
	}
	out := map[string]any{
		"id": "",
		"message": map[string]any{
			"category":   "client_event",
			"alert_code": eventType,
			"data": map[string]any{
				"system":  map[string]any{},
				"payload": payload,
			},
		},
	}
	return gojson.Marshal(out)
}

// encodeSwitchBundle wraps the pre-serialized JSON payload (from
// jsonb_agg → text) in the cloud_event_queue envelope without
// re-marshalling. Empty payload → JSON null.
func encodeSwitchBundle(orgID int64, payload string, eventType string) ([]byte, error) {
	var raw gojson.RawMessage = []byte(payload)
	if len(raw) == 0 {
		raw = []byte("null")
	}
	out := map[string]any{
		"id": "",
		"message": map[string]any{
			"category":   "switch_event",
			"alert_code": eventType,
			"data": map[string]any{
				"system":  map[string]any{},
				"payload": map[string]any{
					"type":     eventType,
					"org_id":   orgID,
					"clients":  raw,
				},
			},
		},
	}
	return gojson.Marshal(out)
}
