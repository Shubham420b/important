package delivery

import (
	"context"
	"errors"
	"fmt"
	"time"

	gojson "github.com/goccy/go-json"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
)

// WebsocketTopic is the hard-coded Kafka topic for realtime UI
// updates. The topic name is part of the consumer contract.
const WebsocketTopic = "cloud_websocket"

// PushNotificationTopic is the hard-coded FCM publish topic.
const PushNotificationTopic = "cloud_firebase"

// WebsocketDelivery sends realtime "rtp" events for UE connect/
// disconnect, switch loop / state-change, and AP carrier up/down.
//
// The set of event types that emit a websocket payload is FIXED —
// any other event type returns silently without producing. The
// per-event mapping table below enumerates supported variants.
type WebsocketDelivery struct {
	producer *kafka.Producer
}

// NewWebsocketDelivery constructs.
func NewWebsocketDelivery(producer *kafka.Producer) (*WebsocketDelivery, error) {
	if producer == nil {
		return nil, errors.New("delivery: producer required")
	}
	return &WebsocketDelivery{producer: producer}, nil
}

// WebsocketEventDetails carries the per-event fields the encoder
// reads.
type WebsocketEventDetails struct {
	EventType    string
	OrgID        int64
	VenueID      int64
	DeviceSerial string
	MAC          string  // client MAC for UE events; empty otherwise
	SSID         string
	Band         string
	Channel      string
	RSSI         int64
	Vendor       string
	Timestamp    string  // ISO format string
	PayloadJSON  []byte  // raw event payload (used for switch port/state extraction)
}

// WebsocketInfraMeta carries the infra-level fields the common
// envelope embeds.
type WebsocketInfraMeta struct {
	InfraID   int64
	InfraName string
	VenueName string
}

// Send publishes the realtime event to cloud_websocket. Returns nil
// (no error, no produce) when the event_type isn't one of the
// supported variants.
func (d *WebsocketDelivery) Send(ctx context.Context, ev WebsocketEventDetails, meta WebsocketInfraMeta) error {
	body, ok, err := encodeWebsocketEvent(ev, meta)
	if err != nil {
		return fmt.Errorf("delivery: encode websocket event: %w", err)
	}
	if !ok {
		// Unsupported event_type — silent skip.
		return nil
	}
	return d.producer.ProduceSync(ctx, &kafka.Message{
		Topic: WebsocketTopic,
		// No key on cloud_websocket — partitioning is round-robin.
		Value: body,
	})
}

// encodeWebsocketEvent builds the rtp envelope for one event.
// Returns (nil, false, nil) when the event_type isn't supported.
func encodeWebsocketEvent(ev WebsocketEventDetails, meta WebsocketInfraMeta) ([]byte, bool, error) {
	mapping, ok := websocketEventMap[ev.EventType]
	if !ok {
		return nil, false, nil
	}

	// Common data block injected into every variant.
	data := map[string]any{
		"orgId":      ev.OrgID,
		"macAddress": ev.DeviceSerial,
		"venueId":    ev.VenueID,
		"infraId":    meta.InfraID,
		"infraName":  meta.InfraName,
		"venueName":  meta.VenueName,
	}

	// Variant-specific fields.
	for k, v := range mapping.extraFn(ev) {
		data[k] = v
	}

	envelope := map[string]any{
		"id": "rtp",
		"message": map[string]any{
			"category": mapping.category,
			"data": map[string]any{
				"category": mapping.subcategory,
				"data":     data,
			},
		},
	}
	body, err := gojson.Marshal(envelope)
	if err != nil {
		return nil, false, err
	}
	return body, true, nil
}

// websocketEventEntry describes one event-type mapping.
type websocketEventEntry struct {
	category    string
	subcategory string
	extraFn     func(WebsocketEventDetails) map[string]any
}

// extractPayloadField pulls a single key from the event's nested
// payload JSON. Used by the switch-event variants to read port /
// old_state / new_state.
func extractPayloadField(payload []byte, key string) any {
	if len(payload) == 0 {
		return nil
	}
	var m map[string]any
	if err := gojson.Unmarshal(payload, &m); err != nil {
		return nil
	}
	return m[key]
}

// websocketEventMap enumerates the event types that emit a websocket
// payload. Adding a new event-type to the fan-out means adding an
// entry here.
var websocketEventMap = map[string]websocketEventEntry{
	"client.join": {
		category:    "UE_REALTIME_EVENT",
		subcategory: "DEVICE_CONNECT",
		extraFn: func(ev WebsocketEventDetails) map[string]any {
			return map[string]any{
				"channel":      ev.Channel,
				"band":         ev.Band,
				"clientMac":    ev.MAC,
				"ssid":         ev.SSID,
				"clientType":   "wireless",
				"lastStatusAt": ev.Timestamp,
				"rssi":         ev.RSSI,
				"vendor":       ev.Vendor,
			}
		},
	},
	"client.leave": {
		category:    "UE_REALTIME_EVENT",
		subcategory: "DEVICE_DISCONNECT",
		extraFn: func(ev WebsocketEventDetails) map[string]any {
			return map[string]any{
				"clientMac":  ev.MAC,
				"clientType": "wireless",
			}
		},
	},
	"stp.loop-detected": {
		category:    "SWITCH_EVENT",
		subcategory: "LOOP_DETECTED",
		extraFn: func(ev WebsocketEventDetails) map[string]any {
			return map[string]any{
				"port":     extractPayloadField(ev.PayloadJSON, "port"),
				"protocol": "stp",
			}
		},
	},
	"rstp.loop-detected": {
		category:    "SWITCH_EVENT",
		subcategory: "LOOP_DETECTED",
		extraFn: func(ev WebsocketEventDetails) map[string]any {
			return map[string]any{
				"port":     extractPayloadField(ev.PayloadJSON, "port"),
				"protocol": "rstp",
			}
		},
	},
	"stp.loop-cleared": {
		category:    "SWITCH_EVENT",
		subcategory: "LOOP_CLEARED",
		extraFn: func(ev WebsocketEventDetails) map[string]any {
			return map[string]any{
				"port":     extractPayloadField(ev.PayloadJSON, "port"),
				"protocol": "stp",
			}
		},
	},
	"rstp.loop-cleared": {
		category:    "SWITCH_EVENT",
		subcategory: "LOOP_CLEARED",
		extraFn: func(ev WebsocketEventDetails) map[string]any {
			return map[string]any{
				"port":     extractPayloadField(ev.PayloadJSON, "port"),
				"protocol": "rstp",
			}
		},
	},
	"stp.state-change": {
		category:    "SWITCH_EVENT",
		subcategory: "STATE_CHANGE",
		extraFn: func(ev WebsocketEventDetails) map[string]any {
			return map[string]any{
				"port":      extractPayloadField(ev.PayloadJSON, "port"),
				"old_state": extractPayloadField(ev.PayloadJSON, "old_state"),
				"new_state": extractPayloadField(ev.PayloadJSON, "new_state"),
				"protocol":  "stp",
			}
		},
	},
	"rstp.state-change": {
		category:    "SWITCH_EVENT",
		subcategory: "STATE_CHANGE",
		extraFn: func(ev WebsocketEventDetails) map[string]any {
			return map[string]any{
				"port":      extractPayloadField(ev.PayloadJSON, "port"),
				"old_state": extractPayloadField(ev.PayloadJSON, "old_state"),
				"new_state": extractPayloadField(ev.PayloadJSON, "new_state"),
				"protocol":  "rstp",
			}
		},
	},
	"wired.carrier-up": {
		category:    "INFRASTRUCTURE_EVENT",
		subcategory: "CARRIER_UP",
		extraFn: func(ev WebsocketEventDetails) map[string]any {
			return map[string]any{
				"port": extractPayloadField(ev.PayloadJSON, "name"),
			}
		},
	},
	"wired.carrier-down": {
		category:    "INFRASTRUCTURE_EVENT",
		subcategory: "CARRIER_DOWN",
		extraFn: func(ev WebsocketEventDetails) map[string]any {
			return map[string]any{
				"port": extractPayloadField(ev.PayloadJSON, "name"),
			}
		},
	},
}

// PushDelivery sends FCM push notifications to cloud_firebase.
// Mirrors websocket_service.push_notification_payload
// PushDelivery sends FCM-bound push notifications.
//
// Push notifications are gated by the catalog's
// `enable_push_notification` flag — that lookup happens in the
// caller (alerts service or events service); this delivery just
// renders + publishes when the caller decides to send.
type PushDelivery struct {
	producer *kafka.Producer
}

// NewPushDelivery constructs.
func NewPushDelivery(producer *kafka.Producer) (*PushDelivery, error) {
	if producer == nil {
		return nil, errors.New("delivery: producer required")
	}
	return &PushDelivery{producer: producer}, nil
}

// PushPayload is the fully-resolved push notification — the caller
// has already done template substitution on title/description.
// Impact is an int: 0=Minor, 1=Major, 2=Critical.
//
// Timestamp is a time.Time so the encoder can emit the
// "YYYY-MM-DD HH:MM:SS.ffffff+00:00" form. A zero time.Time
// degrades to an empty string.
type PushPayload struct {
	DeviceSerial string
	OrgID        int64
	OrgName      string
	VenueID      int64
	VenueName    string
	InfraID      int64
	InfraName    string
	Title        string
	Description  string
	Impact       int       // 0/1/2 — translates to Minor/Major/Critical at encode time
	Timestamp    time.Time // payload timestamp; encoded as tz-aware string
}

// Send publishes the push to cloud_firebase.
func (d *PushDelivery) Send(ctx context.Context, p PushPayload) error {
	body, err := encodePushPayload(p)
	if err != nil {
		return fmt.Errorf("delivery: encode push payload: %w", err)
	}
	return d.producer.ProduceSync(ctx, &kafka.Message{
		Topic: PushNotificationTopic,
		// No key — partitioning is round-robin.
		Value: body,
	})
}

// encodePushPayload renders the FCM envelope.
//
// The severity field comes from a 3-way map (impact 0/1/2 →
// Minor/Major/Critical). Unknown impact values yield JSON null.
func encodePushPayload(p PushPayload) ([]byte, error) {
	severity := ""
	switch p.Impact {
	case 0:
		severity = "Minor"
	case 1:
		severity = "Major"
	case 2:
		severity = "Critical"
	}

	out := map[string]any{
		"title": p.Title,
		"body":  p.Description,
		"data": map[string]any{
			"category": "infra_overview",
			"payload": map[string]any{
				"org_id":        p.OrgID,
				"category":      "alarm",
				"infra_id":      p.InfraID,
				"org_name":      p.OrgName,
				"severity":      severityOrNil(severity),
				"venue_id":      p.VenueID,
				// Tz-aware datetime: "YYYY-MM-DD HH:MM:SS.ffffff+00:00".
				"timestamp":     formatTzAwareDatetime(p.Timestamp),
				"infra_name":    p.InfraName,
				"venue_name":    p.VenueName,
				"description":   p.Description,
				"display_name":  p.Title,
				"device_serial": p.DeviceSerial,
			},
		},
	}
	return gojson.Marshal(out)
}

// severityOrNil returns interface{}(nil) for unknown impact values
// so the JSON output contains `"severity":null` instead of an
// empty string.
func severityOrNil(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// formatTzAwareDatetime renders a Go time.Time as
//
//	"YYYY-MM-DD HH:MM:SS.ffffff+00:00"
//
// Used by webhook + push payloads where downstream consumers parse
// the string. A zero time.Time renders as "".
func formatTzAwareDatetime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	// Go's "-07:00" zone format produces "+00:00" for UTC.
	return t.UTC().Format("2006-01-02 15:04:05.000000-07:00")
}
