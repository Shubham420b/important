package connection

import (
	"context"
	"time"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// Delivery is the outbound side-effect contract. The connection
// service produces two messages on every non-stale, non-cloud-mark
// event:
//
//   - InfraPayload: always (non-stale, non-cloud-mark).
//   - APEvent: only when status changed.
//
// The transport implementation in transport/delivery/ wraps a Kafka
// producer and serializes the payload to JSON. Splitting the
// interface lets the orchestrator stay free of any transport detail
// (compression, serializer, broker config).
type Delivery interface {
	SendInfraPayload(ctx context.Context, p InfraPayload) error
	SendAPEvent(ctx context.Context, p APEvent) error
}

// InfraPayload is the message published to INFRA_PAYLOAD_TOPIC.
// Fields use the JSON snake/camel scheme the downstream consumers
// expect.
type InfraPayload struct {
	DeviceSerial      shared.MAC
	OldStatus         Status
	NewStatus         Status
	InfraID           shared.InfraID
	OrgID             shared.OrgID
	VenueID           shared.VenueID
	InfraName         string
	InfraType         string // "AP" | "Switch"
	PayloadTimestamp  time.Time
	PayloadEpoch      int64
	IsStatusChanged   bool
	ReportedFirmware  string
	TipInfraModel     string
	RebootReason      string
	Category          string // INFRA_PAYLOAD_CATEGORY env var, supplied by transport
	CauseDetail       string // populated only for cloud_disconnection cause-of-disconnect note
}

// APEvent is the message published to KAFKA_AP_EVENTS_TOPIC after a
// status change. Downstream consumers (notifications, alerting)
// inspect this to fan out webhooks + websocket pushes.
type APEvent struct {
	DeviceSerial    shared.MAC
	Timestamp       int64 // payload_epoch
	NewStatus       Status
	InfraID         shared.InfraID
	OrgID           shared.OrgID
	VenueID         shared.VenueID
	InfraName       string
	InfraTypeLower  string // "ap" | "switch"
	InfraTypeTitle  string // "AP" | "Switch"
	Description     string
	DisplayName     string
	Impact          string // "low" | "medium"
	Category        string // "alert" | "alert_ack"
	AlertCode       string // "alr_1" for connection events
	AlertID         shared.InfraID
	CauseDetail     string
}
