// Package client owns the UE (user-equipment) event-processing
// pipeline used by the notification + topology flows.
//
// Public surface:
//
//	Service.BuildBaseEventDetails(...)   — for client.{join,leave,migrate,key-mismatch,hostapd-radius}
//	Service.BuildAAADetails(...)         — RADIUS attribute decoding
//	Service.BuildBanEventDetails(...)    — for shasta.client.{banned,unbanned}
//	Service.PopulateClientLeaveData(...) — backfill ssid/band/channel from last-seen
//	Service.ValidateEvent(...)           — apply the roaming/reconnect/duplicate state machine
//	Service.ProcessIPMapping(...)        — emit pipeline.client.ip_change webhook on IP change
//
// The service does NOT execute the SQL itself — query construction is
// the responsibility of the events flow (which owns the timeline
// INSERT and realtime UPSERT). The SQL lives in
// infra/db/store/client.go.
package client

import (
	"time"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// UserDeviceStatus mirrors the userdevice_status column values written
// to userdevice_events / device_realtime_clients_new. Values are
// stored as bare strings.
type UserDeviceStatus string

const (
	StatusConnected    UserDeviceStatus = "connected"
	StatusDisconnected UserDeviceStatus = "disconnected"
	StatusRejected     UserDeviceStatus = "rejected"
	StatusBanned       UserDeviceStatus = "banned"
	StatusUnbanned     UserDeviceStatus = "unbanned"
)

// EventType mirrors the event_type column. The pipeline rewrites
// some inbound types into pipeline-internal ones (e.g. client.migrate
// becomes client.roaming.pipeline at validate time); the constants
// below cover both inbound + rewritten variants.
type EventType string

const (
	EventClientJoin           EventType = "client.join"
	EventClientLeave          EventType = "client.leave"
	EventClientMigrate        EventType = "client.migrate"
	EventClientKeyMismatch    EventType = "client.key-mismatch"
	EventClientHostapdRadius  EventType = "client.hostapd-radius"
	EventClientReconnect      EventType = "client.reconnect.pipeline"
	EventClientRoaming        EventType = "client.roaming.pipeline"
	EventClientBanned         EventType = "client.banned.pipeline"
	EventClientUnbanned       EventType = "client.unbanned.pipeline"
	EventShastaClientBanned   EventType = "shasta.client.banned"
	EventShastaClientUnbanned EventType = "shasta.client.unbanned"
	EventClientIPChange       EventType = "pipeline.client.ip_change"
)

// SkipValidationEvents is the set of event types that bypass
// ValidateEvent entirely — banned/unbanned events go straight to
// the timeline insert.
var SkipValidationEvents = map[EventType]struct{}{
	EventClientBanned:   {},
	EventClientUnbanned: {},
}

// SkipRealtimeEvents — events that don't update the realtime table.
// The timeline INSERT still runs.
var SkipRealtimeEvents = map[EventType]struct{}{
	EventClientKeyMismatch:   {},
	EventClientHostapdRadius: {},
}

// Connection type values used for the client_type column.
const (
	ClientTypeWireless = "wireless"
	ClientTypeWired    = "wired"
)

// EventDetails is the in-flight bag of fields the events flow
// assembles for one UE message. Field names use snake_case via
// struct tags only where the SQL column or downstream consumer
// expects that form — most fields stay Go-idiomatic CamelCase.
//
// Pointer types are used for fields that distinguish "absent" from
// "zero"; pgx maps nil pointers to NULL on INSERT.
type EventDetails struct {
	// Identity
	OrgID        shared.OrgID
	VenueID      shared.VenueID
	InfraID      shared.InfraID
	DeviceSerial shared.MAC
	MAC          shared.MAC // client MAC (no separators internally; ColonForm() at SQL bind time for ban events)

	// Timing
	Timestamp time.Time

	// State
	UserDeviceStatus UserDeviceStatus
	EventType        EventType
	ClientType       string // ClientTypeWireless / ClientTypeWired
	IsStale          bool

	// IsFirstTimeClient is set by ValidateEvent when no prior realtime
	// row exists for this client + org. The topology flow uses this
	// to fire an extra "client connected" webhook (Python
	// topology.py:416-446).
	IsFirstTimeClient bool

	// Wireless
	SSID         string
	Band         string
	Channel      string
	RSSI         *int64
	ChannelWidth string
	ConnectedTime int64
	NetworkID    *int64 // nullable; from cloud-id

	// AAA
	AAAServer     string
	AAAPort       *int64
	AAARTT        *int64
	AAAUsername   string
	AAAReplyMsg   string
	AAAAttributes []byte // JSON-encoded list (nil when no attrs)
	AAAVlanID     string

	// Network
	VLAN           []string // single-element from inner_payload.vlan_id; empty for ban events
	IPv4Addresses []string
	IPv6Addresses []string

	// Vendor / metadata
	Vendor       string
	Impact       string // catalog Impact label (Minor/Major/Critical)
	Payload      []byte // arbitrary JSON; empty when no extras
	MpskMetadata []byte // JSON of {pan_id?, psk_id?}

	// Optional pan/psk (nullable; populated only when present in inner_payload)
	PanID *int64
	PskID *int64

	// Switch wired (set by topology flow only)
	Port     string
	Switches []byte // JSONB; switch-event payload — nil when wireless
}

// BaseEventInputs bundles the arguments BuildBaseEventDetails takes.
// Lifted here so callers don't have to spread arguments at the call
// site.
type BaseEventInputs struct {
	// `payload` (outer) and `inner_payload` from the source message.
	// We keep them as decoded fields rather than re-passing the JSON
	// blobs; the parser layer extracts these.
	DeviceSerial shared.MAC
	ClientMAC    shared.MAC
	ConnType     string  // "wireless" | "wired"
	SSID         string
	Band         string
	OuterBand    string  // band from outer envelope; gates leave-data band backfill
	Channel      string
	RSSI         *int64
	CloudID      string  // cloud-id field; parsed to network_id int when non-empty
	Vendor       string  // OUI lookup result (caller does the lookup)
	ChannelWidth string  // chwidth
	ConnectedTime int64
	IPAddress    string  // singular; wraps to []string{ip}
	VLANID       string  // single value; wraps to []string{vlan_id}
	PanID        *int64
	PskID        *int64
	DisconnectReason string // becomes payload JSON {"disconnect_reason": ...}
	SubType      string  // for client.hostapd-radius — replaces event_type

	// Wired-only fields. PortName is port_params.port_name; VlanIDInt
	// is port_params.vlan_id parsed as int (kept separate from the
	// generic VLANID string because wired payloads use this directly
	// in the switches JSON). Both empty for wireless / non-topology
	// inputs.
	PortName  string
	VlanIDInt *int64

	// For client.migrate, the `source_payload` carrying the prior
	// AP's data the rewrite payload references. Empty for non-migrate.
	SourcePayload *MigrateSourcePayload
}

// MigrateSourcePayload represents the source_payload object the
// topology consumer attaches to client.migrate events. All fields
// can be empty.
type MigrateSourcePayload struct {
	OldInfraID    shared.InfraID
	OldBand       string
	OldChannel    string
	OldRSSI       *int64
	OldSSID       string
	OldAAAServer  string
	OldAAAPort    *int64
	OldAAARTT     *int64
	OldAAAUsername string
	OldAAAReplyMsg string
	OldVlanID     string
}

// AAADetails is the bundle BuildAAADetails returns. The events flow
// merges this into the EventDetails before validation.
type AAADetails struct {
	AAAServer     string
	AAAPort       *int64
	AAARTT        *int64
	AAAUsername   string
	AAAReplyMsg   string
	AAAAttributes []byte
	AAAVlanID     string
}

// userDeviceStatusFor maps event types to their userdevice_status.
// Unknown event types collapse to "rejected", which downstream
// consumers treat as "this client tried to do something the AP did
// not permit".
func userDeviceStatusFor(eventType EventType) UserDeviceStatus {
	switch eventType {
	case EventClientJoin, EventClientMigrate:
		return StatusConnected
	case EventClientLeave:
		return StatusDisconnected
	default:
		return StatusRejected
	}
}
