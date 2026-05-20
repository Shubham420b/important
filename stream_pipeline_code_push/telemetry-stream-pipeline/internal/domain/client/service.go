package client

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	gojson "github.com/goccy/go-json"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/client/radius"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// VendorLookup is the contract domain/vendor implements. Re-declared
// here to keep the import surface narrow — the radius package and the
// vendor OUI table are independent concerns.
type VendorLookup interface {
	Lookup(mac shared.MAC) string
}

// Store is the persistence contract — implemented in
// infra/db/store/client.go. The events flow uses these methods as
// part of its UE-event pipeline; the client domain only owns the
// in-memory transformations.
//
// GetClientLastRecordedStats uses a two-tier fallback (realtime row
// first, then last client.join in userdevice_events).
type Store interface {
	GetClientLastStatistics(ctx context.Context, mac shared.MAC, orgID shared.OrgID) (LastStatistics, bool, error)
	GetClientLastRecordedStats(ctx context.Context, mac shared.MAC, orgID shared.OrgID) (LastRecordedStats, bool, error)
	GetLastClientIPv4(ctx context.Context, identity string, orgID shared.OrgID) ([]string, error)
}

// LastStatistics is the row read from the realtime table during
// ValidateEvent. The 18 fields match the SELECT column list in the
// store's GetClientLastStatistics query.
type LastStatistics struct {
	Timestamp        string // ISO format; compared as a string, not parsed
	DeviceSerial     shared.MAC
	UserDeviceStatus string
	SSID             string
	EventType        string
	InfraID          shared.InfraID
	Band             string
	Channel          string
	RSSI             *int64
	AAAServer        string
	AAAPort          *int64
	AAARTT           *int64
	AAAUsername      string
	AAAReplyMsg      string
	VlanID           *int64
	IPv4Addresses    []string
	IPv6Addresses    []string
	IsStale          bool
}

// LastRecordedStats is the trimmed subset PopulateClientLeaveData
// reads to backfill ssid/band/channel on a client.leave event.
type LastRecordedStats struct {
	SSID    string
	Band    string
	Channel string
}

// Service exposes the public surface enumerated in model.go.
type Service struct {
	store      Store
	vendor     VendorLookup
	radiusDict *radius.Dictionary
}

// NewService validates and wires.
func NewService(store Store, vendor VendorLookup) (*Service, error) {
	if store == nil {
		return nil, errors.New("client: store required")
	}
	if vendor == nil {
		return nil, errors.New("client: vendor lookup required")
	}
	dict, err := radius.LoadDefault()
	if err != nil {
		// We tolerate dictionary load failures — RADIUS attribute
		// decoding falls back to "Unknown (id)" labels and the
		// pipeline still publishes clients. Logging is the caller's
		// job; we return the partially-loaded dict for debug visibility.
		// Even on error LoadDefault returns a usable (empty) dict.
		dict, _ = radius.LoadDefault()
	}
	return &Service{store: store, vendor: vendor, radiusDict: dict}, nil
}

// BuildBaseEventDetails returns the EventDetails ready for AAA
// enrichment + validation.
func (s *Service) BuildBaseEventDetails(in BaseEventInputs, eventType EventType, impact string) EventDetails {
	connType := in.ConnType
	if connType == "" {
		connType = ClientTypeWireless
	}

	// mpsk_metadata is a JSON map of {pan_id, psk_id} when either is
	// present, else an empty object. The empty object is still
	// emitted (not nil) so the column is always populated.
	mpskMeta := map[string]any{}
	if in.PanID != nil {
		mpskMeta["pan_id"] = *in.PanID
	}
	if in.PskID != nil {
		mpskMeta["psk_id"] = *in.PskID
	}
	mpskBytes, _ := gojson.Marshal(mpskMeta)

	ev := EventDetails{
		Vendor:           s.vendor.Lookup(in.ClientMAC),
		UserDeviceStatus: userDeviceStatusFor(eventType),
		DeviceSerial:     in.DeviceSerial,
		MAC:              in.ClientMAC,
		ClientType:       connType,
		Impact:           impact,
		MpskMetadata:     mpskBytes,
		PanID:            in.PanID,
		PskID:            in.PskID,
		SSID:             in.SSID,
		Band:             in.Band,
		Channel:          in.Channel,
		RSSI:             in.RSSI,
		ChannelWidth:     in.ChannelWidth,
		ConnectedTime:    in.ConnectedTime,
	}

	// network_id derives from cloud-id: int(cloud-id) if non-empty,
	// else nil.
	if in.CloudID != "" {
		if v, err := strconv.ParseInt(in.CloudID, 10, 64); err == nil {
			ev.NetworkID = &v
		}
	}

	// IP address: wraps singular ipaddress field into a 1-element list.
	if in.IPAddress != "" {
		ev.IPv4Addresses = []string{in.IPAddress}
	}

	// VLAN: 1-element list from vlan_id.
	if in.VLANID != "" {
		ev.VLAN = []string{in.VLANID}
	}

	// event_type rewrite for client.hostapd-radius:
	// inner_payload.sub_type overrides the canonical event type.
	finalEventType := eventType
	if eventType == EventClientHostapdRadius && in.SubType != "" {
		finalEventType = EventType(in.SubType)
	}
	ev.EventType = finalEventType

	// disconnect_reason → payload {"disconnect_reason": ...}.
	if in.DisconnectReason != "" {
		buf, _ := gojson.Marshal(map[string]string{"disconnect_reason": in.DisconnectReason})
		ev.Payload = buf
	}

	// client.migrate rewrite: event_type becomes client.roaming.pipeline
	// and payload carries the old/new diff from source_payload.
	if eventType == EventClientMigrate && in.SourcePayload != nil {
		ev.EventType = EventClientRoaming
		ev.UserDeviceStatus = StatusConnected
		ev.Payload = encodeMigratePayload(in.SourcePayload, &ev)
	}

	// Wired-only fields for topology events. PortName is set by the
	// topology consumer for both join and leave; Switches JSON is
	// only built on client.join for Switch infras (Python
	// topology.py:366-378).
	if connType == ClientTypeWired && in.PortName != "" {
		ev.Port = in.PortName
	}

	return ev
}

// AttachWiredSwitchPayload renders the switches JSON the realtime
// row carries for wired client.join events on Switch infras. Caller
// (topology flow) decides when to invoke based on infra_category;
// see Python topology.py:366-375.
func AttachWiredSwitchPayload(ev *EventDetails) {
	if ev == nil || ev.ClientType != ClientTypeWired {
		return
	}
	if ev.EventType != EventClientJoin {
		return
	}
	entry := map[string]any{
		"port":           ev.Port,
		"vlan":           ev.VLAN,
		"infra_id":       ev.InfraID.Int64(),
		"mac_address":    ev.DeviceSerial.String(),
		"last_connected": ev.Timestamp.Format("2006-01-02 15:04:05.000000-07:00"),
	}
	buf, _ := gojson.Marshal([]any{entry})
	ev.Switches = buf
}

// encodeMigratePayload renders the JSON the realtime UPSERT writes
// for migrate events. Preserve key ordering — downstream consumers
// rely on the exact field set.
func encodeMigratePayload(src *MigrateSourcePayload, ev *EventDetails) []byte {
	m := map[string]any{
		"source":           "realtime_migrate",
		"new_infra_id":     ev.InfraID.Int64(),
		"old_infra_id":     src.OldInfraID.Int64(),
		"old_band":         src.OldBand,
		"new_band":         ev.Band,
		"old_channel":      src.OldChannel,
		"new_channel":      ev.Channel,
		"old_signal":       src.OldRSSI,
		"new_signal":       ev.RSSI,
		"old_ssid":         src.OldSSID,
		"new_ssid":         ev.SSID,
		"old_aaa_server":   src.OldAAAServer,
		"new_aaa_server":   ev.AAAServer,
		"old_aaa_port":     src.OldAAAPort,
		"new_aaa_port":     ev.AAAPort,
		"old_aaa_rtt":      src.OldAAARTT,
		"new_aaa_rtt":      ev.AAARTT,
		"old_aaa_username": src.OldAAAUsername,
		"new_aaa_username": ev.AAAUsername,
		"old_aaa_replymsg": src.OldAAAReplyMsg,
		"new_aaa_replymsg": ev.AAAReplyMsg,
		"old_vlan_id":      src.OldVlanID,
		// new_vlan_id is always null — matches Python behavior.
		"new_vlan_id":      nil,
	}
	buf, _ := gojson.Marshal(m)
	return buf
}

// AAARawAttribute matches the JSON shape of one entry in the
// `aaa_radius_attributes` array. Fields:
//
//	attr               - attribute id; arrives as int (topology join,
//	                     "attr":1) OR string (notification, "attr":"1")
//	val                - hex-encoded raw value
//
// After processing, the entry gets `attr_name`, `attr_decoded_value`,
// and `vendor` injected.
type AAARawAttribute struct {
	Attr any    `json:"attr,omitempty"`
	Val  string `json:"val,omitempty"`

	// Decoded fields injected by ProcessAAAAttributes.
	AttrName         string `json:"attr_name,omitempty"`
	AttrDecodedValue any    `json:"attr_decoded_value,omitempty"`
	Vendor           string `json:"vendor,omitempty"`
}

// BuildAAADetails returns the bag of AAA fields the events flow
// merges into the EventDetails pre-validation.
//
// inner is the decoded inner_payload of the source message; we read
// `server`/`port` for client.hostapd-radius events and
// `aaa_server`/`aaa_port` for everything else.
func (s *Service) BuildAAADetails(inner AAAInnerPayload, eventType EventType) AAADetails {
	isHostapd := eventType == EventClientHostapdRadius

	server := inner.AAAServer
	if isHostapd && inner.Server != "" {
		server = inner.Server
	}

	var port *int64
	portStr := inner.AAAPort
	if isHostapd && inner.Port != "" {
		portStr = inner.Port
	}
	if portStr != "" {
		if v, err := strconv.ParseInt(portStr, 10, 64); err == nil {
			port = &v
		}
	}

	var rtt *int64
	if inner.AAARTT != "" {
		if v, err := strconv.ParseInt(inner.AAARTT, 10, 64); err == nil {
			rtt = &v
		}
	}

	processed := s.processAAAAttributes(inner.AAARadiusAttributes)
	vlanID := s.extractAAAVlanID(processed)

	return AAADetails{
		AAAServer:     server,
		AAAPort:       port,
		AAARTT:        rtt,
		AAAUsername:   inner.AAAUsername,
		AAAReplyMsg:   inner.AAAReplyMsg,
		AAAAttributes: processed,
		AAAVlanID:     vlanID,
	}
}

// AAAInnerPayload is the subset of inner_payload BuildAAADetails reads.
// Lifted here so the parser layer can populate it without exposing
// the full message dict to this package.
type AAAInnerPayload struct {
	Server               string // for client.hostapd-radius
	Port                 string // for client.hostapd-radius
	AAAServer            string
	AAAPort              string
	AAARTT               string
	AAAUsername          string
	AAAReplyMsg          string
	AAARadiusAttributes  []byte // raw JSON array — empty when absent
}

// processAAAAttributes decodes each entry's hex value via the
// freeradius dictionary, injecting attr_name/attr_decoded_value/vendor
// fields.
//
// Empty/missing input → returns nil.
func (s *Service) processAAAAttributes(raw []byte) []byte {
	if len(raw) == 0 || s.radiusDict == nil {
		return nil
	}
	var attrs []AAARawAttribute
	if err := gojson.Unmarshal(raw, &attrs); err != nil {
		return nil
	}
	for i := range attrs {
		attrID := attrIDAsInt(attrs[i].Attr)
		hexVal := attrs[i].Val
		attrLen := radius.AttributeLength(hexVal)
		decoded := s.radiusDict.ParseAttribute(attrID, attrLen, hexVal)
		attrs[i].AttrName = decoded.Name
		attrs[i].AttrDecodedValue = decoded.Value
		attrs[i].Vendor = decoded.Vendor
	}
	out, _ := gojson.Marshal(attrs)
	return out
}

// attrIDAsInt coerces the polymorphic `attr` field to an int. JSON
// numbers decode into float64 (via goccy/go-json) or json.Number;
// strings come from notification-flow payloads where the producer
// quotes the id.
func attrIDAsInt(v any) int {
	switch x := v.(type) {
	case nil:
		return 0
	case float64:
		return int(x)
	case int:
		return x
	case int64:
		return int(x)
	case string:
		n, _ := strconv.Atoi(x)
		return n
	default:
		// json.Number falls through here; stringify and re-parse.
		n, _ := strconv.Atoi(fmt.Sprintf("%v", v))
		return n
	}
}

// extractAAAVlanID walks the processed attribute list looking for
// "tunnel-private-group-id" (case-insensitive). Returns the
// attr_decoded_value as a string when found.
func (s *Service) extractAAAVlanID(processed []byte) string {
	if len(processed) == 0 {
		return ""
	}
	var attrs []AAARawAttribute
	if err := gojson.Unmarshal(processed, &attrs); err != nil {
		return ""
	}
	for _, a := range attrs {
		if strings.EqualFold(a.AttrName, "tunnel-private-group-id") {
			return fmt.Sprintf("%v", a.AttrDecodedValue)
		}
	}
	return ""
}

// BuildBanEventDetails handles shasta.client.banned and
// shasta.client.unbanned events. The MAC is colon-formatted in the
// output, matching the production userdevice_events.mac convention
// for ban events specifically.
func (s *Service) BuildBanEventDetails(in BanEventInputs, eventType EventType, impact string) EventDetails {
	isBanned := eventType == EventShastaClientBanned
	status := StatusBanned
	finalType := EventClientBanned
	if !isBanned {
		status = StatusUnbanned
		finalType = EventClientUnbanned
	}

	// Ban events serialize the inner payload verbatim into the
	// `payload` column.
	payloadBytes := in.InnerPayloadJSON

	ev := EventDetails{
		Vendor:           s.vendor.Lookup(in.MAC),
		UserDeviceStatus: status,
		// Ban events have no device serial / venue / infra. We
		// leave the zero values; the SQL bind layer maps zero
		// MACs / IDs to NULL.
		Timestamp: in.Timestamp,
		OrgID:     in.OrgID,
		MAC:       in.MAC, // ColonForm() applied at SQL bind time for ban events
		Impact:    impact,
		Payload:   payloadBytes,
		EventType: finalType,
		SSID:      in.SSID,
		// All wireless + AAA fields explicitly null.
	}
	return ev
}

// BanEventInputs is the bundle BuildBanEventDetails reads. The
// payload field is the JSON encoding of `inner_payload` from the
// source message.
type BanEventInputs struct {
	OrgID            shared.OrgID
	MAC              shared.MAC
	Timestamp        time.Time
	SSID             string
	InnerPayloadJSON []byte
}

// PopulateClientLeaveData backfills missing ssid/band/channel on a
// client.leave event by reading the realtime row (or, on miss, the
// last client.join in userdevice_events). Mutates `inner` in place
// so the caller can pass it to BuildBaseEventDetails as-is.
func (s *Service) PopulateClientLeaveData(ctx context.Context, inner *BaseEventInputs, orgID shared.OrgID) error {
	stats, ok, err := s.store.GetClientLastRecordedStats(ctx, inner.ClientMAC, orgID)
	if err != nil {
		return fmt.Errorf("client: leave-data lookup: %w", err)
	}
	if !ok {
		return nil
	}
	if inner.SSID == "" {
		inner.SSID = stats.SSID
	}
	// Band backfill is gated by the OUTER envelope's band, matching
	// the Python predecessor's behavior.
	if inner.OuterBand == "" {
		inner.Band = stats.Band
	}
	if inner.Channel == "" {
		inner.Channel = stats.Channel
	}
	return nil
}

