package client

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	gojson "github.com/goccy/go-json"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// ValidateEvent runs the realtime-row state machine that decides
// whether the event is a duplicate, a roaming, or a reconnect, and
// rewrites EventDetails accordingly.
//
// Returns (mutated event_details, is_event_valid). Callers skip both
// the timeline insert and the websocket emit when ok=false. The
// realtime UPSERT still runs because its ON CONFLICT clause is what
// clears the is_stale flag.
//
// is_stale: read from the realtime row and copied into ev.IsStale.
// The events flow uses this to skip the timeline insert + websocket
// emit on a stale client.join, while still letting the realtime
// UPSERT happen.
func (s *Service) ValidateEvent(ctx context.Context, ev *EventDetails) (bool, error) {
	stats, ok, err := s.store.GetClientLastStatistics(ctx, ev.MAC, ev.OrgID)
	if err != nil {
		return false, fmt.Errorf("client: validate stats lookup: %w", err)
	}
	if !ok {
		// No prior record — accept as-is. Mark first-time so the
		// topology flow can fan out a "client connected" webhook
		// (Python topology.py:416-446).
		ev.IsFirstTimeClient = true
		return true, nil
	}

	ev.IsStale = stats.IsStale

	// Compute new_vlan_id from the inbound vlan list. Used for the
	// rewrite payload below.
	var newVlanID *int64
	if len(ev.VLAN) > 0 {
		if v, err := strconv.ParseInt(ev.VLAN[0], 10, 64); err == nil {
			newVlanID = &v
		}
	}

	dbStatus := strings.ToLower(stats.UserDeviceStatus)
	evType := strings.ToLower(string(ev.EventType))
	sameDevice := stats.DeviceSerial.Equal(ev.DeviceSerial)

	switch {
	case sameDevice && dbStatus == "connected" && evType == "client.join":
		// Same device, prior connected, new join.
		// Wireless+changed-ssid-or-band → roaming.
		// Otherwise → reconnect.
		ssidChanged := !strings.EqualFold(stats.SSID, ev.SSID)
		bandChanged := !strings.EqualFold(stats.Band, ev.Band)
		if ev.ClientType != ClientTypeWired && (ssidChanged || bandChanged) {
			ev.EventType = EventClientRoaming
			ev.UserDeviceStatus = StatusConnected
			ev.Payload = encodeRoamingPayload(stats, ev, newVlanID, "realtime")
			carryIPs(ev, stats)
		} else {
			ev.EventType = EventClientReconnect
			ev.UserDeviceStatus = StatusConnected
			carryIPs(ev, stats)
		}
		return true, nil

	case sameDevice && dbStatus == "disconnected" && evType == "client.leave":
		// Duplicate leave.
		return false, nil

	case sameDevice && dbStatus == "connected" && evType == "client.leave" &&
		ev.Band != "" &&
		!strings.EqualFold(stats.Band, ev.Band) &&
		ev.ClientType != ClientTypeWired:
		// Leave on different band discarded — this is a deliberate
		// production behavior, not a bug.
		return false, nil

	case !sameDevice && dbStatus == "connected" && evType == "client.join" &&
		ev.ClientType != ClientTypeWired:
		// Different device, prior connected, new wireless join → roaming.
		ev.EventType = EventClientRoaming
		ev.UserDeviceStatus = StatusConnected
		ev.Payload = encodeRoamingPayload(stats, ev, newVlanID, "realtime")
		carryIPs(ev, stats)
		return true, nil

	case !sameDevice && dbStatus == "connected" && evType == "client.leave":
		// Leave from different AP discarded — the prior AP is the
		// authoritative session.
		return false, nil

	case !sameDevice && dbStatus == "disconnected" && evType == "client.leave":
		// Duplicate leave.
		return false, nil
	}

	// Default: accept as-is (log and proceed).
	return true, nil
}

// encodeRoamingPayload builds the 22-field JSON written for roaming
// events. The "source" tag distinguishes realtime-driven roaming
// from migrate-driven (encodeMigratePayload uses "realtime_migrate").
func encodeRoamingPayload(stats LastStatistics, ev *EventDetails, newVlanID *int64, source string) []byte {
	m := map[string]any{
		"source":           source,
		"new_infra_id":     ev.InfraID.Int64(),
		"old_infra_id":     stats.InfraID.Int64(),
		"old_band":         stats.Band,
		"new_band":         ev.Band,
		"old_channel":      stats.Channel,
		"new_channel":      ev.Channel,
		"old_signal":       stats.RSSI,
		"new_signal":       ev.RSSI,
		"old_ssid":         stats.SSID,
		"new_ssid":         ev.SSID,
		"old_aaa_server":   stats.AAAServer,
		"new_aaa_server":   ev.AAAServer,
		"old_aaa_port":     stats.AAAPort,
		"new_aaa_port":     ev.AAAPort,
		"old_aaa_rtt":      stats.AAARTT,
		"new_aaa_rtt":      ev.AAARTT,
		"old_aaa_username": stats.AAAUsername,
		"new_aaa_username": ev.AAAUsername,
		"old_aaa_replymsg": stats.AAAReplyMsg,
		"new_aaa_replymsg": ev.AAAReplyMsg,
		"old_vlan_id":      stats.VlanID,
		"new_vlan_id":      newVlanID,
	}
	buf, _ := gojson.Marshal(m)
	return buf
}

// carryIPs copies cached IPv4/IPv6 lists onto ev when the inbound
// event didn't carry them.
func carryIPs(ev *EventDetails, stats LastStatistics) {
	if len(ev.IPv4Addresses) == 0 {
		ev.IPv4Addresses = stats.IPv4Addresses
	}
	if len(ev.IPv6Addresses) == 0 {
		ev.IPv6Addresses = stats.IPv6Addresses
	}
}

// ProcessIPMappingResult is what ProcessIPMapping returns when an IP
// change is detected — the events flow uses this to fire the
// pipeline.client.ip_change webhook in addition to (NOT instead of)
// the regular client.join timeline insert.
type ProcessIPMappingResult struct {
	IPChanged   bool
	OldIPv4     string // first prior IPv4 (previous_ipv4s[0] if any)
	NewIPv4     string
	Identity    string // aaa_username when present, else MAC
	Description string // ready-to-use description for the webhook
}

// ProcessIPMapping handles client.join events: it looks up the most
// recently reported IPv4 list for this client (by aaa_username OR
// mac) and reports whether the current IP is new.
//
// The events flow consumes the result: when IPChanged is true, it
// emits an additional pipeline.client.ip_change webhook with the
// returned description.
//
// Validation: returns silently when client_mac/org_id/venue_id are
// missing.
func (s *Service) ProcessIPMapping(
	ctx context.Context,
	clientMAC shared.MAC,
	orgID shared.OrgID,
	venueID shared.VenueID,
	aaaUsername string,
	currentIPv4 string,
) (ProcessIPMappingResult, error) {
	if clientMAC.IsZero() || orgID == 0 || venueID == 0 || currentIPv4 == "" {
		return ProcessIPMappingResult{}, nil
	}

	identity := strings.TrimSpace(aaaUsername)
	if identity == "" {
		identity = clientMAC.String()
	}

	prior, err := s.store.GetLastClientIPv4(ctx, identity, orgID)
	if err != nil {
		return ProcessIPMappingResult{}, fmt.Errorf("client: ip mapping lookup: %w", err)
	}

	for _, ip := range prior {
		if ip == currentIPv4 {
			// Already known; no IP change.
			return ProcessIPMappingResult{
				Identity: identity,
				NewIPv4:  currentIPv4,
			}, nil
		}
	}

	old := ""
	if len(prior) > 0 {
		old = prior[0]
	}

	return ProcessIPMappingResult{
		IPChanged:   true,
		OldIPv4:     old,
		NewIPv4:     currentIPv4,
		Identity:    identity,
		Description: fmt.Sprintf("Client %s IP address has been changed", identity),
	}, nil
}
