// Package notification owns the orchestrator for the notification
// consumer. The entrypoint runs alerts → tickets → events for every
// inbound message.
//
// This package owns NO SQL and NO Kafka publishing — those live in
// the per-domain services (alerts, tickets, events). The notification
// flow is a thin coordinator: parse the message, decide which
// sub-flows to invoke based on topic + category + event_type, hand
// off the work, swallow errors per-step.
package notification

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	gojson "github.com/goccy/go-json"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/alerts"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/client"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/events"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/infrastructure"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/tickets"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/logging"
)

// IdentityCache is the contract for the Redis-backed identity hydration.
// Implementation in internal/infra/redis/cache/identity.go.
type IdentityCache interface {
	Lookup(ctx context.Context, identityID string) (Identity, error)
}

// Identity is the result of an identity hydration lookup. Matches
// the cache.Identity struct shape; redeclared here to keep the
// notification domain free of a direct redis-cache import.
type Identity struct {
	Email    string
	UserName string
}

// Service is the public façade.
type Service struct {
	infra    *infrastructure.Service
	alerts   *alerts.NotificationService
	tickets  *tickets.Service
	events   *events.Service
	identity IdentityCache
	cgwMode  bool
}

// Config bundles dependencies.
type Config struct {
	Infra    *infrastructure.Service
	Alerts   *alerts.NotificationService
	Tickets  *tickets.Service
	Events   *events.Service
	Identity IdentityCache
	CGWMode  bool
}

// NewService validates and constructs.
func NewService(cfg Config) (*Service, error) {
	if cfg.Infra == nil {
		return nil, errors.New("notification: infra service required")
	}
	// alerts/tickets/events may be nil in tests but production wires all three.
	return &Service{
		infra:    cfg.Infra,
		alerts:   cfg.Alerts,
		tickets:  cfg.Tickets,
		events:   cfg.Events,
		identity: cfg.Identity,
		cgwMode:  cfg.CGWMode,
	}, nil
}

// Topic constants for the dispatcher.
const (
	TopicDeviceEventQueue = "device_event_queue"
	TopicCloudEventQueue  = "cloud_event_queue"
	TopicInfraRealtime    = "infra_realtime"
)

// IsAPSideTopic reports whether the topic is an AP-side source.
func IsAPSideTopic(topic string) bool {
	return topic == TopicDeviceEventQueue || topic == TopicInfraRealtime
}

// Process is the entry point. Order of operations: normalize →
// alerts → tickets → events. Each step independently swallows its
// errors so one step's failure doesn't poison the next.
func (s *Service) Process(ctx context.Context, topic string, raw []byte) error {
	logger := logging.FromContext(ctx)

	// Parse the source envelope.
	var srcMessage map[string]any
	if err := gojson.Unmarshal(raw, &srcMessage); err != nil {
		return fmt.Errorf("notification: parse envelope: %w", err)
	}

	// Normalize per-topic.
	normalized := s.normalize(topic, srcMessage)
	if normalized == nil {
		// normalize returned a no-op (e.g. unsupported topic, malformed payload).
		return nil
	}

	// Alerts. Errors logged + swallowed.
	if s.alerts != nil {
		if err := s.processAlertsCategory(ctx, topic, normalized); err != nil {
			logger.Warn("notification: alerts step failed (continuing)", "err", err)
		}
	}

	// Tickets. Same swallow-on-error semantics.
	if s.tickets != nil {
		if err := s.processTicketsCategory(ctx, normalized); err != nil {
			logger.Warn("notification: tickets step failed (continuing)", "err", err)
		}
	}

	// Events. Same.
	if s.events != nil {
		if err := s.processEventsCategory(ctx, topic, normalized); err != nil {
			logger.Warn("notification: events step failed (continuing)", "err", err)
		}
	}
	return nil
}

// ----------------------------------------------------------------
// Normalization — per-topic shape adapters
// ----------------------------------------------------------------

// normalize routes the inbound envelope through the topic-specific
// normalizer. Returns the normalized payload map or nil on
// unsupported / malformed input.
func (s *Service) normalize(topic string, msg map[string]any) map[string]any {
	switch topic {
	case TopicInfraRealtime:
		return normalizeInfraRealtime(msg)
	case TopicDeviceEventQueue:
		return normalizeDeviceEventQueue(msg)
	case TopicCloudEventQueue:
		return normalizeCloudEventQueue(msg)
	}
	return nil
}

// normalizeInfraRealtime adapts the infra_realtime envelope shape.
func normalizeInfraRealtime(msg map[string]any) map[string]any {
	var payload map[string]any

	// Handle both string and object payload formats
	switch p := msg["payload"].(type) {
	case string:
		if p == "" {
			return nil
		}
		if err := gojson.Unmarshal([]byte(p), &payload); err != nil {
			return nil
		}
	case map[string]any:
		payload = p
	default:
		return nil
	}

	outerEventType, _ := msg["event_type"].(string)
	outerEventTypeLower := strings.ToLower(outerEventType)

	// GW logs branch.
	if _, ok := isGWLog(outerEventTypeLower); ok {
		params := getMap(payload, "params")
		response := map[string]any{}
		response["topic"] = TopicInfraRealtime
		response["payload_type"] = outerEventTypeLower
		response["method"] = payload["method"]
		response["serial"] = getString(params, "serial")
		response["type"] = outerEventTypeLower
		response["severity"] = params["severity"]
		response["uuid"] = params["uuid"]
		response["timestamp"] = msg["timestamp"]
		response["log_type"] = gwLogType(outerEventTypeLower)
		switch outerEventTypeLower {
		case "log":
			response["log"] = params["log"]
		case "crashlog":
			response["log"] = params["loglines"]
		case "rebootlog":
			response["log"] = params["info"]
		}
		return response
	}

	// Standard JSON-RPC controller-event envelope.
	params := getMap(payload, "params")
	method, _ := payload["method"].(string)
	serial := strings.ToLower(getString(params, "serial"))
	data := getMap(params, "data")
	event, _ := data["event"].([]any)
	if len(event) < 2 {
		return nil
	}
	body, ok := event[1].(map[string]any)
	if !ok {
		return nil
	}

	// Handle nested payload wrapper (some events have payload.payload.type structure)
	if innerPayload, ok := body["payload"].(map[string]any); ok {
		// Extract type from inner payload
		if eventType, exists := innerPayload["type"]; exists {
			body["type"] = eventType
		}
		// If there's a double-nested payload with actual data, flatten it
		if actualPayload, ok := innerPayload["payload"].(map[string]any); ok {
			body["payload"] = actualPayload
		} else {
			// Otherwise use the inner payload as-is
			delete(innerPayload, "type") // Remove type since we hoisted it
			body["payload"] = innerPayload
		}
	}

	// Hoist cloud-header to top-level.
	cloudHeader, hasCloudHeader := body["cloud-header"]
	if hasCloudHeader {
		delete(body, "cloud-header")
	}

	response := body
	response["topic"] = TopicInfraRealtime
	response["timestamp"] = msg["timestamp"]
	response["payload_type"] = outerEventType
	response["method"] = method
	response["serial"] = serial
	response["type"] = body["type"]
	if hasCloudHeader {
		response["cloud-header"] = cloudHeader
	}
	return response
}

// normalizeDeviceEventQueue adapts the device_event_queue envelope shape.
func normalizeDeviceEventQueue(msg map[string]any) map[string]any {
	eventPayload := getMap(msg, "payload")
	if eventPayload == nil {
		return nil
	}

	// Hoist payload.payload.cloud-header to outer cloud-header.
	if inner := getMap(eventPayload, "payload"); inner != nil {
		if hdr, ok := inner["cloud-header"]; ok {
			eventPayload["cloud-header"] = hdr
			delete(inner, "cloud-header")
		}
	}

	response := eventPayload
	response["topic"] = TopicDeviceEventQueue
	response["payload_type"] = eventPayload["type"]
	response["method"] = "controller_event"
	response["category"] = msg["category"]
	response["alert_code"] = msg["alert_code"]
	return response
}

// normalizeCloudEventQueue adapts the cloud_event_queue envelope shape.
func normalizeCloudEventQueue(msg map[string]any) map[string]any {
	identityID, _ := msg["id"].(string)
	message := getMap(msg, "message")
	data := getMap(message, "data")
	eventPayload := getMap(data, "payload")
	if eventPayload == nil {
		return nil
	}

	response := eventPayload
	response["category"] = message["category"]
	response["alert_code"] = message["alert_code"]
	response["cloud-header"] = map[string]any{} // always empty for cloud events
	response["topic"] = TopicCloudEventQueue
	response["payload_type"] = eventPayload["type"]
	response["method"] = "shasta_event"
	response["identity_id"] = identityID
	return response
}

// ----------------------------------------------------------------
// Alerts dispatch
// ----------------------------------------------------------------

// processAlertsCategory reads the `category` field and dispatches
// to ProcessAlert / ProcessAlertAck.
func (s *Service) processAlertsCategory(ctx context.Context, topic string, normalized map[string]any) error {
	category, _ := normalized["category"].(string)
	if category != "alert" && category != "alert_ack" {
		// Only alert / alert_ack are processed by the alerts step.
		return nil
	}

	alertCode, _ := normalized["alert_code"].(string)
	deviceSerial, _ := normalized["serial"].(string)
	deviceSerial = strings.ToLower(deviceSerial)

	timestamp := parseEpochMicros(normalized["timestamp"])

	// Resolve infra context if device_serial present.
	var infraCtx infrastructure.Context
	if deviceSerial != "" {
		mac, err := shared.ParseMAC(deviceSerial)
		if err == nil {
			ctxResolved, err := s.infra.GetContext(ctx, mac, parseCloudHeader(normalized["cloud-header"]))
			if err != nil {
				if !errors.Is(err, infrastructure.ErrNotFound) {
					return fmt.Errorf("alerts: infra lookup: %w", err)
				}
				return nil
			}
			infraCtx = ctxResolved
		}
	}

	// N1 entity_type==2: entity_id overrides any serial-derived context.
	if strings.EqualFold(getString(normalized, "alert_type"), "n1") &&
		int(getInt64(normalized, "entity_type")) == 2 {
		entityID := getInt64(normalized, "entity_id")
		if entityID != 0 {
			mac, ok, err := s.infra.GetMACByInfraItemID(ctx, entityID)
			if err != nil {
				return fmt.Errorf("alerts: n1 entity_type 2 mac lookup: %w", err)
			}
			if ok {
				ctxResolved, err := s.infra.GetContext(ctx, mac, parseCloudHeader(normalized["cloud-header"]))
				if err != nil {
					if !errors.Is(err, infrastructure.ErrNotFound) {
						return fmt.Errorf("alerts: n1 infra lookup: %w", err)
					}
					return nil
				}
				infraCtx = ctxResolved
			}
		}
	}

	venueState := infraCtx.Infra.VenueState

	in := alerts.Inputs{
		AlertType:        getString(normalized, "alert_type"),
		Category:         category,
		AlertCode:        alertCode,
		PayloadTimestamp: timestamp,
		Payload:          normalized,
		InfraContext:     infraCtx,
		VenueState:       venueState,
	}

	if category == "alert" {
		return s.alerts.ProcessAlert(ctx, in)
	}
	return s.alerts.ProcessAlertAck(ctx, in)
}

// ----------------------------------------------------------------
// Tickets dispatch
// ----------------------------------------------------------------

func (s *Service) processTicketsCategory(ctx context.Context, normalized map[string]any) error {
	category, _ := normalized["category"].(string)
	if category != "ticket" {
		return nil
	}

	timestamp := parseEpochMicros(normalized["timestamp"])
	tsStr := timestamp.UTC().Format("2006-01-02 15:04:05")

	// Backfill created_at / updated_at on inner_payload if present.
	innerPayload := getMap(normalized, "payload")
	if innerPayload == nil {
		innerPayload = map[string]any{}
	}
	for _, k := range []string{"created_at", "updated_at"} {
		if v, ok := innerPayload[k]; ok {
			t := parseEpochMicros(v)
			innerPayload[k] = t.UTC().Format("2006-01-02 15:04:05")
		}
	}

	in := tickets.Inputs{
		InfraID:             shared.InfraID(getInt64(normalized, "infra_id")),
		VenueID:             shared.VenueID(getInt64(normalized, "venue_id")),
		OrgID:               shared.OrgID(getInt64(normalized, "org_id")),
		PayloadTimestampStr: tsStr,
		InnerPayload:        innerPayload,
	}
	return s.tickets.Process(ctx, in)
}

// ----------------------------------------------------------------
// Events dispatch — the largest branch
// ----------------------------------------------------------------

func (s *Service) processEventsCategory(ctx context.Context, topic string, normalized map[string]any) error {
	logger := logging.FromContext(ctx)

	// Cloud producers send `type` as a numeric code; coerce.
	payloadType := getString(normalized, "type")
	if payloadType == "" {
		return nil
	}

	// GW-logs short-circuit.
	if _, ok := isGWLog(payloadType); ok {
		return s.dispatchGWLogs(ctx, normalized)
	}

	timestamp := parseEpochMicros(normalized["timestamp"])

	// Resolve event_type per topic source:
	//   - AP-side topics use the inbound type lowercased directly.
	//   - cloud_event_queue translates the numeric/string type code
	//     through cloud_events_mapping ("1" → "shasta.ap_blink", etc.)
	//     before lowercasing.
	eventType := strings.ToLower(payloadType)
	if !IsAPSideTopic(topic) {
		mapped := events.CloudEventName(payloadType)
		if mapped == "" {
			// Empty result drops through to "unsupported event" at
			// the catalog lookup below.
			eventType = ""
		} else {
			eventType = strings.ToLower(mapped)
		}
	}

	// Reject payloads missing all entity identifiers, except for
	// firmware_schedule_* events which legitimately carry none.
	if getString(normalized, "serial") == "" &&
		len(getList(normalized, "orgs")) == 0 &&
		getInt64(normalized, "org_id") == 0 {
		switch eventType {
		case "shasta.firmware_schedule_created",
			"shasta.firmware_schedule_started",
			"shasta.firmware_schedule_finished":
			// permitted
		default:
			logger.Warn("events: missing serial/orgs/org_id; dropping",
				"event_type", eventType, "topic", topic)
			return nil
		}
	}

	// Identity hydration trigger.
	innerPayload := getMap(normalized, "payload")
	if innerPayload == nil {
		innerPayload = map[string]any{}
	}
	identityID, _ := normalized["identity_id"].(string)
	if identityID != "" && strings.Contains(eventType, "configuration") && s.identity != nil {
		ident, err := s.identity.Lookup(ctx, identityID)
		if err == nil {
			innerPayload["email"] = ident.Email
			innerPayload["user_name"] = ident.UserName
		}
	}

	// Resolve catalog entry. Returns no-op when unsupported.
	var meta events.EventMeta
	if IsAPSideTopic(topic) {
		m, ok := events.LookupAPEvent(eventType)
		if !ok {
			logger.Debug("unsupported event type", "event_type", eventType)
			return nil
		}
		meta = m
	} else {
		m, ok := events.LookupCloudEvent(eventType)
		if !ok {
			logger.Debug("unsupported cloud event type", "event_type", eventType)
			return nil
		}
		meta = m
	}

	// Resolve infra context if device_serial present.
	deviceSerial, _ := normalized["serial"].(string)
	deviceSerial = strings.ToLower(deviceSerial)
	var infraCtx infrastructure.Context
	if deviceSerial != "" {
		mac, err := shared.ParseMAC(deviceSerial)
		if err == nil {
			c, err := s.infra.GetContext(ctx, mac, parseCloudHeader(normalized["cloud-header"]))
			if err == nil {
				infraCtx = c
			}
		}
	}

	// Stamp infra_name for templates that interpolate it.
	switch eventType {
	case "pipeline.unit.boot-up", "wired.carrier-up", "wired.carrier-down", "shasta.infra_disable":
		innerPayload["infra_name"] = infraCtx.Infra.InfraName
	}

	// Skip-rules.
	infraCategory := infraCtx.Infra.InfraCategory
	if infraCategory == 1 && (eventType == "wired.carrier-up" || eventType == "wired.carrier-down") {
		logger.Debug("skipping wired-carrier event for AP infra", "event_type", eventType)
		return nil
	}
	if int(infraCtx.Infra.OrgTypeID) == 4 && eventType != "shasta.initialize" {
		logger.Debug("skipping event for virtual warehouse infra", "event_type", eventType)
		return nil
	}
	if !infraCtx.Infra.Enabled && eventType != "shasta.infra_disable" {
		logger.Debug("skipping event for disabled infra", "event_type", eventType)
		return nil
	}

	// shasta.infra_disable side-effects (mirrors notification.py:298-310):
	//   - stamp inner_payload["is_enable"] = payload["is_enable"]
	//   - when is_enabled == false: cascade-disconnect clients + ack
	//     all open infra alerts (alarm/ticket)
	//   - always: stamp Redis hash <serial>.enabled = str(is_enable).lower()
	//   - override the catalog display_name + impact for this event
	if eventType == "shasta.infra_disable" {
		isEnable := getBool(normalized, "is_enable")
		isEnabled := getBool(normalized, "is_enabled")
		innerPayload["is_enable"] = isEnable

		mac, _ := shared.ParseMAC(deviceSerial)
		if !mac.IsZero() {
			if err := s.events.HandleInfraDisable(ctx, events.InfraDisableInputs{
				DeviceSerial:  mac,
				InfraID:       infraCtx.Infra.InfraID,
				InfraCategory: infraCtx.Infra.InfraCategory,
				IsEnabled:     isEnabled,
				IsEnable:      isEnable,
				Timestamp:     timestamp,
			}); err != nil {
				logger.Warn("notification: infra_disable side-effects failed (continuing)",
					"device_serial", mac.String(),
					"err", err,
				)
			}
		}

		// Override the catalog defaults for this event.
		if isEnable {
			meta.DisplayName = "Infrastructure Enabled"
			meta.Impact = events.ImpactMinor
		} else {
			meta.DisplayName = "Infrastructure Disabled"
			meta.Impact = events.ImpactMajor
		}
	}

	// CGW-mode UE skip.
	if s.cgwMode {
		switch eventType {
		case "client.join", "client.leave":
			logger.Debug("CGW mode: skipping client event (handled by topology)", "event_type", eventType)
			return nil
		}
	}

	mac, _ := shared.ParseMAC(deviceSerial)

	// Dispatch by event class.
	switch eventType {
	case "client.join", "client.leave", "client.key-mismatch", "client.hostapd-radius":
		return s.dispatchUE(ctx, topic, eventType, timestamp, normalized, mac, innerPayload, infraCtx, meta)
	case "shasta.client.banned", "shasta.client.unbanned":
		return s.dispatchUEBan(ctx, eventType, timestamp, mac, normalized, innerPayload, meta)
	default:
		return s.dispatchStandard(ctx, topic, eventType, timestamp, mac, normalized, innerPayload, infraCtx, meta)
	}
}

// dispatchUE builds the events.UEEventInputs and hands off.
func (s *Service) dispatchUE(
	ctx context.Context,
	topic string,
	eventType string,
	timestamp time.Time,
	normalized map[string]any,
	mac shared.MAC,
	innerPayload map[string]any,
	infraCtx infrastructure.Context,
	meta events.EventMeta,
) error {
	clientMACStr := getString(innerPayload, "client")
	clientMAC, _ := shared.ParseMAC(clientMACStr)

	rssiPtr := optInt64(innerPayload, "rssi")
	in := events.UEEventInputs{
		Topic:        events.EventTopic(topic),
		EventType:    client.EventType(eventType),
		Timestamp:    timestamp,
		DeviceSerial: mac,
		InfraContext: infraCtx,
		BaseInputs: client.BaseEventInputs{
			DeviceSerial: mac,
			ClientMAC:    clientMAC,
			ConnType:     getString(innerPayload, "connection_type"),
			SSID:         getString(innerPayload, "ssid"),
			Band:         getString(innerPayload, "band"),
			OuterBand:    getString(normalized, "band"),
			Channel:      getString(innerPayload, "channel"),
			RSSI:         rssiPtr,
			CloudID:      getString(innerPayload, "cloud-id"),
			ChannelWidth: getString(innerPayload, "chwidth"),
			ConnectedTime: getInt64(innerPayload, "connected_time"),
			IPAddress:    getString(innerPayload, "ipaddress"),
			VLANID:       getString(innerPayload, "vlan_id"),
			PanID:        optInt64(innerPayload, "pan_id"),
			PskID:        optInt64(innerPayload, "psk_id"),
			DisconnectReason: getString(innerPayload, "disconnect_reason"),
			SubType:          getString(innerPayload, "sub_type"),
		},
		AAAInputs: client.AAAInnerPayload{
			Server:              getString(innerPayload, "server"),
			Port:                getString(innerPayload, "port"),
			AAAServer:           getString(innerPayload, "aaa_server"),
			AAAPort:             getString(innerPayload, "aaa_port"),
			AAARTT:              getString(innerPayload, "aaa_rtt"),
			AAAUsername:         getString(innerPayload, "aaa_username"),
			AAAReplyMsg:         getString(innerPayload, "aaa_replymsg"),
			AAARadiusAttributes: encodeJSONList(innerPayload, "aaa_radius_attributes"),
		},
		EventMeta: meta,
	}
	return s.events.ProcessUEEvent(ctx, in)
}

// dispatchUEBan handles shasta.client.{banned,unbanned}.
func (s *Service) dispatchUEBan(
	ctx context.Context,
	eventType string,
	timestamp time.Time,
	_ shared.MAC,
	normalized map[string]any,
	innerPayload map[string]any,
	meta events.EventMeta,
) error {
	macStr := getString(normalized, "mac")
	mac, _ := shared.ParseMAC(macStr)

	innerJSON, _ := gojson.Marshal(innerPayload)
	in := events.UEBanInputs{
		EventType:        client.EventType(eventType),
		Timestamp:        timestamp,
		OrgID:            shared.OrgID(getInt64(normalized, "org_id")),
		MAC:              mac,
		SSID:             getString(normalized, "ssid"),
		InnerPayloadJSON: innerJSON,
		EventMeta:        meta,
	}
	return s.events.ProcessUEBanEvent(ctx, in)
}

// dispatchStandard handles every other event_type.
func (s *Service) dispatchStandard(
	ctx context.Context,
	topic string,
	eventType string,
	timestamp time.Time,
	mac shared.MAC,
	normalized map[string]any,
	innerPayload map[string]any,
	infraCtx infrastructure.Context,
	meta events.EventMeta,
) error {
	innerJSON, _ := gojson.Marshal(innerPayload)
	in := events.StandardEventInputs{
		Topic:            events.EventTopic(topic),
		EventType:        eventType,
		Timestamp:        timestamp,
		DeviceSerial:     mac,
		InfraContext:     infraCtx,
		InnerPayloadJSON: innerJSON,
		FirmwareVersion:  getString(normalized, "firmware_version"),
		ScheduleID:       getString(normalized, "schedule_id"),
		DhcpVSI:          infraCtx.Stats.DhcpVSI,
		EventMeta:        meta,
	}

	// Venue/orgs branch.
	if orgs, ok := normalized["orgs"].([]any); ok && len(orgs) > 0 {
		for _, org := range orgs {
			orgMap, _ := org.(map[string]any)
			venueOrg := events.VenueOrg{
				OrgID: shared.OrgID(getInt64(orgMap, "org_id")),
			}
			for _, v := range getList(orgMap, "venues") {
				if id := getInt64Direct(v); id != 0 {
					venueOrg.VenueIDs = append(venueOrg.VenueIDs, id)
				}
			}
			in.VenueOrgs = append(in.VenueOrgs, venueOrg)
		}
	}

	return s.events.ProcessStandardEvent(ctx, in)
}

// dispatchGWLogs builds GWLogInputs and hands off.
func (s *Service) dispatchGWLogs(ctx context.Context, normalized map[string]any) error {
	deviceSerial := strings.ToLower(getString(normalized, "serial"))
	mac, _ := shared.ParseMAC(deviceSerial)

	var infraCtx infrastructure.Context
	if !mac.IsZero() {
		c, err := s.infra.GetContext(ctx, mac, nil)
		if err == nil {
			infraCtx = c
		}
	}

	in := events.GWLogInputs{
		Timestamp:    parseEpochMicros(normalized["timestamp"]),
		DeviceSerial: mac,
		OrgID:        infraCtx.Infra.OrgID,
		VenueID:      infraCtx.Infra.VenueID,
		InfraID:      infraCtx.Infra.InfraID,
		EventType:    getString(normalized, "type"),
		Severity:     getString(normalized, "severity"),
		UUID:         getString(normalized, "uuid"),
		Log:          getString(normalized, "log"),
	}
	return s.events.ProcessGWLogsEvent(ctx, in)
}

// ----------------------------------------------------------------
// Helpers — shared with alerts/notification.go semantics
// ----------------------------------------------------------------

func isGWLog(eventType string) (int, bool) {
	return events.IsGWLog(eventType)
}
func gwLogType(eventType string) int {
	v, _ := events.IsGWLog(eventType)
	return v
}

func parseEpochMicros(v any) time.Time {
	if v == nil {
		return time.Time{}
	}
	t, _ := shared.ParseEpoch(v)
	return t
}

func parseCloudHeader(v any) *infrastructure.CloudHeader {
	if v == nil {
		return nil
	}
	hdr, ok := v.(map[string]any)
	if !ok || len(hdr) == 0 {
		return nil
	}
	out := &infrastructure.CloudHeader{}
	any := false
	if id := getInt64(hdr, "shasta-org"); id != 0 {
		o := shared.OrgID(id)
		out.OrgID = &o
		any = true
	}
	if id := getInt64(hdr, "shasta-venue"); id != 0 {
		v := shared.VenueID(id)
		out.VenueID = &v
		any = true
	}
	if id := getInt64(hdr, "shasta-infra"); id != 0 {
		i := shared.InfraID(id)
		out.InfraID = &i
		any = true
	}
	if id := getInt64(hdr, "shasta-infra-category"); id != 0 {
		c := int(id)
		out.InfraCategory = &c
		any = true
	}
	if id := getInt64(hdr, "shasta-site-venue"); id != 0 {
		s := shared.SiteVenueID(id)
		out.SiteVenueID = &s
		any = true
	}
	if !any {
		return nil
	}
	return out
}

func encodeJSONList(m map[string]any, key string) []byte {
	v, ok := m[key]
	if !ok || v == nil {
		return nil
	}
	buf, _ := gojson.Marshal(v)
	return buf
}

// getString / getInt64 / getMap / getList / optInt64 are permissive
// coercion helpers used across this package.
func getString(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprintf("%v", v)
}

func getInt64(m map[string]any, key string) int64 {
	if m == nil {
		return 0
	}
	v, ok := m[key]
	if !ok || v == nil {
		return 0
	}
	return getInt64Direct(v)
}

func getInt64Direct(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case int32:
		return int64(x)
	case float64:
		return int64(x)
	case string:
		// Permissive: when the JSON payload stringifies a numeric,
		// we still extract it. parseInt failures collapse to 0 and
		// downstream gates (org_id != 0, etc.) skip the record.
		var n int64
		if _, err := fmt.Sscanf(x, "%d", &n); err != nil {
			return 0
		}
		return n
	}
	return 0
}

func getMap(m map[string]any, key string) map[string]any {
	if m == nil {
		return nil
	}
	v, ok := m[key]
	if !ok || v == nil {
		return nil
	}
	if mm, ok := v.(map[string]any); ok {
		return mm
	}
	return nil
}

// getBool extracts a boolean field. Accepts native bool plus the
// string forms "true"/"false" (case-insensitive) since some Kafka
// producers JSON-encode booleans as strings. Missing / non-bool /
// non-parseable values default to false.
func getBool(m map[string]any, key string) bool {
	if m == nil {
		return false
	}
	v, ok := m[key]
	if !ok || v == nil {
		return false
	}
	switch x := v.(type) {
	case bool:
		return x
	case string:
		return strings.EqualFold(x, "true")
	}
	return false
}

func getList(m map[string]any, key string) []any {
	if m == nil {
		return nil
	}
	v, ok := m[key]
	if !ok || v == nil {
		return nil
	}
	if list, ok := v.([]any); ok {
		return list
	}
	return nil
}

func optInt64(m map[string]any, key string) *int64 {
	if v := getInt64(m, key); v != 0 {
		x := v
		return &x
	}
	return nil
}
