// Package events owns the notification + topology event-processing
// pipeline. The catalog file (catalog.go, alerts_catalog.go) holds
// static metadata; this file holds the orchestration.
//
// Public surface:
//
//	Service.ProcessUEEvent(...)         — client.{join,leave,migrate,key-mismatch,hostapd-radius}
//	Service.ProcessUEBanEvent(...)      — shasta.client.{banned,unbanned}
//	Service.ProcessStandardEvent(...)   — everything else with timeline + webhook + ws/push
//	Service.ProcessGWLogsEvent(...)     — log / crashlog / rebootlog
//
// Each public method commits independently; errors inside one method
// don't block the others. The notification flow runs alerts →
// tickets → events sequentially with errors swallowed per-step.
package events

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	gojson "github.com/goccy/go-json"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/client"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/infrastructure"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/logging"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/delivery"
)

// EventTopic identifies the source of a message — needed for the
// "AP-side" vs "Cloud Web UI" branching.
type EventTopic string

const (
	TopicDeviceEventQueue EventTopic = "device_event_queue"
	TopicCloudEventQueue  EventTopic = "cloud_event_queue"
	TopicInfraRealtime    EventTopic = "infra_realtime"
	TopicTopology         EventTopic = "topology"
)

// IsAPSide reports whether the topic carries AP-originated events
// (vs cloud UI). Source = "AP" for device_event_queue and
// infra_realtime; topology is also AP-side for catalog lookups.
func (t EventTopic) IsAPSide() bool {
	return t == TopicDeviceEventQueue || t == TopicInfraRealtime || t == TopicTopology
}

// LookupForTopic returns the catalog entry for an event_type from
// the appropriate map (ap or cloud).
func LookupForTopic(topic EventTopic, eventType string) (EventMeta, bool) {
	if topic.IsAPSide() {
		return LookupAPEvent(eventType)
	}
	return LookupCloudEvent(eventType)
}

// WebhookSink is the contract domain/webhook implements (so this
// package doesn't import the webhook package's full surface).
type WebhookSink interface {
	Send(ctx context.Context, orgID int64, webhookJSON []byte, eventType string) error
	LookupOrgDisplayName(ctx context.Context, orgID int64) (string, error)
	LookupWiredCarrierUpPayload(ctx context.Context, deviceSerial string) ([]byte, error)
}

// WebsocketSink — the realtime UI fan-out.
type WebsocketSink interface {
	Send(ctx context.Context, ev delivery.WebsocketEventDetails, meta delivery.WebsocketInfraMeta) error
}

// PushSink — FCM push notifications.
type PushSink interface {
	Send(ctx context.Context, p delivery.PushPayload) error
}

// InfraCacheSink narrows the infrastructure cache to the operations
// the events flow needs. Used by the shasta.infra_disable handler to
// stamp the `enabled` flag on the bare-mac Redis hash.
type InfraCacheSink interface {
	SetEnabledFlag(ctx context.Context, mac shared.MAC, enabled bool) error
}

// FirmwareTrackerCache narrows the state cache to the operations the
// firmware event tracking needs. Used to set firmware upgrade pending
// markers when firmware success/failure events are received.
type FirmwareTrackerCache interface {
	SetFirmwareUpgradePending(ctx context.Context, mac shared.MAC, eventType string, rebootConsumed bool, eventTimestamp time.Time) error
	GetFirmwareUpgradePending(ctx context.Context, mac shared.MAC) (eventType string, rebootConsumed bool, exists bool, err error)
}

// Config bundles the dependencies. All non-nil at production wiring.
type Config struct {
	Pool        *pgxpool.Pool
	Store       Store
	Client      *client.Service
	ClientStore client.Store
	Webhook     WebhookSink
	Websocket   WebsocketSink
	Push        PushSink
	// InfraCache is optional — the shasta.infra_disable handler uses
	// it to flip the `enabled` flag in Redis. Nil-safe in degraded
	// modes / tests.
	InfraCache InfraCacheSink
	// FirmwareCache is optional — used to track firmware upgrade state
	// for reboot correlation. Nil-safe in degraded modes / tests.
	FirmwareCache FirmwareTrackerCache
	// CGWMode — when true, the notification flow suppresses
	// client.join / client.leave because topology handles them.
	CGWMode bool
}

// Service is the public façade.
type Service struct {
	cfg Config
}

// NewService validates and constructs.
func NewService(cfg Config) (*Service, error) {
	if cfg.Pool == nil {
		return nil, errors.New("events: pool required")
	}
	if cfg.Store == nil {
		return nil, errors.New("events: store required")
	}
	if cfg.Client == nil {
		return nil, errors.New("events: client service required")
	}
	if cfg.ClientStore == nil {
		return nil, errors.New("events: client store required")
	}
	// Webhook/Websocket/Push may be nil in degraded-mode tests.
	return &Service{cfg: cfg}, nil
}

// ----------------------------------------------------------------
// UE events (client.join / client.leave / client.migrate / etc.)
// ----------------------------------------------------------------

// UEEventInputs bundles the parsed message fields the events flow
// consumes. The notification + topology flow parsers populate this
// before calling ProcessUEEvent.
type UEEventInputs struct {
	Topic        EventTopic
	EventType    client.EventType
	Timestamp    time.Time
	DeviceSerial shared.MAC

	// InfraContext from the connection-time lookup. Non-nil for
	// normal events; ban events go through ProcessUEBanEvent which
	// has its own Inputs type.
	InfraContext infrastructure.Context

	// Builders for the EventDetails. Notification + topology parsers
	// populate this struct directly (the two paths use slightly
	// different schemas).
	BaseInputs client.BaseEventInputs
	AAAInputs  client.AAAInnerPayload

	// EventMeta is the catalog entry (passed-through for description
	// rendering + impact label).
	EventMeta EventMeta
}

// ProcessUEEvent handles UE events (the topology caller pre-fills
// BaseInputs with the topology-specific port + switches fields).
//
// CGW-mode UE skip is the caller's concern — they should not invoke
// this method when CGW_MODE is true and event_type is client.{join,leave}.
func (s *Service) ProcessUEEvent(ctx context.Context, in UEEventInputs) error {
	logger := logging.FromContext(ctx)

	if in.BaseInputs.ClientMAC.IsZero() {
		logger.Warn("UE event missing client MAC", "event_type", string(in.EventType))
		return nil
	}

	// client.leave: backfill ssid/band/channel from realtime/timeline.
	if in.EventType == client.EventClientLeave {
		if err := s.cfg.Client.PopulateClientLeaveData(ctx, &in.BaseInputs, in.InfraContext.Infra.OrgID); err != nil {
			logger.Warn("populate leave data failed (continuing)", "err", err)
		}
	}

	// Build base event details.
	ev := s.cfg.Client.BuildBaseEventDetails(in.BaseInputs, in.EventType, string(in.EventMeta.Impact))
	ev.Timestamp = in.Timestamp
	ev.OrgID = in.InfraContext.Infra.OrgID
	ev.VenueID = in.InfraContext.Infra.VenueID
	ev.InfraID = in.InfraContext.Infra.InfraID

	// Layer AAA details on top.
	aaa := s.cfg.Client.BuildAAADetails(in.AAAInputs, in.EventType)
	ev.AAAServer = aaa.AAAServer
	ev.AAAPort = aaa.AAAPort
	ev.AAARTT = aaa.AAARTT
	ev.AAAUsername = aaa.AAAUsername
	ev.AAAReplyMsg = aaa.AAAReplyMsg
	ev.AAAAttributes = aaa.AAAAttributes
	ev.AAAVlanID = aaa.AAAVlanID

	// Wired-on-switch: render the switches JSON the realtime row
	// carries. Python topology.py:366-375. Only fires for the
	// topology flow on Switch infras for client.join.
	if in.Topic == TopicTopology && in.InfraContext.Infra.InfraCategory == 2 {
		client.AttachWiredSwitchPayload(&ev)
	}

	// Validate (or skip — banned/unbanned go through ProcessUEBanEvent).
	isValid := true
	if _, skip := client.SkipValidationEvents[in.EventType]; !skip {
		ok, err := s.cfg.Client.ValidateEvent(ctx, &ev)
		if err != nil {
			return fmt.Errorf("events: validate UE: %w", err)
		}
		isValid = ok
	}

	skipRealtime := false
	if _, skip := client.SkipRealtimeEvents[in.EventType]; skip {
		skipRealtime = true
	}

	// IP mapping + PAN/PSK updates fire only on a valid client.join.
	if isValid && in.EventType == client.EventClientJoin {
		if err := s.processClientJoinEnrichment(ctx, &ev, &in); err != nil {
			logger.Warn("client.join enrichment failed (continuing)", "err", err)
		}
	}

	// Stale-client.join: skip timeline + websocket but still UPSERT
	// realtime so the ON CONFLICT clears is_stale.
	staleJoin := in.EventType == client.EventClientJoin && ev.IsStale
	if staleJoin {
		logger.Info("client.join on stale client - skipping timeline + websocket",
			"mac", ev.MAC.String(),
			"device", ev.DeviceSerial.String(),
		)
	}

	// All UE writes share one tx so partial failure rolls back cleanly.
	tx, err := s.cfg.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("events: begin tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(ctx)
		}
	}()

	// Timeline INSERT (skipped for stale client.join, and skipped
	// for invalid events).
	clientStore, ok := s.cfg.ClientStore.(interface {
		InsertClientEvent(context.Context, pgx.Tx, *client.EventDetails) error
		UpsertClientRealtime(context.Context, pgx.Tx, *client.EventDetails) error
	})
	if !ok {
		return errors.New("events: client store missing InsertClientEvent/UpsertClientRealtime")
	}
	if isValid && !staleJoin {
		if err := clientStore.InsertClientEvent(ctx, tx, &ev); err != nil {
			return fmt.Errorf("events: timeline insert: %w", err)
		}
	}

	// Realtime UPSERT — always runs for valid events. The ON CONFLICT
	// clause clears is_stale, which is what un-stales the client.
	if isValid && !skipRealtime {
		if err := clientStore.UpsertClientRealtime(ctx, tx, &ev); err != nil {
			return fmt.Errorf("events: realtime upsert: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("events: commit: %w", err)
	}
	committed = true

	// Websocket fan-out (skipped on stale + invalid).
	if isValid && !staleJoin && s.cfg.Websocket != nil {
		s.fireWebsocket(ctx, &ev, in.InfraContext)
	}

	logger.Debug("UE event processed",
		"event_type", string(ev.EventType),
		"mac", ev.MAC.String(),
		"valid", isValid,
		"stale", staleJoin,
	)
	return nil
}

// processClientJoinEnrichment runs the client.join-only side effects:
// IP mapping check (emits webhook on IP change) + PAN/PSK last-used
// updates + first-time-client webhook (topology flow only).
func (s *Service) processClientJoinEnrichment(ctx context.Context, ev *client.EventDetails, in *UEEventInputs) error {
	// IP mapping. ip change → emit pipeline.client.ip_change webhook.
	if s.cfg.Webhook != nil {
		var currentIP string
		if len(ev.IPv4Addresses) > 0 {
			currentIP = ev.IPv4Addresses[0]
		}
		mapping, err := s.cfg.Client.ProcessIPMapping(ctx, ev.MAC, ev.OrgID, ev.VenueID, ev.AAAUsername, currentIP)
		if err != nil {
			return fmt.Errorf("ip mapping: %w", err)
		}
		if mapping.IPChanged {
			// pipeline.client.ip_change is a pipeline-raised event;
			// catalog entry lives in cloudEventsJSON, not the AP side.
			meta, _ := LookupCloudEvent("pipeline.client.ip_change")
			if err := s.fireIPChangeWebhook(ctx, ev, in.InfraContext, meta, mapping); err != nil {
				return fmt.Errorf("ip change webhook: %w", err)
			}
		}
	}

	// First-time-client webhook (topology flow only). Python
	// topology.py:416-446 emits a `client.join` event webhook the
	// first time a never-seen client appears.
	if s.cfg.Webhook != nil && in.Topic == TopicTopology && ev.IsFirstTimeClient {
		if meta, ok := LookupAPEvent(string(client.EventClientJoin)); ok {
			if err := s.fireFirstTimeClientWebhook(ctx, ev, in.InfraContext, meta); err != nil {
				// Best-effort — log but don't roll back the timeline.
				logging.FromContext(ctx).Warn("first-time client webhook failed", "err", err)
			}
		}
	}

	// PAN / PSK updates. Folded into the existing tx for atomicity.
	// Best-effort semantics — not the source of truth.
	if ev.PanID != nil {
		if err := s.cfg.Store.UpdatePANLastLogin(ctx, nil, *ev.PanID, ev.Timestamp); err != nil {
			return fmt.Errorf("pan update: %w", err)
		}
	}
	if ev.PskID != nil {
		if err := s.cfg.Store.UpdatePSKLastUsedAt(ctx, nil, *ev.PskID, ev.Timestamp); err != nil {
			return fmt.Errorf("psk update: %w", err)
		}
	}
	return nil
}

// fireWebsocket builds a WebsocketEventDetails from the current
// EventDetails and dispatches via the Websocket sink.
func (s *Service) fireWebsocket(ctx context.Context, ev *client.EventDetails, infraCtx infrastructure.Context) {
	ws := delivery.WebsocketEventDetails{
		EventType:    string(ev.EventType),
		OrgID:        ev.OrgID.Int64(),
		VenueID:      ev.VenueID.Int64(),
		DeviceSerial: ev.DeviceSerial.String(),
		MAC:          ev.MAC.ColonForm(),
		SSID:         ev.SSID,
		Band:         ev.Band,
		Channel:      ev.Channel,
		Vendor:       ev.Vendor,
		Timestamp:    ev.Timestamp.Format(time.RFC3339),
		PayloadJSON:  ev.Payload,
	}
	if ev.RSSI != nil {
		ws.RSSI = *ev.RSSI
	}
	meta := delivery.WebsocketInfraMeta{
		InfraID:   infraCtx.Infra.InfraID.Int64(),
		InfraName: infraCtx.Infra.InfraName,
		VenueName: infraCtx.Infra.VenueName,
	}
	_ = s.cfg.Websocket.Send(ctx, ws, meta)
}

// fireIPChangeWebhook builds and sends the pipeline.client.ip_change
// webhook.
func (s *Service) fireIPChangeWebhook(
	ctx context.Context,
	ev *client.EventDetails,
	infraCtx infrastructure.Context,
	meta EventMeta,
	mapping client.ProcessIPMappingResult,
) error {
	wh := buildEventWebhookJSON(meta, ev.Timestamp, mapping.Description)
	payload := wh["payload"].(map[string]any)

	payload["org"] = map[string]any{
		"id":   infraCtx.Infra.OrgID.Int64(),
		"name": infraCtx.Infra.OrgName,
	}
	payload["venue"] = map[string]any{
		"id":   infraCtx.Infra.VenueID.Int64(),
		"name": infraCtx.Infra.VenueName,
	}
	payload["infra"] = map[string]any{
		"id":     infraCtx.Infra.InfraID.Int64(),
		"name":   infraCtx.Infra.InfraName,
		"type":   infraTypeFor(infraCtx.Infra.InfraCategory),
		"mac":    ev.DeviceSerial.String(),
		"model":  infraCtx.Infra.InfraType,
		"serial": infraCtx.Infra.InfraSerial,
	}

	inner := map[string]any{
		"old_ipaddress": mapping.OldIPv4,
		"new_ipaddress": mapping.NewIPv4,
		"identity":      mapping.Identity,
		"ssid":          ev.SSID,
	}
	decorateEventWebhookPayload(payload, "pipeline.client.ip_change", inner)

	body, err := gojson.Marshal(wh)
	if err != nil {
		return err
	}
	return s.cfg.Webhook.Send(ctx, ev.OrgID.Int64(), body, "pipeline.client.ip_change")
}

// fireFirstTimeClientWebhook builds and sends the client.join event
// webhook for never-before-seen clients (Python topology.py:416-446).
// Catalog entry supplies display_name + impact; description is the
// generated event description; the inner payload carries the
// client-identity bundle Python stamps under payload.client.
func (s *Service) fireFirstTimeClientWebhook(
	ctx context.Context,
	ev *client.EventDetails,
	infraCtx infrastructure.Context,
	meta EventMeta,
) error {
	description := RenderDescription(string(client.EventClientJoin), meta, map[string]any{
		"mac":             ev.MAC.ColonForm(),
		"ssid":            ev.SSID,
		"band":            ev.Band,
		"connection_type": ev.ClientType,
	})
	wh := buildEventWebhookJSON(meta, ev.Timestamp, description)
	payload := wh["payload"].(map[string]any)

	payload["org"] = map[string]any{
		"id":   infraCtx.Infra.OrgID.Int64(),
		"name": infraCtx.Infra.OrgName,
	}
	payload["venue"] = map[string]any{
		"id":   infraCtx.Infra.VenueID.Int64(),
		"name": infraCtx.Infra.VenueName,
	}
	payload["infra"] = map[string]any{
		"id":     infraCtx.Infra.InfraID.Int64(),
		"name":   infraCtx.Infra.InfraName,
		"type":   infraTypeFor(infraCtx.Infra.InfraCategory),
		"mac":    ev.DeviceSerial.String(),
		"model":  infraCtx.Infra.InfraType,
		"serial": infraCtx.Infra.InfraSerial,
	}

	clientBlock := map[string]any{
		"mac":             ev.MAC.ColonForm(),
		"vendor":          ev.Vendor,
		"ssid":            ev.SSID,
		"band":            ev.Band,
		"connection_type": ev.ClientType,
	}
	if len(ev.IPv4Addresses) > 0 {
		clientBlock["ipaddress"] = ev.IPv4Addresses[0]
	}
	payload["client"] = clientBlock

	body, err := gojson.Marshal(wh)
	if err != nil {
		return err
	}
	return s.cfg.Webhook.Send(ctx, ev.OrgID.Int64(), body, string(client.EventClientJoin))
}

// buildEventWebhookJSON renders the minimal event webhook envelope.
// Per-event-type fields and org/venue/infra blocks are layered on by
// the callers; this builder does NOT copy the inbound inner_payload.
func buildEventWebhookJSON(
	meta EventMeta,
	timestamp time.Time,
	description string,
) map[string]any {
	return map[string]any{
		"type":      "event",
		"timestamp": timestamp.UTC().Format("2006-01-02 15:04:05"),
		"payload": map[string]any{
			"display_name": meta.DisplayName,
			"description":  description,
			"severity":     strings.ToLower(string(meta.Impact)),
		},
	}
}

// decorateEventWebhookPayload stamps event-type-specific fields onto
// the outbound webhook payload, mirroring the per-type branches in
// webhooks_service.generate_events_webhook_json_payload.
//
// inner is the inbound inner_payload (read-only source for stamping).
// payload is the outbound payload map (mutated in place).
func decorateEventWebhookPayload(payload map[string]any, eventType string, inner map[string]any) {
	switch eventType {
	case "shasta.ping", "shasta.trace_route", "shasta.dns_lookup":
		if result, ok := inner["result"].(map[string]any); ok {
			payload["error"] = result["error"]
			payload["result"] = result["result"]
		}
		payload["uuid"] = inner["uuid"]

	case "wired.carrier-up":
		payload["carrier"] = 1
		payload["link"] = "up"
		if v, ok := inner["speed"]; ok {
			payload["speed"] = v
		}
		if v, ok := inner["duplex"]; ok {
			payload["duplex"] = v
		}

	case "wired.carrier-down":
		payload["carrier"] = 0
		payload["link"] = "down"
		payload["speed"] = "unknown"
		payload["duplex"] = "unknown"

	case "pipeline.client.ip_change":
		payload["previous_client_IP"] = inner["old_ipaddress"]
		payload["current_client_IP"] = inner["new_ipaddress"]
		payload["identity"] = inner["identity"]
		payload["network_name"] = inner["ssid"]

	case "pipeline.unit.boot-up":
		reasonRaw, _ := inner["reason"].(string)
		payload["reason"] = mapRebootReason(reasonRaw)
	}
}

// mapRebootReason implements Python's reboot_reason_map lookup with
// the "shasta-wd" prefix carry-over: the prefix maps to its canonical
// label and any trailing detail is appended after a colon.
func mapRebootReason(raw string) string {
	lower := strings.ToLower(raw)
	if strings.HasPrefix(lower, "shasta-wd") {
		mapped := RebootReason("shasta-wd")
		extra := strings.TrimSpace(raw[len("shasta-wd"):])
		if extra != "" {
			return mapped + ": " + extra
		}
		return mapped
	}
	return RebootReason(lower)
}

// ----------------------------------------------------------------
// UE ban events (shasta.client.banned / shasta.client.unbanned)
// ----------------------------------------------------------------

// UEBanInputs bundles the parsed message fields for ban events.
type UEBanInputs struct {
	EventType        client.EventType
	Timestamp        time.Time
	OrgID            shared.OrgID
	MAC              shared.MAC
	SSID             string
	InnerPayloadJSON []byte
	EventMeta        EventMeta
}

// ProcessUEBanEvent does a single-row INSERT for ban events. No
// realtime, no websocket, no webhook.
func (s *Service) ProcessUEBanEvent(ctx context.Context, in UEBanInputs) error {
	logger := logging.FromContext(ctx)

	if in.MAC.IsZero() {
		logger.Warn("UE ban event missing MAC", "event_type", string(in.EventType))
		return nil
	}
	if in.OrgID == 0 {
		logger.Warn("UE ban event missing org_id", "event_type", string(in.EventType))
		return nil
	}

	ev := s.cfg.Client.BuildBanEventDetails(client.BanEventInputs{
		OrgID:            in.OrgID,
		MAC:              in.MAC,
		Timestamp:        in.Timestamp,
		SSID:             in.SSID,
		InnerPayloadJSON: in.InnerPayloadJSON,
	}, in.EventType, string(in.EventMeta.Impact))

	tx, err := s.cfg.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("events: ban begin tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(ctx)
		}
	}()

	clientStore, ok := s.cfg.ClientStore.(interface {
		InsertClientEvent(context.Context, pgx.Tx, *client.EventDetails) error
	})
	if !ok {
		return errors.New("events: client store missing InsertClientEvent")
	}
	if err := clientStore.InsertClientEvent(ctx, tx, &ev); err != nil {
		return fmt.Errorf("events: ban timeline insert: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("events: ban commit: %w", err)
	}
	committed = true

	logger.Debug("UE ban event processed",
		"event_type", string(in.EventType),
		"mac", in.MAC.ColonForm(),
		"org_id", in.OrgID.Int64(),
	)
	return nil
}

// ----------------------------------------------------------------
// GW logs (log / crashlog / rebootlog)
// ----------------------------------------------------------------

// GWLogInputs is the bundle for the GW-logs branch.
type GWLogInputs struct {
	Timestamp    time.Time
	DeviceSerial shared.MAC
	OrgID        shared.OrgID
	VenueID      shared.VenueID
	InfraID      shared.InfraID
	EventType    string // "log" | "crashlog" | "rebootlog"
	Severity     string
	UUID         string
	Log          string
}

// ProcessGWLogsEvent does a single-row INSERT into device_logs.
func (s *Service) ProcessGWLogsEvent(ctx context.Context, in GWLogInputs) error {
	logger := logging.FromContext(ctx)
	logType, ok := IsGWLog(in.EventType)
	if !ok {
		logger.Warn("not a GW-logs event_type", "event_type", in.EventType)
		return nil
	}

	tx, err := s.cfg.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("events: gw begin tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(ctx)
		}
	}()

	if err := s.cfg.Store.InsertGWLog(ctx, tx, GWLogRow{
		Timestamp:    in.Timestamp,
		DeviceSerial: in.DeviceSerial,
		OrgID:        in.OrgID,
		VenueID:      in.VenueID,
		InfraID:      in.InfraID,
		LogType:      logType,
		EventType:    in.EventType,
		Severity:     in.Severity,
		UUID:         in.UUID,
		Log:          in.Log,
	}); err != nil {
		return fmt.Errorf("events: gw insert: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("events: gw commit: %w", err)
	}
	committed = true

	logger.Info("device log inserted",
		"device_serial", in.DeviceSerial.String(),
		"event_type", in.EventType,
	)
	return nil
}

// ----------------------------------------------------------------
// Standard events
// ----------------------------------------------------------------

// StandardEventInputs is the bundle the notification flow assembles
// before calling ProcessStandardEvent.
type StandardEventInputs struct {
	Topic        EventTopic
	EventType    string
	Timestamp    time.Time
	DeviceSerial shared.MAC // empty when payload.serial absent (venue-only path)

	// InfraContext for device-anchored events. Zero value for
	// venue-only events (the orgs branch).
	InfraContext infrastructure.Context

	// InnerPayloadJSON is the decoded inner_payload as raw bytes.
	// Used as the events.payload column value.
	InnerPayloadJSON []byte

	// Optional fields read by the various branches.
	FirmwareVersion string
	ScheduleID      string
	DhcpVSI         string

	// VenueOrgs is populated for the orgs-only path. When non-empty
	// triggers _process_venue_events. Each entry carries org_id +
	// list of venue_ids.
	VenueOrgs []VenueOrg

	EventMeta EventMeta
}

// VenueOrg is one entry in payload.orgs — a list of venues keyed
// by org.
type VenueOrg struct {
	OrgID    shared.OrgID
	VenueIDs []int64
}

// firmwareScheduleEvents are the event types that bypass the events
// table entirely and just emit a schedule webhook.
var firmwareScheduleEvents = map[string]struct{}{
	"shasta.firmware_schedule_created":  {},
	"shasta.firmware_schedule_started":  {},
	"shasta.firmware_schedule_finished": {},
}

// webhookOnlyEvents are the event types that fire only a webhook,
// no DB write.
var webhookOnlyEvents = map[string]struct{}{
	"shasta.ping":        {},
	"shasta.trace_route": {},
	"shasta.dns_lookup":  {},
}

// deviceWebhookEvents — AP-side events that fire webhooks after the
// timeline insert.
var deviceWebhookEvents = map[string]struct{}{
	"wired.carrier-up":      {},
	"wired.carrier-down":    {},
	"stp.loop-detected":     {},
	"stp.loop-cleared":      {},
	"stp.state-change":      {},
	"rstp.loop-detected":    {},
	"rstp.loop-cleared":     {},
	"rstp.state-change":     {},
	"pipeline.unit.boot-up": {},
}

// InfraDisableInputs carries the fields HandleInfraDisable consumes.
// Built by the notification flow before dispatch.
type InfraDisableInputs struct {
	DeviceSerial shared.MAC
	InfraID      shared.InfraID
	// InfraCategory is the cached value; 1=AP, 2=Switch.
	InfraCategory int
	// IsEnabled reflects the inbound payload's `is_enabled` field
	// (note the spelling — Python checks `is_enabled` for the
	// disconnect path).
	IsEnabled bool
	// IsEnable reflects the inbound payload's `is_enable` field. The
	// Python predecessor uses both spellings on different lines; we
	// preserve the same behavior so downstream consumers see the
	// same Redis flag value and inner_payload field as before.
	IsEnable  bool
	Timestamp time.Time
}

// HandleInfraDisable runs the side effects Python's notification flow
// applies before standard event dispatch when event_type ==
// "shasta.infra_disable" (notification.py:298-310). Three actions:
//
//  1. When IsEnabled is false: cascade-disconnect connected clients
//     for this infra (AP or Switch path) and ack every open
//     alarm/ticket alert for the infra_id.
//  2. Always: stamp the `enabled` field on Redis hash <device_serial>
//     with str(IsEnable).lower() — note this uses IsEnable (no `d`),
//     mirroring Python's mixed naming.
//
// Step 3 in Python — overriding event_metadata's display_name/impact —
// is the caller's concern (notification.processEventsCategory) since
// that struct is built before this method is invoked.
//
// Errors from the Redis step are logged and swallowed; the DB cascade
// runs in its own tx and returns errors so the notification flow can
// log + continue (matching Python's "swallow on event_type-level
// failures" behavior).
func (s *Service) HandleInfraDisable(ctx context.Context, in InfraDisableInputs) error {
	logger := logging.FromContext(ctx)

	if !in.IsEnabled {
		tx, err := s.cfg.Pool.BeginTx(ctx, pgx.TxOptions{})
		if err != nil {
			return fmt.Errorf("events: infra_disable begin tx: %w", err)
		}
		committed := false
		defer func() {
			if !committed {
				_ = tx.Rollback(ctx)
			}
		}()

		// Cascade by infra category. Default to AP path when category
		// is missing (1) — matches Python's ternary which treats
		// non-2 as AP.
		if in.InfraCategory == 2 {
			if err := s.cfg.Store.DisconnectSwitchClientsForInfra(ctx, tx, in.DeviceSerial); err != nil {
				return fmt.Errorf("events: infra_disable switch cascade: %w", err)
			}
		} else {
			if err := s.cfg.Store.DisconnectAPClientsForInfra(ctx, tx, in.DeviceSerial); err != nil {
				return fmt.Errorf("events: infra_disable ap cascade: %w", err)
			}
		}

		if err := s.cfg.Store.AckInfraAlerts(ctx, tx, in.InfraID, in.Timestamp); err != nil {
			return fmt.Errorf("events: infra_disable alerts ack: %w", err)
		}

		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("events: infra_disable commit: %w", err)
		}
		committed = true
		logger.Debug("infra_disable side-effects committed",
			"infra_id", in.InfraID.Int64(),
			"category", in.InfraCategory,
		)
	}

	// Always stamp the enabled flag — fires even when IsEnabled is
	// already true (e.g. an explicit re-enable).
	if s.cfg.InfraCache != nil {
		if err := s.cfg.InfraCache.SetEnabledFlag(ctx, in.DeviceSerial, in.IsEnable); err != nil {
			logger.Warn("infra_disable redis enabled-flag write failed (continuing)",
				"device_serial", in.DeviceSerial.String(),
				"err", err,
			)
		}
	}
	return nil
}

// ProcessStandardEvent dispatches to one of four branches:
//  1. firmware_schedule_{created,started,finished}: webhook-only.
//  2. payload.serial set + webhook-only event: webhook-only.
//  3. payload.serial set: timeline insert + websocket + push + webhook.
//  4. payload.orgs set: bulk venue insert + webhook fan-out.
func (s *Service) ProcessStandardEvent(ctx context.Context, in StandardEventInputs) error {
	logger := logging.FromContext(ctx)

	// Branch 1: firmware schedule events — webhook-only.
	if _, ok := firmwareScheduleEvents[in.EventType]; ok {
		return s.fireScheduleWebhook(ctx, in)
	}

	// Build the base event details.
	baseRow := EventRow{
		Timestamp:   in.Timestamp,
		PayloadJSON: in.InnerPayloadJSON,
		EventType:   in.EventType,
		DisplayName: in.EventMeta.DisplayName,
		Source:      sourceFor(in.Topic),
		Impact:      string(in.EventMeta.Impact),
	}

	// Branch 2/3: device-anchored events.
	if !in.DeviceSerial.IsZero() {
		baseRow.OrgID = in.InfraContext.Infra.OrgID
		baseRow.VenueID = in.InfraContext.Infra.VenueID
		baseRow.DeviceSerial = in.DeviceSerial

		if _, ok := webhookOnlyEvents[in.EventType]; ok {
			return s.fireDeviceWebhookOnly(ctx, in, baseRow)
		}

		// Description is rendered against the inner payload, then
		// injected into baseRow.
		baseRow.Description = renderDescriptionFromInner(in)

		// Insert + commit, then fan out websocket/push/webhook.
		tx, err := s.cfg.Pool.BeginTx(ctx, pgx.TxOptions{})
		if err != nil {
			return fmt.Errorf("events: std begin tx: %w", err)
		}
		committed := false
		defer func() {
			if !committed {
				_ = tx.Rollback(ctx)
			}
		}()

		inserted, err := s.cfg.Store.InsertEvent(ctx, tx, baseRow)
		if err != nil {
			return fmt.Errorf("events: std insert: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("events: std commit: %w", err)
		}
		committed = true

		// Track firmware upgrade events for reboot correlation.
		// Best-effort: failures logged but don't block the fanout.
		s.trackFirmwareEvent(ctx, in)

		s.fireDeviceFanout(ctx, in, baseRow, inserted)
		return nil
	}

	// Branch 4: venue/org events.
	if len(in.VenueOrgs) > 0 {
		return s.processVenueEvents(ctx, in, baseRow)
	}

	logger.Debug("standard event with no anchor (no device, no orgs) — skipping",
		"event_type", in.EventType,
	)
	return nil
}

// renderDescriptionFromInner pulls metadata fields out of the inner
// payload and runs description templating.
func renderDescriptionFromInner(in StandardEventInputs) string {
	if len(in.InnerPayloadJSON) == 0 {
		return RenderDescription(in.EventType, in.EventMeta, map[string]any{})
	}
	var inner map[string]any
	if err := gojson.Unmarshal(in.InnerPayloadJSON, &inner); err != nil {
		return RenderDescription(in.EventType, in.EventMeta, map[string]any{})
	}
	return RenderDescription(in.EventType, in.EventMeta, inner)
}

// sourceFor returns the source attribution label for a topic.
func sourceFor(topic EventTopic) string {
	if topic.IsAPSide() {
		return "AP"
	}
	return "Cloud Web UI"
}

// fireScheduleWebhook emits the firmware-schedule webhook.
func (s *Service) fireScheduleWebhook(ctx context.Context, in StandardEventInputs) error {
	if s.cfg.Webhook == nil {
		return nil
	}

	var inner map[string]any
	_ = gojson.Unmarshal(in.InnerPayloadJSON, &inner)
	if inner == nil {
		inner = map[string]any{}
	}

	// Schedule events are MSP-targeted: msp_id from inner is the
	// authoritative org for the webhook subscriber lookup.
	var orgID int64
	if n, ok := toInt64(inner["msp_id"]); ok {
		orgID = n
	}
	if orgID == 0 {
		orgID = int64(in.InfraContext.Infra.OrgID)
	}
	if orgID == 0 {
		return nil
	}

	// Resolve org display_name (matches Python's per-publish SELECT).
	orgName, _ := s.cfg.Webhook.LookupOrgDisplayName(ctx, orgID)

	desc := renderDescriptionFromInner(in)
	wh := buildEventWebhookJSON(in.EventMeta, in.Timestamp, desc)
	payload := wh["payload"].(map[string]any)

	payload["org"] = map[string]any{
		"id":   orgID,
		"name": orgName,
	}
	// Python always stamps firmware_version + schedule_id (even when
	// nil); scheduled_date is only stamped when truthy.
	payload["firmware_version"] = inner["firmware_version"]
	payload["schedule_id"] = inner["schedule_id"]
	if v, ok := inner["scheduled_date"]; ok && v != nil && v != "" {
		payload["scheduled_date"] = v
	}
	payload["status"] = inner["status"]
	payload["schedule_name"] = inner["schedule_name"]

	body, err := gojson.Marshal(wh)
	if err != nil {
		return err
	}
	return s.cfg.Webhook.Send(ctx, orgID, body, in.EventType)
}

// fireDeviceWebhookOnly handles shasta.{ping,trace_route,dns_lookup}.
func (s *Service) fireDeviceWebhookOnly(ctx context.Context, in StandardEventInputs, base EventRow) error {
	if s.cfg.Webhook == nil {
		return nil
	}
	desc := renderDescriptionFromInner(in)
	var inner map[string]any
	_ = gojson.Unmarshal(in.InnerPayloadJSON, &inner)
	if inner == nil {
		inner = map[string]any{}
	}
	// These are marked as type="command" with error/result/uuid
	// pulled out of inner.result.
	wh := map[string]any{
		"type":      "command",
		"timestamp": in.Timestamp.UTC().Format("2006-01-02 15:04:05"),
	}
	payload := map[string]any{
		"display_name": in.EventMeta.DisplayName,
		"description":  desc,
		"severity":     strings.ToLower(string(in.EventMeta.Impact)),
		"uuid":         inner["uuid"],
	}
	if result, ok := inner["result"].(map[string]any); ok {
		payload["error"] = result["error"]
		payload["result"] = result["result"]
	}
	wh["payload"] = payload

	body, err := gojson.Marshal(wh)
	if err != nil {
		return err
	}
	return s.cfg.Webhook.Send(ctx, base.OrgID.Int64(), body, in.EventType)
}

// fireDeviceFanout dispatches the post-insert effects: websocket
// realtime, push notification, conditional webhook.
func (s *Service) fireDeviceFanout(ctx context.Context, in StandardEventInputs, base EventRow, inserted InsertedEvent) {
	logger := logging.FromContext(ctx)

	// Websocket fan-out for stp / wired.carrier-* / etc.
	if s.cfg.Websocket != nil {
		ws := delivery.WebsocketEventDetails{
			EventType:    in.EventType,
			OrgID:        base.OrgID.Int64(),
			VenueID:      base.VenueID.Int64(),
			DeviceSerial: base.DeviceSerial.String(),
			Timestamp:    in.Timestamp.Format(time.RFC3339),
			PayloadJSON:  in.InnerPayloadJSON,
		}
		meta := delivery.WebsocketInfraMeta{
			InfraID:   in.InfraContext.Infra.InfraID.Int64(),
			InfraName: in.InfraContext.Infra.InfraName,
			VenueName: in.InfraContext.Infra.VenueName,
		}
		_ = s.cfg.Websocket.Send(ctx, ws, meta)
	}

	// Push notification — gated by enable_push_notification on the
	// catalog entry.
	if s.cfg.Push != nil && in.EventMeta.EnablePushNotification {
		impact := impactToInt(in.EventMeta.Impact)
		_ = s.cfg.Push.Send(ctx, delivery.PushPayload{
			DeviceSerial: base.DeviceSerial.String(),
			OrgID:        base.OrgID.Int64(),
			OrgName:      in.InfraContext.Infra.OrgName,
			VenueID:      base.VenueID.Int64(),
			VenueName:    in.InfraContext.Infra.VenueName,
			InfraID:      in.InfraContext.Infra.InfraID.Int64(),
			InfraName:    in.InfraContext.Infra.InfraName,
			Title:        in.EventMeta.PushNotificationTitle,
			Description:  in.EventMeta.PushNotificationDescr,
			Impact:       impact,
			Timestamp:    in.Timestamp,
		})
	}

	// Webhook fan-out for cloud topic OR specific device events.
	if s.shouldFireDeviceWebhook(in.Topic, in.EventType) && s.cfg.Webhook != nil {
		if err := s.fireDeviceWebhook(ctx, in, base, inserted); err != nil {
			logger.Warn("device webhook fan-out failed (continuing)", "err", err)
		}
	}
}

// trackFirmwareEvent tracks firmware update success/failure events for
// reboot correlation. Creates or updates a Redis key with TTL that the
// state service uses to identify firmware-related reboots.
func (s *Service) trackFirmwareEvent(ctx context.Context, in StandardEventInputs) {
	if s.cfg.FirmwareCache == nil {
		return
	}

	// Only track firmware success and failure events
	if in.EventType != "shasta.firmware_update_success" && in.EventType != "shasta.firmware_update_failure" {
		return
	}

	logger := logging.FromContext(ctx)

	// Determine event type for tracking
	eventType := "success"
	if in.EventType == "shasta.firmware_update_failure" {
		eventType = "failure"
	}

	// Check if there's already a pending firmware upgrade
	existingEventType, rebootConsumed, exists, err := s.cfg.FirmwareCache.GetFirmwareUpgradePending(ctx, in.DeviceSerial)
	if err != nil {
		logger.Warn("failed to check existing firmware upgrade pending (continuing)",
			"device_serial", in.DeviceSerial.String(),
			"event_type", in.EventType,
			"err", err,
		)
		return
	}

	// If key exists and reboot was consumed, this is a new upgrade cycle - reset flag
	// If key doesn't exist, create new entry with reboot_consumed = false
	// If key exists and reboot not consumed, update with new event type and reset flag
	resetRebootConsumed := false // Default for new entries
	if exists {
		resetRebootConsumed = false // Always reset to false for new firmware event
		logger.Debug("updating existing firmware upgrade pending",
			"device_serial", in.DeviceSerial.String(),
			"previous_event_type", existingEventType,
			"previous_reboot_consumed", rebootConsumed,
			"new_event_type", eventType,
		)
	} else {
		logger.Debug("creating firmware upgrade pending marker",
			"device_serial", in.DeviceSerial.String(),
			"event_type", eventType,
		)
	}

	// Set or update the firmware upgrade pending key with the event timestamp
	if err := s.cfg.FirmwareCache.SetFirmwareUpgradePending(ctx, in.DeviceSerial, eventType, resetRebootConsumed, in.Timestamp); err != nil {
		logger.Warn("failed to set firmware upgrade pending (continuing)",
			"device_serial", in.DeviceSerial.String(),
			"event_type", eventType,
			"err", err,
		)
		return
	}

	logger.Info("firmware upgrade pending marker set",
		"device_serial", in.DeviceSerial.String(),
		"event_type", eventType,
		"firmware_event_type", in.EventType,
	)
}

// shouldFireDeviceWebhook reports whether the (topic, eventType)
// pair should fire a device webhook. cloud_event_queue (except
// infra_disable) always triggers; AP-side topics only trigger for
// the explicit allow-list.
func (s *Service) shouldFireDeviceWebhook(topic EventTopic, eventType string) bool {
	if topic == TopicCloudEventQueue && eventType != "shasta.infra_disable" {
		return true
	}
	// AP-side device webhooks: only device_event_queue and
	// infra_realtime. topology is handled by its own flow.
	if topic == TopicDeviceEventQueue || topic == TopicInfraRealtime {
		_, ok := deviceWebhookEvents[eventType]
		return ok
	}
	return false
}

// fireDeviceWebhook builds and sends one webhook for an inserted
// event row.
func (s *Service) fireDeviceWebhook(ctx context.Context, in StandardEventInputs, base EventRow, inserted InsertedEvent) error {
	desc := renderDescriptionFromInner(in)

	var inner map[string]any
	_ = gojson.Unmarshal(in.InnerPayloadJSON, &inner)
	if inner == nil {
		inner = map[string]any{}
	}

	// wired.carrier-down: require a prior carrier-up to suppress the
	// webhook when no baseline exists. Speed/duplex are stamped as
	// "unknown" by decorateEventWebhookPayload regardless of prior.
	if in.EventType == "wired.carrier-down" {
		prior, _ := s.cfg.Webhook.LookupWiredCarrierUpPayload(ctx, base.DeviceSerial.String())
		if prior == nil {
			return nil
		}
	}

	// Use display_name1 when payload.venue_event is true.
	displayName := in.EventMeta.DisplayName
	if venueEvent, _ := inner["venue_event"].(bool); venueEvent && in.EventMeta.DisplayName1 != "" {
		displayName = in.EventMeta.DisplayName1
	}
	metaCopy := in.EventMeta
	metaCopy.DisplayName = displayName

	wh := buildEventWebhookJSON(metaCopy, in.Timestamp, desc)
	payload := wh["payload"].(map[string]any)

	// org/venue/infra blocks from InfraContext (no additional SELECT).
	payload["org"] = map[string]any{
		"id":   in.InfraContext.Infra.OrgID.Int64(),
		"name": in.InfraContext.Infra.OrgName,
	}
	payload["venue"] = map[string]any{
		"id":   in.InfraContext.Infra.VenueID.Int64(),
		"name": in.InfraContext.Infra.VenueName,
	}
	infra := map[string]any{
		"id":     in.InfraContext.Infra.InfraID.Int64(),
		"name":   in.InfraContext.Infra.InfraName,
		"type":   infraTypeFor(in.InfraContext.Infra.InfraCategory),
		"mac":    in.DeviceSerial.String(),
		"model":  in.InfraContext.Infra.InfraType,
		"serial": in.InfraContext.Infra.InfraSerial,
	}
	if in.EventType == "shasta.initialize" && in.DhcpVSI != "" {
		var dhcp any
		if err := gojson.Unmarshal([]byte(in.DhcpVSI), &dhcp); err == nil {
			infra["dhcp-vsi"] = dhcp
		}
	}
	payload["infra"] = infra

	// status for venue events.
	if venueEvent, _ := inner["venue_event"].(bool); venueEvent {
		payload["status"] = inner["status"]
	}

	// firmware_version / schedule_id when populated.
	if in.FirmwareVersion != "" {
		payload["firmware_version"] = in.FirmwareVersion
	}
	if in.ScheduleID != "" {
		payload["schedule_id"] = in.ScheduleID
	}

	// Per-event-type field stamping.
	decorateEventWebhookPayload(payload, in.EventType, inner)

	body, err := gojson.Marshal(wh)
	if err != nil {
		return err
	}
	return s.cfg.Webhook.Send(ctx, base.OrgID.Int64(), body, in.EventType)
}

// processVenueEvents handles the orgs-array branch. One INSERT per
// venue id listed across all orgs.
func (s *Service) processVenueEvents(ctx context.Context, in StandardEventInputs, base EventRow) error {
	logger := logging.FromContext(ctx)

	// Collect all venue ids from all orgs.
	venueIDs := make([]int64, 0)
	for _, org := range in.VenueOrgs {
		venueIDs = append(venueIDs, org.VenueIDs...)
	}
	if len(venueIDs) == 0 {
		return nil
	}

	venues, err := s.cfg.Store.LookupVenueNames(ctx, venueIDs)
	if err != nil {
		return fmt.Errorf("events: venue lookup: %w", err)
	}
	if len(venues) == 0 {
		return nil
	}

	// Build per-venue rows.
	var basePayload map[string]any
	_ = gojson.Unmarshal(in.InnerPayloadJSON, &basePayload)
	if basePayload == nil {
		basePayload = map[string]any{}
	}

	rows := make([]EventRow, 0, len(venues))
	for _, v := range venues {
		row := base
		row.VenueID = shared.VenueID(v.ID)
		// Each venue row has device_serial=NULL and the venue's
		// payload gets venue_id+venue_name layered onto a COPY of
		// the base inner payload.
		row.DeviceSerial = shared.MAC{}
		venuePayload := make(map[string]any, len(basePayload)+2)
		for k, val := range basePayload {
			venuePayload[k] = val
		}
		venuePayload["venue_id"] = v.ID
		venuePayload["venue_name"] = v.Name
		buf, _ := gojson.Marshal(venuePayload)
		row.PayloadJSON = buf
		rows = append(rows, row)
	}

	tx, err := s.cfg.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("events: venue begin tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(ctx)
		}
	}()

	inserted, err := s.cfg.Store.BulkInsertVenueEvents(ctx, tx, rows)
	if err != nil {
		return fmt.Errorf("events: venue bulk insert: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("events: venue commit: %w", err)
	}
	committed = true

	logger.Debug("venue events processed", "count", len(inserted))
	return nil
}

// impactToInt translates the catalog Impact label to the integer
// severity the push payload uses (Minor=0, Major=1, Critical=2).
// Returns 99 (sentinel) for unknown — push encoder treats that as
// "unknown" → JSON null.
func impactToInt(im Impact) int {
	switch im {
	case ImpactMinor:
		return 0
	case ImpactMajor:
		return 1
	case ImpactCritical:
		return 2
	}
	return 99
}

// infraTypeFor returns the lowercase "ap" / "switch" used on webhook
// infra payloads:
//
//	"ap" if category == 1 else "switch"
//
// Everything other than category==1 (including 0 / unknown) maps to
// "switch".
func infraTypeFor(category int) string {
	if category == 1 {
		return "ap"
	}
	return "switch"
}

// toInt64 best-effort cast for JSON values that may arrive as
// float64, json.Number, or string.
func toInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case float64:
		return int64(x), true
	case string:
		// Defensive — msp_id is normally an int, but this path
		// keeps us safe if a serializer ever stringifies it.
		var n int64
		_, err := fmt.Sscanf(x, "%d", &n)
		return n, err == nil
	}
	return 0, false
}
