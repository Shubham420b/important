package state

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/alerts"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/infrastructure"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/logging"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/pipeline"
)

// Service orchestrates the state-flow side effects in the following
// sequence:
//
//  1. Resolve infrastructure context (cache → DB, cloud-header overlay).
//  2. Compute uptime delta from cached extras; detect reboot.
//  3. Begin tx; insert infra_stats_history.
//  4. Upsert infra_stats_realtime.
//  5. Upsert device_mapping rows derived from LLDP.
//  6. Update Infrastructure radio_2g/5g/6g + private_ip + uptime.
//  7. Bulk insert SSID stats (APs only).
//  8. Bulk insert port stats (AP or Switch path).
//  9. Replace switch_port_stats_realtime (Switch only).
//  10. Commit tx.
//  11. Update Redis {mac}_stats extras + {mac}_port_statistics.
//  12. Evaluate alerts; insert/update alerts table; produce webhook
//     and push events. (Skipped if venue is not "live", state != 4.)
//  13. If reboot detected, produce a reboot event on the AP-events topic.
//
// Failures inside the tx roll back every state-table write; the
// alerts step is best-effort and runs after commit.
type Service struct {
	pool        *pgxpool.Pool
	store       Store
	cache       Cache
	infra       *infrastructure.Service
	alerts      *alerts.Service
	rebootEvent RebootSink
}

// RebootSink is invoked when the parser detects an uptime regression.
// The transport-side delivery package supplies the implementation;
// the domain stays free of Kafka details.
type RebootSink interface {
	SendReboot(ctx context.Context, p RebootEvent) error
}

// RebootEvent is the payload pushed to the infra_realtime topic on
// reboot. Field set is the `pipeline.unit.boot-up` payload:
// site_venue_id, infra_category_name, reason, serial, payload_epoch.
type RebootEvent struct {
	DeviceSerial  shared.MAC
	OrgID         shared.OrgID
	VenueID       shared.VenueID
	InfraID       shared.InfraID
	SiteVenueID   shared.SiteVenueID
	InfraName     string
	InfraType     string // "AP" | "Switch"
	InfraCategory int    // raw int (1=AP, 2=Switch); kept alongside InfraType for downstream consumers that use either.
	Reason        string // {mac}_stats.reboot_reason → DB.last_reboot_reason → "Unknown"
	Timestamp     int64  // payload epoch (microseconds)
}

// Config bundles the service's dependencies.
type Config struct {
	Pool   *pgxpool.Pool
	Store  Store
	Cache  Cache
	Infra  *infrastructure.Service
	Alerts *alerts.Service
	Reboot RebootSink
}

// NewService validates dependencies and returns a Service.
func NewService(cfg Config) (*Service, error) {
	if cfg.Pool == nil {
		return nil, errors.New("state: pgx pool required")
	}
	if cfg.Store == nil {
		return nil, errors.New("state: store required")
	}
	if cfg.Cache == nil {
		return nil, errors.New("state: cache required")
	}
	if cfg.Infra == nil {
		return nil, errors.New("state: infra service required")
	}
	// Alerts and Reboot may be nil in degraded-mode tests.
	return &Service{
		pool:        cfg.Pool,
		store:       cfg.Store,
		cache:       cfg.Cache,
		infra:       cfg.Infra,
		alerts:      cfg.Alerts,
		rebootEvent: cfg.Reboot,
	}, nil
}

// Process runs the orchestration for one parsed Event.
func (s *Service) Process(ctx context.Context, ev *Event) error {
	if ev == nil {
		return errors.New("state: nil event")
	}
	if ev.DeviceSerial.IsZero() {
		return errors.New("state: empty device serial")
	}

	// Identity discipline (mirror of connection service):
	//   - correlation_id is bound on every line by middleware.
	//   - device_serial appears once on the entry log and once on
	//     each warning/info line that needs it; not bound to context.
	//   - org/venue/infra/name appear once on the "infra context
	//     resolved" line and once on the final summary.
	logger := logging.FromContext(ctx)
	logger.Debug("state flow start",
		"device_serial", ev.DeviceSerial.String(),
		"timestamp", ev.Timestamp.Format(time.RFC3339Nano),
		"payload_epoch", ev.PayloadEpoch,
		"uptime", ev.Uptime,
		"num_radios", ev.NumRadios,
		"num_interfaces", ev.NumInterfaces,
		"num_ssids", ev.NumSSIDs,
		"num_clients", ev.NumWirelessClients,
		"private_ip", ev.PrivateIP,
		"speed_mbps", ev.Speed,
		"uplink_iface", ev.UplinkInterface,
		"aaa_count", len(ev.AAA),
		"ssid_stats", len(ev.SSIDStats),
		"ap_ports", len(ev.APPorts),
		"switch_ports", len(ev.SwitchPorts),
		"device_mappings", len(ev.DeviceMappings),
		"dns_fails", len(ev.HealthcheckDNSUnreachable),
		"has_cloud_header", ev.CloudHeader != nil,
	)

	infraCtx, err := s.infra.GetContext(ctx, ev.DeviceSerial, ev.CloudHeader)
	if err != nil {
		logger.Debug("infra context lookup failed",
			"device_serial", ev.DeviceSerial.String(),
			"err", err,
		)
		return err
	}
	logger.Debug("infra context resolved",
		"device_serial", ev.DeviceSerial.String(),
		"org_id", infraCtx.Infra.OrgID.Int64(),
		"venue_id", infraCtx.Infra.VenueID.Int64(),
		"infra_id", infraCtx.Infra.InfraID.Int64(),
		"infra_name", infraCtx.Infra.InfraName,
		"infra_category", infraCtx.Infra.InfraCategory,
		"venue_state", infraCtx.Infra.VenueState,
	)

	prevExtras, err := s.cache.GetStatsExtras(ctx, ev.DeviceSerial)
	if err != nil {
		// Cache read failures degrade to "no prior uptime" rather than
		// blocking the message — Redis is a hint, not source of truth.
		logger.Warn("redis stats extras read failed (assuming no prior uptime)",
			"device_serial", ev.DeviceSerial.String(),
			"err", err,
		)
		prevExtras = StatsExtras{}
	}
	rebootDetected := prevExtras.Uptime > 0 && ev.Uptime < prevExtras.Uptime
	// uptime_delta semantics (mirror of Python state_service.get_delta_uptime):
	//   - first-ever message (cached uptime == 0): return `uptime` so
	//     the first row carries the entire seen interval, matching Python
	//   - reboot detected (cached > new): return `uptime` (post-boot interval)
	//   - steady state: current - previous
	var uptimeDelta int64
	switch {
	case prevExtras.Uptime == 0:
		uptimeDelta = ev.Uptime
	case rebootDetected:
		uptimeDelta = ev.Uptime
	default:
		uptimeDelta = ev.Uptime - prevExtras.Uptime
	}
	if rebootDetected {
		logger.Info("device reboot detected (uptime regression)",
			"device_serial", ev.DeviceSerial.String(),
			"infra_name", infraCtx.Infra.InfraName,
			"prev_uptime_s", prevExtras.Uptime,
			"new_uptime_s", ev.Uptime,
		)
	}

	// Switch port stats: read prior counter snapshots from Redis,
	// compute deltas in-place on ev.SwitchPorts, and stage the new
	// snapshot to write back after the tx commits. AP ports already
	// arrive pre-deltas in the payload, so they need no Redis lookup.
	var portSnapshot map[string]PortCounters
	if infraCtx.Infra.InfraCategory == int(CategorySwitch) && len(ev.SwitchPorts) > 0 {
		prevPorts, err := s.cache.GetPortStatistics(ctx, ev.DeviceSerial)
		if err != nil {
			// Same degrade as uptime: a cache miss just means no prior
			// snapshot, so first-message deltas stay zero.
			logger.Warn("redis port-statistics read failed (assuming first-seen)",
				"device_serial", ev.DeviceSerial.String(),
				"err", err,
			)
			prevPorts = map[string]PortCounters{}
		}
		portSnapshot = computeSwitchPortDeltas(ev.SwitchPorts, prevPorts)
	}

	dbStart := time.Now()
	if err := s.runDBWrites(ctx, ev, infraCtx, uptimeDelta); err != nil {
		return err
	}
	dbMs := time.Since(dbStart).Milliseconds()
	logger.Debug("database transaction committed", "db_ms", dbMs)

	// Best-effort cache writes after the tx commits.
	cacheStart := time.Now()
	if err := s.cache.SetStatsExtras(ctx, ev.DeviceSerial, StatsExtras{
		Uptime:  ev.Uptime,
		Memory:  string(ev.Memory.JSON),
		Load:    encodeFloats(ev.Load),
		CPULoad: encodeFloats(ev.CPULoad),
		Radios:  combineRadios(ev),
		IPv4:    ev.PrivateIP,
	}); err != nil {
		logger.Warn("redis stats extras update failed (continuing)",
			"device_serial", ev.DeviceSerial.String(),
			"err", err,
		)
	} else {
		logger.Debug("redis stats extras refreshed")
	}
	// Persist the switch-port snapshot so the next message can compute
	// deltas. Best-effort: a Redis failure here just means the next
	// message will see zero deltas (same outcome as cold start).
	if len(portSnapshot) > 0 {
		if err := s.cache.SetPortStatistics(ctx, ev.DeviceSerial, portSnapshot); err != nil {
			logger.Warn("redis port-statistics update failed (continuing)",
				"device_serial", ev.DeviceSerial.String(),
				"err", err,
			)
		} else {
			logger.Debug("redis port-statistics snapshot refreshed",
				"port_count", len(portSnapshot),
			)
		}
	}
	cacheMs := time.Since(cacheStart).Milliseconds()

	// Alerts evaluation. The alerts service owns the venue-state
	// gating, the alarm_config disablement check, and the redis
	// alarm-history sets.
	var alertMs int64
	if s.alerts != nil {
		alertStart := time.Now()
		if err := s.alerts.EvaluateState(ctx, alerts.StateInputs{
			InfraCtx:    infraCtx,
			Timestamp:   ev.Timestamp,
			CPULoad:     ev.CPULoad,
			Temperature: ev.Temperature,
			MemTotal:    ev.Memory.Total,
			MemFree:     ev.Memory.Free,
			Speed:       ev.Speed,
			AAA:         alertAAAFrom(ev),
			DNSFails:    ev.HealthcheckDNSUnreachable,
		}); err != nil {
			logger.Warn("alert evaluation failed (continuing; state writes already durable)",
				"device_serial", ev.DeviceSerial.String(),
				"err", err,
			)
		} else {
			logger.Debug("alerts evaluated")
		}
		alertMs = time.Since(alertStart).Milliseconds()
	}

	// Reboot event after everything else so a downstream failure
	// doesn't block the state row from being written.
	rebootPublished := false
	if rebootDetected && s.rebootEvent != nil {
		reason := s.resolveRebootReason(ctx, ev.DeviceSerial)
		if err := s.rebootEvent.SendReboot(ctx, RebootEvent{
			DeviceSerial:  ev.DeviceSerial,
			OrgID:         infraCtx.Infra.OrgID,
			VenueID:       infraCtx.Infra.VenueID,
			InfraID:       infraCtx.Infra.InfraID,
			SiteVenueID:   infraCtx.Infra.SiteVenueID,
			InfraName:     infraCtx.Infra.InfraName,
			InfraType:     infraCategoryName(infraCtx.Infra.InfraCategory),
			InfraCategory: infraCtx.Infra.InfraCategory,
			Reason:        reason,
			Timestamp:     ev.PayloadEpoch,
		}); err != nil {
			logger.Warn("reboot event publish failed (continuing)",
				"device_serial", ev.DeviceSerial.String(),
				"err", err,
			)
		} else {
			rebootPublished = true
			logger.Debug("reboot event published downstream",
				"reboot_reason", reason,
			)
		}
	}

	// Stash the per-message summary on the context. The pipeline
	// middleware will append `attempts` + total wall-clock and emit
	// ONE merged INFO line — see internal/pipeline/context.go.
	headline := fmt.Sprintf("state telemetry processed for %s", infraCtx.Infra.InfraName)
	pipeline.SetSummary(ctx, headline,
		"device_serial", ev.DeviceSerial.String(),
		"infra_id", infraCtx.Infra.InfraID.Int64(),
		"infra_name", infraCtx.Infra.InfraName,
		"org_id", infraCtx.Infra.OrgID.Int64(),
		"venue_id", infraCtx.Infra.VenueID.Int64(),
		"uptime_s", ev.Uptime,
		"num_clients", ev.NumWirelessClients,
		"num_radios", ev.NumRadios,
		"reboot_detected", rebootDetected,
		"reboot_event_published", rebootPublished,
		"db_ms", dbMs,
		"cache_ms", cacheMs,
		"alert_eval_ms", alertMs,
	)
	return nil
}

// runDBWrites executes the multi-statement DB sequence inside a
// single tx. Putting every statement in one tx makes partial-write
// recovery easier when the message replay produces an all-or-nothing
// state.
//
// Per-statement debug logs would be excessive (8+ store calls per
// flow); instead we emit a single "state writes" summary at the end
// listing what was written with row counts so a developer can see
// the shape of the message at a glance.
func (s *Service) runDBWrites(ctx context.Context, ev *Event, ic infrastructure.Context, uptimeDelta int64) error {
	logger := logging.FromContext(ctx)
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("state: begin tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(ctx)
		}
	}()

	if err := s.store.InsertInfraStatsHistory(ctx, tx, InfraStatsRow{
		OrgID:                       ic.Infra.OrgID,
		VenueID:                     ic.Infra.VenueID,
		InfraID:                     ic.Infra.InfraID,
		InfraCategory:               ic.Infra.InfraCategory,
		DeviceSerial:                ev.DeviceSerial,
		PrivateIP:                   ev.PrivateIP,
		Load:                        ev.Load,
		MemoryJSON:                  []byte(ev.Memory.JSON),
		Uptime:                      ev.Uptime,
		UptimeDelta:                 uptimeDelta,
		CPULoad:                     ev.CPULoad,
		Temperature:                 ev.Temperature,
		NumRadios:                   ev.NumRadios,
		NumInterfaces:               ev.NumInterfaces,
		NumSSIDs:                    ev.NumSSIDs,
		NumWirelessConnectedClients: ev.NumWirelessClients,
		Timestamp:                   ev.Timestamp,
	}); err != nil {
		return fmt.Errorf("state: history: %w", err)
	}

	if err := s.store.UpsertInfraStatsRealtime(ctx, tx, InfraStatsRealtimeRow{
		OrgID:                 ic.Infra.OrgID,
		VenueID:               ic.Infra.VenueID,
		InfraID:               ic.Infra.InfraID,
		InfraCategory:         ic.Infra.InfraCategory,
		DeviceSerial:          ev.DeviceSerial,
		Temperature:           firstFloat(ev.Temperature),
		LinkStateJSON:         []byte(ev.LinkStateJSON),
		LLDPPeersJSON:         []byte(ev.LLDPPeersJSON),
		ModifiedLLDPPeersJSON: []byte(ev.ModifiedLLDPPeersJSON),
		Speed:                 ev.Speed,
		Timestamp:             ev.Timestamp,
	}); err != nil {
		return fmt.Errorf("state: realtime: %w", err)
	}

	if len(ev.DeviceMappings) > 0 {
		// IsUplinkPort: switches → port == lower(uplink_interface);
		// APs → port == "wan". Mirrors Python extract_device_mapping_from_lldp.
		uplinkPort := ""
		if ic.Infra.InfraCategory == int(CategorySwitch) {
			uplinkPort = strings.ToLower(ev.UplinkInterface)
		} else if ic.Infra.InfraCategory == int(CategoryAP) {
			uplinkPort = "wan"
		}
		rows := make([]DeviceMappingRow, 0, len(ev.DeviceMappings))
		for _, m := range ev.DeviceMappings {
			rows = append(rows, DeviceMappingRow{
				DeviceMAC:      m.DeviceMAC,
				ConnectedToMAC: m.ConnectedToMAC,
				Port:           m.Port,
				Timestamp:      ev.Timestamp,
				IsUplinkPort:   uplinkPort != "" && m.Port == uplinkPort,
			})
		}
		if err := s.store.UpsertDeviceMapping(ctx, tx, rows); err != nil {
			return fmt.Errorf("state: device_mapping: %w", err)
		}
	}

	if err := s.store.UpdateInfrastructureRadios(ctx, tx, UpdateInfraRadiosParams{
		DeviceSerial: ev.DeviceSerial,
		PrivateIP:    ev.PrivateIP,
		Radio2GJSON:  []byte(ev.Radio2GJSON),
		Radio5GJSON:  []byte(ev.Radio5GJSON),
		Radio6GJSON:  []byte(ev.Radio6GJSON),
		Uptime:       ev.Uptime,
	}); err != nil {
		return fmt.Errorf("state: infrastructure update: %w", err)
	}

	// SSID stats — APs only.
	if ic.Infra.InfraCategory == int(CategoryAP) && len(ev.SSIDStats) > 0 {
		rows := make([]SSIDStatRow, 0, len(ev.SSIDStats))
		for _, s := range ev.SSIDStats {
			rows = append(rows, SSIDStatRow{
				OrgID:      ic.Infra.OrgID,
				VenueID:    ic.Infra.VenueID,
				InfraID:    ic.Infra.InfraID,
				MACAddress: ev.DeviceSerial,
				Timestamp:  ev.Timestamp,
				SSID:       s.SSID,
				BSSID:      s.BSSID,
				Band:       s.Band,
				CloudID:    s.CloudID,
				DeltaTX:    s.DeltaTX,
				DeltaRX:    s.DeltaRX,
				TXDropped:  s.TXDropped,
				TXError:    s.TXError,
				TXPackets:  s.TXPackets,
				TXFailed:   s.TXFailed,
				TXRetries:  s.TXRetries,
				RXDropped:  s.RXDropped,
				RXError:    s.RXError,
				RXPackets:  s.RXPackets,
				Collisions: s.Collisions,
			})
		}
		if err := s.store.BulkInsertSSIDStats(ctx, tx, rows); err != nil {
			return fmt.Errorf("state: ssid stats: %w", err)
		}
	}

	// Port stats — AP path.
	if ic.Infra.InfraCategory == int(CategoryAP) && len(ev.APPorts) > 0 {
		rows := make([]APPortStatRow, 0, len(ev.APPorts))
		for _, p := range ev.APPorts {
			rows = append(rows, APPortStatRow{
				OrgID:          ic.Infra.OrgID,
				VenueID:        ic.Infra.VenueID,
				InfraID:        ic.Infra.InfraID,
				MACAddress:     ev.DeviceSerial,
				Timestamp:      ev.Timestamp,
				Port:           p.Port,
				DeltaTX:        p.DeltaTX,
				TXDropped:      p.TXDropped,
				TXError:        p.TXError,
				DeltaTXPackets: p.DeltaTXPackets,
				DeltaRX:        p.DeltaRX,
				RXDropped:      p.RXDropped,
				RXError:        p.RXError,
				DeltaRXPackets: p.DeltaRXPackets,
				Collisions:     p.Collisions,
			})
		}
		if err := s.store.BulkInsertAPPortStats(ctx, tx, rows); err != nil {
			return fmt.Errorf("state: ap port stats: %w", err)
		}
	}

	// Port stats — Switch path.
	if ic.Infra.InfraCategory == int(CategorySwitch) && len(ev.SwitchPorts) > 0 {
		rows := make([]SwitchPortStatRow, 0, len(ev.SwitchPorts))
		for _, p := range ev.SwitchPorts {
			rows = append(rows, SwitchPortStatRow{
				OrgID:             ic.Infra.OrgID,
				VenueID:           ic.Infra.VenueID,
				InfraID:           ic.Infra.InfraID,
				MACAddress:        ev.DeviceSerial,
				Timestamp:         ev.Timestamp,
				Port:              p.Port,
				POE:               p.POE,
				TXBytes:           p.TXBytes,
				RXBytes:           p.RXBytes,
				DeltaTX:           p.DeltaTX,
				DeltaRX:           p.DeltaRX,
				TXDropped:         p.TXDropped,
				TXError:           p.TXError,
				TXPackets:         p.TXPackets,
				RXDropped:         p.RXDropped,
				RXError:           p.RXError,
				RXPackets:         p.RXPackets,
				Collisions:        p.Collisions,
				DeltaTXPackets:    p.DeltaTXPackets,
				DeltaRXPackets:    p.DeltaRXPackets,
				LoopDetectionJSON: []byte(p.LoopDetectionJSON),
				IsUplinkPort:      p.IsUplinkPort,
			})
		}
		if err := s.store.BulkInsertSwitchPortStats(ctx, tx, rows); err != nil {
			return fmt.Errorf("state: switch port stats: %w", err)
		}

		realtimeRows := make([]SwitchPortRealtimeRow, 0, len(ev.SwitchPortRealtime))
		for _, p := range ev.SwitchPortRealtime {
			realtimeRows = append(realtimeRows, SwitchPortRealtimeRow{
				DeviceMAC:  p.DeviceMAC,
				SwitchMAC:  ev.DeviceSerial,
				Timestamp:  ev.Timestamp,
				Port:       p.Port,
				OutPower:   p.OutPower,
				OutCurrent: p.OutCurrent,
				Speed:      p.Speed,
			})
		}
		if err := s.store.ReplaceSwitchPortRealtime(ctx, tx, ev.DeviceSerial, ev.Timestamp, realtimeRows); err != nil {
			return fmt.Errorf("state: switch port realtime: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("state: commit: %w", err)
	}
	committed = true
	logger.Debug("state DB writes complete",
		"history_inserted", true,
		"realtime_upserted", true,
		"radios_updated", true,
		"device_mappings", len(ev.DeviceMappings),
		"ssid_stats", len(ev.SSIDStats),
		"ap_ports", len(ev.APPorts),
		"switch_ports", len(ev.SwitchPorts),
	)
	return nil
}

// alertAAAFrom converts state.AAAStat slices to alerts.AAAStat. The
// alerts package owns its own type because it has no dependency on
// the state model.
func alertAAAFrom(ev *Event) []alerts.AAAStat {
	if len(ev.AAA) == 0 {
		return nil
	}
	out := make([]alerts.AAAStat, 0, len(ev.AAA))
	for _, a := range ev.AAA {
		out = append(out, alerts.AAAStat{
			Server:     a.Server,
			Port:       a.Port,
			NoResponse: a.NoResponse,
			RTTAvg:     a.RTTAvg,
		})
	}
	return out
}

func firstFloat(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	return xs[0]
}

func encodeFloats(xs []float64) string {
	if len(xs) == 0 {
		return "[]"
	}
	// fmt.Sprint avoids importing encoding/json for a hot path; the
	// resulting string is fine for Redis caching since this is only
	// read back as a string blob.
	return fmt.Sprintf("%v", xs)
}

func combineRadios(ev *Event) string {
	parts := make([]string, 0, 3)
	if ev.Radio2GJSON != "" {
		parts = append(parts, ev.Radio2GJSON)
	}
	if ev.Radio5GJSON != "" {
		parts = append(parts, ev.Radio5GJSON)
	}
	if ev.Radio6GJSON != "" {
		parts = append(parts, ev.Radio6GJSON)
	}
	if len(parts) == 0 {
		return ""
	}
	return fmt.Sprintf("[%s]", joinComma(parts))
}

func joinComma(parts []string) string {
	out := parts[0]
	for i := 1; i < len(parts); i++ {
		out = out + "," + parts[i]
	}
	return out
}

func infraCategoryName(c int) string {
	if c == int(CategorySwitch) {
		return "Switch"
	}
	return "AP"
}

// resolveRebootReason runs the reboot reason lookup chain with
// firmware upgrade correlation:
//
//  0. Check for firmware upgrade pending in Redis. If exists AND
//     reboot_consumed=false, override to "upgrade" and mark consumed.
//  1. Read {mac}_stats.reboot_reason from Redis.
//  2. On miss, SELECT last_reboot_reason FROM Infrastructure.
//     Default "Unknown" when the DB also has no value.
//  3. Write the resolved value back to Redis so the next message
//     skips the DB lookup.
//
// Cache and store failures degrade silently to "Unknown" — the
// reboot event publish is best-effort and we don't want a flaky
// Redis to block it.
func (s *Service) resolveRebootReason(ctx context.Context, mac shared.MAC) string {
	logger := logging.FromContext(ctx)

	// Step 0: Check for firmware upgrade pending (highest priority)
	if s.cache != nil {
		eventType, rebootConsumed, exists, err := s.cache.GetFirmwareUpgradePending(ctx, mac)
		if err != nil {
			logger.Warn("redis firmware upgrade pending check failed (continuing with normal lookup)",
				"device_serial", mac.String(),
				"err", err,
			)
		} else if exists && !rebootConsumed {
			// Firmware upgrade in progress and this is the first reboot
			// Override reboot reason and mark the reboot as consumed
			logger.Info("firmware upgrade pending detected; overriding reboot reason",
				"device_serial", mac.String(),
				"firmware_event_type", eventType,
				"reboot_reason", "upgrade",
			)

			// Mark the reboot as consumed
			if markErr := s.cache.MarkFirmwareRebootConsumed(ctx, mac); markErr != nil {
				logger.Warn("failed to mark firmware reboot as consumed (continuing)",
					"device_serial", mac.String(),
					"err", markErr,
				)
			} else {
				logger.Debug("firmware reboot marked as consumed",
					"device_serial", mac.String(),
				)
			}

			// Write "upgrade" to Redis cache for consistency
			if cacheErr := s.cache.SetRebootReason(ctx, mac, "upgrade"); cacheErr != nil {
				logger.Warn("failed to cache firmware upgrade reboot reason (continuing)",
					"device_serial", mac.String(),
					"err", cacheErr,
				)
			}

			return "upgrade"
		}
	}

	// Step 1: Try Redis cache
	if s.cache != nil {
		if reason, err := s.cache.GetRebootReason(ctx, mac); err == nil && reason != "" {
			return reason
		} else if err != nil {
			logger.Warn("redis reboot_reason read failed (falling back to DB)",
				"device_serial", mac.String(),
				"err", err,
			)
		}
	}

	// Step 2: Fall back to DB
	reason := "Unknown"
	if s.infra != nil {
		if v, err := s.infra.GetLastRebootReason(ctx, mac); err != nil {
			logger.Warn("DB reboot_reason lookup failed (defaulting to Unknown)",
				"device_serial", mac.String(),
				"err", err,
			)
		} else if v != "" {
			reason = v
		}
	}

	// Step 3: Write back to Redis
	if s.cache != nil {
		if err := s.cache.SetRebootReason(ctx, mac, reason); err != nil {
			logger.Warn("redis reboot_reason writeback failed (continuing)",
				"device_serial", mac.String(),
				"err", err,
			)
		}
	}
	return reason
}

// computeSwitchPortDeltas fills delta_* fields for each switch port
// in place using the prior counter snapshot from Redis, and returns
// the new snapshot to write back. Semantics:
//
//   - delta = current - previous when current > previous, else 0
//     (counter wraps and reboots are treated as "no delta")
//   - the returned snapshot replaces the prior one wholesale, keyed
//     by lowercase port name (the SwitchPort.Port the parser sets).
func computeSwitchPortDeltas(ports []SwitchPort, prev map[string]PortCounters) map[string]PortCounters {
	out := make(map[string]PortCounters, len(ports))
	for i := range ports {
		p := &ports[i]
		previous := prev[p.Port] // zero value on cache miss is fine
		if p.TXBytes > previous.ModifiedTX {
			p.DeltaTX = p.TXBytes - previous.ModifiedTX
		}
		if p.RXBytes > previous.ModifiedRX {
			p.DeltaRX = p.RXBytes - previous.ModifiedRX
		}
		if p.TXPackets > previous.TXPackets {
			p.DeltaTXPackets = p.TXPackets - previous.TXPackets
		}
		if p.RXPackets > previous.RXPackets {
			p.DeltaRXPackets = p.RXPackets - previous.RXPackets
		}
		out[p.Port] = PortCounters{
			ModifiedTX: p.TXBytes,
			ModifiedRX: p.RXBytes,
			TXPackets:  p.TXPackets,
			RXPackets:  p.RXPackets,
		}
	}
	return out
}
