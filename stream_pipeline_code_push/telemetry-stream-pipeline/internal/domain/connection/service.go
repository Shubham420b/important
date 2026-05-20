package connection

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/infrastructure"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/logging"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/pipeline"
)

// Service orchestrates the connection-flow side effects in the
// following sequence:
//
//  1. cloud_*_mark fast path: insert one history row, return.
//  2. Resolve infrastructure context (cache → DB, then cloud-header
//     overlay).
//  3. Detect stale_infra_join (infra_join AND infra.is_stale).
//  4. If WiFi MACs present → upsert BSSID mapping.
//  5. If disconnected → run AP-or-Switch client cascade by
//     infra_category.
//  6. UPDATE Infrastructure (always).
//  7. If status changed AND not stale → INSERT history.
//  8. Commit DB tx.
//  9. Update {mac}_stats hash.
//
// 10. If stale_infra_join → clear is_stale flag.
// 11. If not stale → produce INFRA_PAYLOAD_TOPIC message.
// 12. If status changed AND not stale → produce KAFKA_AP_EVENTS_TOPIC.
//
// Steps 1, 4–7 are wrapped in a single pgx.Tx so partial DB writes
// can't leak. Steps 9+ are best-effort: a failure between commit and
// the Kafka produce leaves the DB ahead of Redis/Kafka, which the
// runbook documents as the only divergence we can't avoid without
// distributed transactions.
type Service struct {
	pool          *pgxpool.Pool
	store         Store
	infraSvc      *infrastructure.Service
	delivery      Delivery
	firmwareCache FirmwareCache    // optional; used for firmware upgrade reboot correlation
	infraCategory func(int) string // injectable for tests; default returns "AP"/"Switch"
}

// FirmwareCache narrows the state cache to the operations the connection
// service needs for firmware upgrade reboot protection.
type FirmwareCache interface {
	GetFirmwareUpgradePending(ctx context.Context, mac shared.MAC) (eventType string, rebootConsumed bool, exists bool, err error)
}

// Config bundles the service's dependencies.
type Config struct {
	Pool          *pgxpool.Pool
	Store         Store
	InfraSvc      *infrastructure.Service
	Delivery      Delivery
	FirmwareCache FirmwareCache // optional; nil-safe
}

// NewService constructs a Service. All dependencies are required —
// passing nil produces an error rather than panicking later under
// load. FirmwareCache is optional and may be nil.
func NewService(cfg Config) (*Service, error) {
	if cfg.Pool == nil {
		return nil, errors.New("connection: pgx pool required")
	}
	if cfg.Store == nil {
		return nil, errors.New("connection: store required")
	}
	if cfg.InfraSvc == nil {
		return nil, errors.New("connection: infra service required")
	}
	if cfg.Delivery == nil {
		return nil, errors.New("connection: delivery required")
	}
	return &Service{
		pool:          cfg.Pool,
		store:         cfg.Store,
		infraSvc:      cfg.InfraSvc,
		delivery:      cfg.Delivery,
		firmwareCache: cfg.FirmwareCache,
		infraCategory: defaultInfraCategory,
	}, nil
}

// Process runs the orchestration for one parsed Event. Returns
// pipeline-classified errors so the middleware can decide retry vs
// DLQ vs skip. Specifically:
//
//   - Unknown infra (cache + DB miss): pipeline.Permanent — the
//     message refers to a device we don't track.
//   - DB transient error: bare error so the middleware retries.
//   - Successful no-op (cloud-mark, stale-skip): nil.
func (s *Service) Process(ctx context.Context, ev *Event) error {
	if ev == nil {
		return errors.New("connection: nil event")
	}
	if ev.DeviceSerial.IsZero() {
		return errors.New("connection: empty device serial")
	}

	// TEST-ONLY panic injection — exercises the worker pool's recover
	// path. Remove after release validation.
	if ev.RebootReason == "_test_panic_DO_NOT_USE" {
		panic("connection: test-only injected panic")
	}

	// Identity discipline:
	//
	//   - correlation_id is bound on every line by pipeline middleware
	//     so the trace is reconstructable via grep.
	//   - device_serial is emitted ONCE on this entry log (we don't
	//     have org/venue/infra yet — context isn't resolved).
	//   - org/venue/infra/name are emitted ONCE on the "infra context
	//     resolved" line below — that's the device-identity card.
	//   - The final summary at the end of Process() repeats the full
	//     identity so a single INFO line is actionable on its own.
	//
	// We do NOT bind device_serial / org / venue onto the per-line
	// context. Repeating those on every internal step makes logs
	// unreadable (see commit history of pretty.go).
	logger := logging.FromContext(ctx)
	logger.Info("connection flow start",
		"device_serial", ev.DeviceSerial.String(),
		"payload_type", string(ev.Kind),
		"status", string(ev.Status),
		"timestamp", ev.Timestamp.Format(time.RFC3339Nano),
		"payload_epoch", ev.PayloadEpoch,
		"public_ip", ev.PublicIP,
		"firmware", ev.ReportedFirmware,
		"reboot_reason", ev.RebootReason,
		"tip_model", ev.TipCompatModel,
		"has_cloud_header", ev.CloudHeader != nil,
	)

	// 1. Cloud-mark fast path.
	if ev.IsCloudMark() {
		logger.Debug("cloud-mark fast path", "device_serial", ev.DeviceSerial.String())
		return s.handleCloudMark(ctx, ev)
	}

	// 2. Resolve infra context. ApplyCloudHeader already runs inside
	// GetContext; we don't double-apply.
	infraCtx, err := s.infraSvc.GetContext(ctx, ev.DeviceSerial, ev.CloudHeader)
	if err != nil {
		// Identity is incomplete here (we have device_serial, nothing
		// else) — emit it so on-call can act on the warning without
		// grep'ing for the entry log.
		logger.Debug("infra context lookup failed",
			"device_serial", ev.DeviceSerial.String(),
			"err", err,
		)
		return err
	}
	// The device-identity card. Emitted once. Every subsequent line in
	// this flow is correlated by correlation_id; the on-call engineer
	// pivots from any later line back to this one to see the device.
	logger.Info("infra context resolved",
		"device_serial", ev.DeviceSerial.String(),
		"org_id", infraCtx.Infra.OrgID.Int64(),
		"venue_id", infraCtx.Infra.VenueID.Int64(),
		"infra_id", infraCtx.Infra.InfraID.Int64(),
		"infra_category", infraCtx.Infra.InfraCategory,
		"infra_name", infraCtx.Infra.InfraName,
		"is_stale", infraCtx.Infra.IsStale,
		"venue_state", infraCtx.Infra.VenueState,
		"cached_status", infraCtx.Stats.InfraStatus,
	)

	// 3. Detect stale_infra_join.
	isStaleInfraJoin := ev.Kind == KindInfraJoin && infraCtx.Infra.IsStale

	// 4. Pre-compute the "did the status actually change?" boolean.
	// When the cache has no entry, oldStatus is empty — `"" != ev.Status`
	// still evaluates true so first-ever messages always count as a
	// status change. The downstream payload's oldStatus field encodes
	// to JSON null in that case (see encodeInfraPayload), matching
	// Python's `device_cached_status = None` semantic.
	oldStatus := Status(infraCtx.Stats.InfraStatus)
	statusChanged := oldStatus != ev.Status
	if statusChanged {
		logger.Debug("connection status change detected",
			"device_serial", ev.DeviceSerial.String(),
			"infra_name", infraCtx.Infra.InfraName,
			"old_status", string(oldStatus),
			"new_status", string(ev.Status),
		)
	}
	if isStaleInfraJoin {
		logger.Info("stale infra rejoined; clearing stale flag and skipping timeline/events",
			"device_serial", ev.DeviceSerial.String(),
			"infra_name", infraCtx.Infra.InfraName,
		)
	}

	// 5–7. DB writes inside a single transaction.
	dbStart := time.Now()
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("connection: begin tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(ctx)
		}
	}()

	if err := s.runDBWrites(ctx, tx, ev, infraCtx, isStaleInfraJoin, statusChanged); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("connection: commit: %w", err)
	}
	committed = true
	dbMs := time.Since(dbStart).Milliseconds()
	logger.Debug("database transaction committed", "db_ms", dbMs)

	// 9. Best-effort cache update.
	cacheStart := time.Now()
	cacheErr := s.updateStatsCache(ctx, ev)
	cacheMs := time.Since(cacheStart).Milliseconds()
	if cacheErr != nil {
		// DB is the system of record. A stale Redis read recovers on
		// the next message; log so operators can spot Redis trouble.
		logger.Warn("redis stats cache update failed (continuing; will recover on next message)",
			"device_serial", ev.DeviceSerial.String(),
			"err", cacheErr,
		)
	} else {
		logger.Debug("redis stats cache refreshed", "cache_ms", cacheMs)
	}

	// 10. Clear stale flag if applicable.
	if isStaleInfraJoin {
		if err := s.infraSvc.ClearStaleFlag(ctx, ev.DeviceSerial); err != nil {
			logger.Warn("failed to clear stale flag in redis (continuing)",
				"device_serial", ev.DeviceSerial.String(),
				"err", err,
			)
		} else {
			logger.Debug("redis stale flag cleared")
		}
	}

	// 11–12. Outbound Kafka messages.
	var kafkaMs int64
	if !isStaleInfraJoin {
		kafkaStart := time.Now()
		if err := s.publish(ctx, ev, infraCtx, oldStatus, statusChanged); err != nil {
			return err
		}
		kafkaMs = time.Since(kafkaStart).Milliseconds()
		logger.Debug("downstream kafka events published",
			"status_changed", statusChanged,
			"kafka_ms", kafkaMs,
		)
	}

	// Stash the per-message summary on the context. The pipeline
	// middleware will append `attempts` + total wall-clock and emit
	// ONE merged INFO line — see internal/pipeline/context.go.
	infraType := s.infraCategory(infraCtx.Infra.InfraCategory)
	headline := fmt.Sprintf("%s processed for %s (%s)",
		string(ev.Kind), infraType, statusOutcome(ev.Status, oldStatus, statusChanged))
	summaryAttrs := []any{
		"device_serial", ev.DeviceSerial.String(),
		"infra_id", infraCtx.Infra.InfraID.Int64(),
		"infra_name", infraCtx.Infra.InfraName,
		"org_id", infraCtx.Infra.OrgID.Int64(),
		"venue_id", infraCtx.Infra.VenueID.Int64(),
		"payload_type", string(ev.Kind),
		"status_changed", statusChanged,
		"db_ms", dbMs,
		"cache_ms", cacheMs,
		"kafka_ms", kafkaMs,
	}
	if statusChanged {
		summaryAttrs = append(summaryAttrs,
			"old_status", string(oldStatus),
			"new_status", string(ev.Status),
		)
	}
	if isStaleInfraJoin {
		summaryAttrs = append(summaryAttrs, "stale_infra_join", true)
	}
	pipeline.SetSummary(ctx, headline, summaryAttrs...)
	return nil
}

// statusOutcome describes the connectivity result in a few words for
// the human-readable headline of the flow summary.
func statusOutcome(newStatus, oldStatus Status, changed bool) string {
	if !changed {
		return "no status change, still " + string(newStatus)
	}
	return string(newStatus) + "; was " + string(oldStatus)
}

// handleCloudMark inserts a single history row and returns. No
// transaction needed for a single-statement insert.
func (s *Service) handleCloudMark(ctx context.Context, ev *Event) error {
	orgID, venueID := s.cloudMarkIDs(ev)
	return s.store.InsertConnectionHistory(ctx, nil, InsertHistoryParams{
		OrgID:        orgID,
		VenueID:      venueID,
		DeviceSerial: ev.DeviceSerial,
		Timestamp:    ev.Timestamp,
		Status:       ev.Status,
	})
}

func (s *Service) cloudMarkIDs(ev *Event) (shared.OrgID, shared.VenueID) {
	var org shared.OrgID
	var venue shared.VenueID
	if ev.CloudHeader != nil {
		if ev.CloudHeader.OrgID != nil {
			org = *ev.CloudHeader.OrgID
		}
		if ev.CloudHeader.VenueID != nil {
			venue = *ev.CloudHeader.VenueID
		}
	}
	if ev.MarkOrg != nil {
		org = *ev.MarkOrg
	}
	if ev.MarkVenue != nil {
		venue = *ev.MarkVenue
	}
	return org, venue
}

// runDBWrites executes the BSSID upsert + client cascade + Infra
// UPDATE + (optionally) history INSERT inside the supplied tx.
//
// Each substep emits a single DEBUG line so a developer can follow
// which DB statement ran (and find the failure when one of them
// errors). The lines are intentionally terse — no device_serial
// repetition; correlation_id is bound on every line and ties them
// back to the entry log.
func (s *Service) runDBWrites(ctx context.Context, tx pgx.Tx, ev *Event, ic infrastructure.Context, isStaleInfraJoin, statusChanged bool) error {
	logger := logging.FromContext(ctx)

	// 4. BSSID upsert when WiFi MACs are present.
	if len(ev.WifiMACs) > 0 {
		bssidParams := buildBSSIDParams(ev, ic.Infra)
		if err := s.store.UpsertBSSIDMapping(ctx, tx, bssidParams); err != nil {
			return fmt.Errorf("connection: bssid upsert: %w", err)
		}
		logger.Debug("BSSID mapping upserted",
			"bssids_2g", len(bssidParams.BSSIDs2G),
			"bssids_5g", len(bssidParams.BSSIDs5G),
			"bssids_6g", len(bssidParams.BSSIDs6G),
		)
	}

	// 5. AP/Switch client cascade when disconnecting.
	if !ev.IsConnected() {
		switch ic.Infra.InfraCategory {
		case 1: // AP
			if err := s.store.DisconnectAPClients(ctx, tx, ev.DeviceSerial); err != nil {
				return fmt.Errorf("connection: ap cascade: %w", err)
			}
			logger.Debug("disconnected all wireless clients of this AP")
		case 2: // Switch
			if err := s.store.DisconnectSwitchClients(ctx, tx, ev.DeviceSerial); err != nil {
				return fmt.Errorf("connection: switch cascade: %w", err)
			}
			logger.Debug("disconnected all wired clients of this switch")
		}
	}

	// 6. Always update Infrastructure. When the inbound event lacks a
	// dhcp_vsi block (e.g. infra_leave), preserve the prior cached
	// value rather than overwriting the column with "{}".
	dhcpVSI := ev.DhcpVSIJSON
	if dhcpVSI == "" {
		dhcpVSI = ic.Stats.DhcpVSI
	}
	updParams := UpdateInfraParams{
		DeviceSerial: ev.DeviceSerial,
		Status:       ev.Status,
		DhcpVSI:      dhcpVSI,
		PublicIP:     ev.PublicIP,
		Timestamp:    ev.Timestamp,
		CertMetadata: ev.CertMetadata,
	}
	if ev.RebootReason != "" {
		r := ev.RebootReason
		updParams.RebootReason = &r
	}
	if ev.TipCompatModel != "" {
		t := ev.TipCompatModel
		updParams.TipInfraModel = &t
	}
	if ev.IsConnected() {
		t := ev.Timestamp
		updParams.LastConnectedAt = &t
	} else {
		t := ev.Timestamp
		updParams.LastDisconnectedAt = &t
	}
	if err := s.store.UpdateInfrastructureStatus(ctx, tx, updParams); err != nil {
		return fmt.Errorf("connection: infra update: %w", err)
	}
	logger.Debug("Infrastructure row updated")

	// 6.5 Patch infra_stats_realtime.total_poe when the join payload
	// includes capabilities.poe-capabilities.power-budget.
	if ev.PowerBudget != nil {
		if err := s.store.UpdatePOEPower(ctx, tx, UpdatePOEParams{
			OrgID:       ic.Infra.OrgID,
			VenueID:     ic.Infra.VenueID,
			InfraID:     ic.Infra.InfraID,
			PowerBudget: *ev.PowerBudget,
		}); err != nil {
			return fmt.Errorf("connection: poe update: %w", err)
		}
		logger.Debug("PoE power budget updated", "power_budget_w", *ev.PowerBudget)
	}

	// 7. History row only when status changed AND not stale_infra_join.
	if statusChanged && !isStaleInfraJoin {
		if err := s.store.InsertConnectionHistory(ctx, tx, InsertHistoryParams{
			OrgID:        ic.Infra.OrgID,
			VenueID:      ic.Infra.VenueID,
			DeviceSerial: ev.DeviceSerial,
			Timestamp:    ev.Timestamp,
			Status:       ev.Status,
		}); err != nil {
			return fmt.Errorf("connection: history insert: %w", err)
		}
		logger.Debug("infra_connection_history row inserted",
			"new_status", string(ev.Status),
		)
	}
	return nil
}

func buildBSSIDParams(ev *Event, infra infrastructure.Infrastructure) UpsertBSSIDParams {
	p := UpsertBSSIDParams{
		OrgID:        infra.OrgID,
		VenueID:      infra.VenueID,
		InfraID:      infra.InfraID,
		DeviceSerial: ev.DeviceSerial,
	}
	for _, e := range ev.WifiMACs {
		switch e.Band {
		case "2G":
			p.BSSIDs2G = append(p.BSSIDs2G, e.BSSIDs...)
		case "5G":
			p.BSSIDs5G = append(p.BSSIDs5G, e.BSSIDs...)
		case "6G":
			p.BSSIDs6G = append(p.BSSIDs6G, e.BSSIDs...)
		}
	}
	return p
}

// updateStatsCache writes the {mac}_stats hash after each successful
// commit. Skips reboot_reason updates when a firmware upgrade is pending
// to prevent connect messages from overwriting the correlation data.
func (s *Service) updateStatsCache(ctx context.Context, ev *Event) error {
	logger := logging.FromContext(ctx)

	stats := infrastructure.Stats{
		InfraStatus: string(ev.Status),
	}
	if ev.DhcpVSIJSON != "" {
		stats.DhcpVSI = ev.DhcpVSIJSON
	}
	if ev.PublicIP != "" {
		stats.PublicIP = ev.PublicIP
	}

	// Check for firmware upgrade pending before updating reboot_reason
	if ev.RebootReason != "" {
		shouldSkipRebootReason := false

		if s.firmwareCache != nil {
			_, rebootConsumed, exists, err := s.firmwareCache.GetFirmwareUpgradePending(ctx, ev.DeviceSerial)
			if err != nil {
				logger.Warn("failed to check firmware upgrade pending (continuing with reboot_reason update)",
					"device_serial", ev.DeviceSerial.String(),
					"err", err,
				)
			} else if exists && !rebootConsumed {
				// Firmware upgrade in progress and first reboot not yet detected
				// Skip updating reboot_reason to preserve correlation
				shouldSkipRebootReason = true
				logger.Info("firmware upgrade pending; skipping reboot_reason update from connect message",
					"device_serial", ev.DeviceSerial.String(),
					"connect_reboot_reason", ev.RebootReason,
				)
			}
		}

		if !shouldSkipRebootReason {
			stats.RebootReason = ev.RebootReason
		}
	}

	// Clear the cached UE list when a device disconnects so
	// downstream consumers don't see phantom clients on a downed
	// AP/Switch.
	if !ev.IsConnected() {
		stats.UEList = "[]"
	}
	return s.infraSvc.SetStats(ctx, ev.DeviceSerial, stats)
}

// publish sends the INFRA_PAYLOAD_TOPIC message and, when status
// changed, the KAFKA_AP_EVENTS_TOPIC message. Failures here are
// surfaced to the pipeline middleware so it can retry.
func (s *Service) publish(ctx context.Context, ev *Event, ic infrastructure.Context, oldStatus Status, statusChanged bool) error {
	infraType := s.infraCategory(ic.Infra.InfraCategory)
	// `details.cause` is only emitted for the legacy controller
	// `cloud_disconnection` variant. The string format is
	// `cloud detected false connected <infra_type>`.
	cause := ""
	if ev.Kind == KindCloudDisconnection {
		cause = "cloud detected false connected " + infraType
	}

	if err := s.delivery.SendInfraPayload(ctx, InfraPayload{
		DeviceSerial:     ev.DeviceSerial,
		OldStatus:        oldStatus,
		NewStatus:        ev.Status,
		InfraID:          ic.Infra.InfraID,
		OrgID:            ic.Infra.OrgID,
		VenueID:          ic.Infra.VenueID,
		InfraName:        ic.Infra.InfraName,
		InfraType:        infraType,
		PayloadTimestamp: ev.Timestamp,
		PayloadEpoch:     ev.PayloadEpoch,
		IsStatusChanged:  statusChanged,
		ReportedFirmware: ev.ReportedFirmware,
		TipInfraModel:    ev.TipCompatModel,
		RebootReason:     ev.RebootReason,
		CauseDetail:      cause,
	}); err != nil {
		return fmt.Errorf("connection: send infra payload: %w", err)
	}

	if !statusChanged {
		return nil
	}

	// Emit the AP-event message that drives notifications/alerts.
	infraTypeLower := lowerASCII(infraType)
	desc := descriptionFor(ev.Status, infraType)
	display := fmt.Sprintf("Cloud has lost connection to the %s", infraType)
	category := "alert"
	impact := "medium"
	if ev.IsConnected() {
		category = "alert_ack"
		impact = "low"
	}
	return s.delivery.SendAPEvent(ctx, APEvent{
		DeviceSerial:   ev.DeviceSerial,
		Timestamp:      ev.PayloadEpoch,
		NewStatus:      ev.Status,
		InfraID:        ic.Infra.InfraID,
		OrgID:          ic.Infra.OrgID,
		VenueID:        ic.Infra.VenueID,
		InfraName:      ic.Infra.InfraName,
		InfraTypeLower: infraTypeLower,
		InfraTypeTitle: infraType,
		Description:    desc,
		DisplayName:    display,
		Impact:         impact,
		Category:       category,
		AlertCode:      "alr_1",
		AlertID:        ic.Infra.InfraID,
		CauseDetail:    cause,
	})
}

func descriptionFor(status Status, infraType string) string {
	if status == StatusConnected {
		return fmt.Sprintf("The %s has established a connection to the Shasta Cloud", infraType)
	}
	return fmt.Sprintf("The %s has lost connection to the Shasta Cloud", infraType)
}

func defaultInfraCategory(c int) string {
	if c == 2 {
		return "Switch"
	}
	return "AP"
}

func lowerASCII(s string) string {
	out := make([]byte, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 32
		}
		out[i] = c
	}
	return string(out)
}

// timeNowFn allows tests to pin "now" for assertions on cache writes.
// Production reads time.Now directly via the caller.
var timeNowFn = func() time.Time { return time.Now().UTC() }
