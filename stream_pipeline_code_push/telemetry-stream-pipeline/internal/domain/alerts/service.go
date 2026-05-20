package alerts

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/infrastructure"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// Store handles the alerts and closed_alerts table writes.
type Store interface {
	Raise(ctx context.Context, p RaiseParams) (int64, error)
	Acknowledge(ctx context.Context, p AckParams) ([]int64, error)
	IsAlarmDisabled(ctx context.Context, infraID shared.InfraID, orgID shared.OrgID, code Code) (bool, error)
}

// AlarmHistory persists membership for the alarm-history Redis state.
// Different alert families use different Redis structures:
//
//	CPU/Memory/Speed/Temp* → SET keyed "<Code>_alarms" with member
//	                          = "<infra_id>" (no subkey).
//	AAA no-response/slow   → HASH "<mac>_stats" field
//	                          "<server>_<port>_aaa-no-response" or
//	                          "<server>_<port>_aaa-rtt-avg" with value "1".
//	DNS unreachable        → SET "<mac>_dns_unreachable" with member
//	                          = "<host>".
//
// The mac argument is required for the second and third families;
// it's safe to pass for the first family — callers always have it
// from the InfraCtx.
type AlarmHistory interface {
	Member(ctx context.Context, code Code, infraID shared.InfraID, mac shared.MAC, subkey string) (bool, error)
	Add(ctx context.Context, code Code, infraID shared.InfraID, mac shared.MAC, subkey string) error
	Remove(ctx context.Context, code Code, infraID shared.InfraID, mac shared.MAC, subkey string) error

	// Members returns every subkey currently tracked. For AAA this
	// returns the "<server>_<port>" stems (with the trailing field
	// suffix stripped). For DNS this returns the host list.
	Members(ctx context.Context, code Code, infraID shared.InfraID, mac shared.MAC) ([]string, error)

	// TemperatureThresholds reads the per-infra-type thresholds the
	// temperature evaluator consumes. Returns the zero struct when
	// no metadata has been seeded for the infra type.
	TemperatureThresholds(ctx context.Context, infraTypeID shared.InfraTypeID) (TemperatureThresholds, error)
}

// Notifier dispatches webhook + push payloads after a Raise/Ack
// transition. Implementation produces to Kafka topics; the alerts
// domain stays transport-free.
type Notifier interface {
	NotifyAlert(ctx context.Context, n Notification) error
}

// VenueLookup re-reads the venue state on every evaluation. The infra
// cache has no TTL in this codebase, so trusting infraCtx.Infra.VenueState
// would let a venue stuck in a stale state-3 (commissioning) hash key
// suppress alert evaluation indefinitely. Implementations should consult
// the venue cache first, fall back to the DB on miss, and write back.
//
// Returns (state, ok, error). ok=false means the venue was not found
// in cache or DB; alerts evaluation should treat that as "not in live
// state" and suppress.
type VenueLookup interface {
	GetVenueState(ctx context.Context, venueID shared.VenueID) (state int, ok bool, err error)
}

// Notification is the bundle the Notifier writes downstream. Carries
// enough context for the webhook + push templates without forcing
// the alerts service to know the wire format.
type Notification struct {
	Alert      Alert
	InfraName  string
	InfraType  string
	InfraMAC   string // device serial / MAC, written into webhook infra.mac
	InfraModel string // hardware model, written into webhook infra.model
	OrgName    string
	VenueName  string
	VenueID    shared.VenueID
}

// RaiseParams are the columns the alerts INSERT writes.
type RaiseParams struct {
	OrgID            shared.OrgID
	VenueID          shared.VenueID
	InfraID          shared.InfraID
	Code             Code
	Severity         Severity
	DisplayName      string
	Description      string
	MetadataJSON     []byte
	AffectedJSON     []byte
}

// AckParams are the WHERE-clause selectors for the alerts UPDATE.
// MetadataJSON is set only when the alert has a sub-key (e.g. AAA)
// so we don't ack siblings.
type AckParams struct {
	InfraID      shared.InfraID
	Code         Code
	MetadataJSON []byte // nil when the alert has no sub-key
}

// Service is the state-machine: takes signals, consults history,
// decides Raise/Ack, persists, notifies, and updates history.
type Service struct {
	store    Store
	history  AlarmHistory
	notifier Notifier
	venue    VenueLookup
	// now returns the current wall-clock time. Defaults to time.Now;
	// tests inject a fixed clock for the timestamp-drift evaluator.
	now func() time.Time
}

// Config bundles deps.
type Config struct {
	Store    Store
	History  AlarmHistory
	Notifier Notifier
	// Venue is optional. When nil, EvaluateState falls back to the
	// VenueState carried on infraCtx (which can be stale because the
	// infra cache has no TTL).
	Venue VenueLookup
	// Now is optional. When nil, defaults to time.Now.
	Now func() time.Time
}

// NewService validates and returns a Service.
func NewService(cfg Config) (*Service, error) {
	if cfg.Store == nil {
		return nil, errors.New("alerts: store required")
	}
	if cfg.History == nil {
		return nil, errors.New("alerts: history required")
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	// Notifier may be nil — alerts still get persisted, downstream
	// notifications skipped.
	// Venue may be nil — fall back to infraCtx.Infra.VenueState in
	// EvaluateState below. Production wiring always passes one.
	return &Service{
		store:    cfg.Store,
		history:  cfg.History,
		notifier: cfg.Notifier,
		venue:    cfg.Venue,
		now:      now,
	}, nil
}

// EvaluateState is the top-level entry point invoked by the state
// flow's orchestrator after a successful DB commit. Steps:
//
//  1. Skip the entire evaluation if the venue is not in "live" state
//     OR the org-type is one of the suppressed values.
//  2. Read temperature thresholds from history.
//  3. Build all simple, AAA, DNS, and temperature signals.
//  4. For each signal, consult history and emit Raise/Ack/Noop.
//  5. Run the persistence step + notification for any Raise/Ack.
//  6. Rewrite history to match the evaluated state.
func (s *Service) EvaluateState(ctx context.Context, in StateInputs) error {
	// 1. Gating — venue/org-type filter. Skip alerts when venue is
	// missing/unknown (0) or not in the "live" state (4). OrgType 4
	// is also suppressed.
	//
	// We re-read venue state via VenueLookup rather than trusting
	// infraCtx.Infra.VenueState because the infra cache has no TTL,
	// so a venue that transitions commissioning→live in the DB would
	// otherwise never reach alert evaluation.
	venueState := in.InfraCtx.Infra.VenueState
	if s.venue != nil {
		if state, ok, err := s.venue.GetVenueState(ctx, in.InfraCtx.Infra.VenueID); err == nil && ok {
			venueState = state
		}
	}
	if venueState != 4 {
		return nil
	}
	if in.InfraCtx.Infra.OrgTypeID == 4 {
		return nil
	}

	// 2. Thresholds (best-effort; missing metadata → all-zero, in
	// which case the temperature condition emits nothing).
	thresh, _ := s.history.TemperatureThresholds(ctx, in.InfraCtx.Infra.InfraTypeID)

	signals := make([]Signal, 0, 16)
	signals = append(signals, EvaluateSimple(in)...)
	signals = append(signals, EvaluateAAA(in)...)
	signals = append(signals, EvaluateDNS(in)...)
	tempSignals, err := s.evaluateTemperature(ctx, in, thresh)
	if err != nil {
		return err
	}
	signals = append(signals, tempSignals...)
	driftSignals, err := s.evaluateTimestampDrift(ctx, in)
	if err != nil {
		return err
	}
	signals = append(signals, driftSignals...)

	// Speed alarm has the alarm_config disablement check.
	for i, sig := range signals {
		if sig.Code == CodeSpeed && sig.Active {
			disabled, err := s.store.IsAlarmDisabled(ctx, in.InfraCtx.Infra.InfraID, in.InfraCtx.Infra.OrgID, CodeSpeed)
			if err == nil && disabled {
				signals[i].Active = false
			}
		}
	}

	// 3 + 4. Membership-driven Raise/Ack.
	for _, sig := range signals {
		if err := s.applySignal(ctx, in, sig); err != nil {
			return err
		}
	}

	// 5. DNS-specific recovery: any subkey that's currently in
	// history but NOT in this message's failing list must be acked.
	if err := s.ackRecoveredDNS(ctx, in); err != nil {
		return err
	}
	return nil
}

func (s *Service) applySignal(ctx context.Context, in StateInputs, sig Signal) error {
	if sig.Code == "" {
		return nil
	}
	wasActive, err := s.history.Member(ctx, sig.Code, in.InfraCtx.Infra.InfraID, in.InfraCtx.Infra.DeviceSerial, sig.Subkey)
	if err != nil {
		return fmt.Errorf("alerts: history member: %w", err)
	}

	switch {
	case sig.Active && !wasActive:
		if err := s.raise(ctx, in, sig); err != nil {
			return err
		}
		return s.history.Add(ctx, sig.Code, in.InfraCtx.Infra.InfraID, in.InfraCtx.Infra.DeviceSerial, sig.Subkey)
	case !sig.Active && wasActive:
		if err := s.acknowledge(ctx, in, sig); err != nil {
			return err
		}
		return s.history.Remove(ctx, sig.Code, in.InfraCtx.Infra.InfraID, in.InfraCtx.Infra.DeviceSerial, sig.Subkey)
	default:
		return nil
	}
}

func (s *Service) ackRecoveredDNS(ctx context.Context, in StateInputs) error {
	currentlyFailing := map[string]struct{}{}
	for _, ip := range in.DNSFails {
		currentlyFailing[ip] = struct{}{}
	}
	cached, err := s.history.Members(ctx, CodeDNSUnreachable, in.InfraCtx.Infra.InfraID, in.InfraCtx.Infra.DeviceSerial)
	if err != nil {
		return fmt.Errorf("alerts: dns history: %w", err)
	}
	for _, ip := range cached {
		if _, still := currentlyFailing[ip]; still {
			continue
		}
		sig := Signal{
			Code:        CodeDNSUnreachable,
			Active:      false,
			Subkey:      ip,
			Metadata:    map[string]any{"ip_address": ip},
			DisplayName: "DNS server is unreachable",
		}
		if err := s.acknowledge(ctx, in, sig); err != nil {
			return err
		}
		if err := s.history.Remove(ctx, CodeDNSUnreachable, in.InfraCtx.Infra.InfraID, in.InfraCtx.Infra.DeviceSerial, ip); err != nil {
			return err
		}
	}
	return nil
}

// evaluateTemperature implements the 5-case state machine. The
// generic applySignal already does raise-on-active-without-history
// and ack-on-history-without-active, so we just compute the desired
// POST-state for danger and throttling and let the diff machinery
// handle persistence.
//
// Cases:
//
//	1. danger condition AND no prior danger → raise alr_13
//	2. throttling condition AND no prior throttling AND no prior danger → raise alr_12
//	3. throttling condition AND prior danger AND no prior throttling
//	   → ack alr_13 + raise alr_12 (transition fix-up)
//	4. no danger condition AND prior danger → ack alr_13
//	5. no throttling condition AND prior throttling AND no danger condition → ack alr_12
//
// Implemented as: post_danger = is_danger; post_throttle = is_throttling
// EXCEPT case 3 where post_danger=false even though wasDanger was true.
// applySignal then derives raise/ack from prior membership.
//
// DisplayName / Description vary by case and are surfaced via Signal
// overrides so raise/acknowledge use them instead of the catalog
// defaults.
func (s *Service) evaluateTemperature(ctx context.Context, in StateInputs, t TemperatureThresholds) ([]Signal, error) {
	cond := EvaluateTemperatureCondition(in, t)
	if !cond.HasDanger && !cond.HasThrottling && !cond.HasMinimum {
		return nil, nil
	}

	infraType := infraTypeName(in.InfraCtx.Infra.InfraCategory)
	highDispl := "High temperature reported by " + infraType
	lowDispl := "Low temperature reported by " + infraType
	throtDispl := "Throttle temperature reported by " + infraType

	// Pick the danger display + description based on which side of
	// the band we breached.
	dangerDispl := highDispl
	dangerDesc := "The temperature of " + infraType + " has exceeded the danger threshold"
	if cond.DangerLow {
		dangerDispl = lowDispl
		dangerDesc = "The temperature of " + infraType + " has fallen below minimum threshold"
	}
	throtDesc := "The temperature of " + infraType + " has exceeded the throttling threshold"

	// Prior history.
	hadDanger, err := s.history.Member(ctx, CodeTempDanger, in.InfraCtx.Infra.InfraID, in.InfraCtx.Infra.DeviceSerial, "")
	if err != nil {
		return nil, fmt.Errorf("alerts: temp danger history: %w", err)
	}
	hadThrott, err := s.history.Member(ctx, CodeTempThrottling, in.InfraCtx.Infra.InfraID, in.InfraCtx.Infra.DeviceSerial, "")
	if err != nil {
		return nil, fmt.Errorf("alerts: temp throttling history: %w", err)
	}

	// Desired post-state. Default: post = current condition.
	postDanger := cond.IsDanger
	postThrott := cond.IsThrottling

	// Case 3 transition: when we move from danger to throttling
	// (throttling now active, was-danger true, was-throttling false)
	// the danger alarm is explicitly cleared. The default mapping
	// already does that since cond.IsDanger=false in this case.
	// Spelled out for clarity:
	if cond.IsThrottling && hadDanger && !hadThrott {
		// post: danger=false, throttle=true — already what default
		// gives us; nothing extra to do here. The diff machinery
		// will: ack alr_13 (was T, post F) and raise alr_12 (was F,
		// post T).
		_ = postDanger
		_ = postThrott
	}

	// Direct-jump suppression: when the device crosses straight from
	// the throttling band to the danger band (alr_12 already open,
	// no alr_13 yet), Python raises alr_13 but leaves alr_12 OPEN —
	// it never touches the throttling alarm in this path (case 1
	// fires; cases 4 and 5 are both gated by `not is_danger_condition`,
	// state_service.py:1126/1134). EvaluateTemperatureCondition
	// suppresses IsThrottling when in the danger band, which would
	// otherwise ack alr_12. Re-assert hadThrott so applySignal sees
	// "still active" and emits no transition for alr_12.
	if cond.IsDanger && hadThrott {
		postThrott = true
	}

	// Build the signals.
	dangerMeta := map[string]any{
		"infra_category_name":              infraCategoryNameForMeta(in.InfraCtx.Infra.InfraCategory),
		"infra_name":                       in.InfraCtx.Infra.InfraName,
		"infra_id":                         in.InfraCtx.Infra.InfraID.Int64(),
		"current_temperature":              cond.Current,
		"minimum_threshold_temperature":    cond.MinThreshold,
		"throttling_threshold_temperature": cond.ThrottThresh,
		"danger_threshold_temperature":     cond.DangerThresh,
		// Description is added to the danger metadata only on the
		// active (raise) path; the ack path does not repeat it.
	}
	if postDanger {
		dangerMeta["description"] = dangerDesc
	}
	throtMeta := map[string]any{
		"infra_category_name":              infraCategoryNameForMeta(in.InfraCtx.Infra.InfraCategory),
		"infra_name":                       in.InfraCtx.Infra.InfraName,
		"infra_id":                         in.InfraCtx.Infra.InfraID.Int64(),
		"current_temperature":              cond.Current,
		"minimum_threshold_temperature":    cond.MinThreshold,
		"throttling_threshold_temperature": cond.ThrottThresh,
		"danger_threshold_temperature":     cond.DangerThresh,
	}

	return []Signal{
		{
			Code:        CodeTempDanger,
			Active:      postDanger,
			Metadata:    dangerMeta,
			DisplayName: dangerDispl,
			Description: dangerDesc,
		},
		{
			Code:        CodeTempThrottling,
			Active:      postThrott,
			Metadata:    throtMeta,
			DisplayName: throtDispl,
			Description: throtDesc,
		},
	}, nil
}

// evaluateTimestampDrift implements the alr_16 hysteresis rule
// (state_service.py:1295-1315). Compares the message payload's
// timestamp against wall-clock now:
//
//   - drift > 3 days AND no prior alarm  → Active=true   (raise)
//   - drift < 2 days AND prior alarm     → Active=false  (ack)
//   - in the 2-3 day band                → no transition (Active==wasActive)
//
// Returning Active==wasActive keeps applySignal in Noop, so the
// hysteresis band suppresses both raise and ack.
func (s *Service) evaluateTimestampDrift(ctx context.Context, in StateInputs) ([]Signal, error) {
	if in.Timestamp.IsZero() {
		return nil, nil
	}
	infraID := in.InfraCtx.Infra.InfraID
	mac := in.InfraCtx.Infra.DeviceSerial
	wasActive, err := s.history.Member(ctx, CodeTimestampDrift, infraID, mac, "")
	if err != nil {
		return nil, fmt.Errorf("alerts: timestamp drift history: %w", err)
	}

	driftDays := math.Abs(s.now().Sub(in.Timestamp).Hours()) / 24.0

	var active bool
	switch {
	case driftDays > TimestampDriftRaiseDays && !wasActive:
		active = true
	case driftDays < TimestampDriftAckDays && wasActive:
		active = false
	default:
		// In-band: preserve current state so the diff machinery emits
		// no transition.
		active = wasActive
	}

	meta := map[string]any{
		"infra_category_name": infraCategoryNameForMeta(in.InfraCtx.Infra.InfraCategory),
		"infra_name":          in.InfraCtx.Infra.InfraName,
		"infra_id":            infraID.Int64(),
		"drift_days":          roundTo2dp(driftDays),
		"payload_timestamp":   in.Timestamp.Format(time.RFC3339Nano),
	}

	return []Signal{{
		Code:        CodeTimestampDrift,
		Active:      active,
		Metadata:    meta,
		DisplayName: "Clock not synced",
	}}, nil
}

// roundTo2dp rounds f to two decimal places (matching Python's
// round(drift_days, 2)).
func roundTo2dp(f float64) float64 {
	return math.Round(f*100) / 100
}

// infraCategoryNameForMeta returns the "AP"|"Switch" string attached
// to alert metadata.
func infraCategoryNameForMeta(c int) string {
	if c == 2 {
		return "Switch"
	}
	return "AP"
}

func (s *Service) raise(ctx context.Context, in StateInputs, sig Signal) error {
	entry := Lookup(sig.Code)
	displayName := entry.DisplayName
	if sig.DisplayName != "" {
		displayName = sig.DisplayName
	}
	desc := sig.Description
	if desc == "" {
		desc = renderTemplate(entry.DescriptionTmpl, in.InfraCtx.Infra.DeviceSerial, sig.Metadata)
	}
	metaJSON := encodeMetadata(sig.Metadata)
	// affected_entities is a JSON LIST of {"infra_id", "infra_name",
	// "infra_category"} where infra_category is the lowercase type
	// ("ap"|"switch"). Downstream webhook + alert UI parsers depend
	// on the list wrapper and the exact key set; do not change
	// without coordinating with consumers.
	affectedJSON := encodeAffectedEntities(in.InfraCtx.Infra)

	id, err := s.store.Raise(ctx, RaiseParams{
		OrgID:        in.InfraCtx.Infra.OrgID,
		VenueID:      in.InfraCtx.Infra.VenueID,
		InfraID:      in.InfraCtx.Infra.InfraID,
		Code:         sig.Code,
		Severity:     entry.DefaultSeverity,
		DisplayName:  displayName,
		Description:  desc,
		MetadataJSON: metaJSON,
		AffectedJSON: affectedJSON,
	})
	if err != nil {
		return fmt.Errorf("alerts: raise %s: %w", sig.Code, err)
	}
	return s.notify(ctx, in, sig, ActionRaise, id, entry, desc)
}

func (s *Service) acknowledge(ctx context.Context, in StateInputs, sig Signal) error {
	entry := Lookup(sig.Code)
	desc := sig.Description
	if desc == "" {
		desc = renderTemplate(entry.DescriptionTmpl, in.InfraCtx.Infra.DeviceSerial, sig.Metadata)
	}
	// Only AAA + DNS alarms use a metadata_payload filter on ack
	// (sub-key disambiguation across multiple servers). Other codes
	// match purely on infra_id + alert_code, because raise/ack
	// metadata can differ (e.g. alr_13 carries "description" on raise
	// but not on ack).
	var ackMeta []byte
	if needsMetadataFilter(sig.Code) {
		ackMeta = encodeAckMetadata(sig.Code, sig.Metadata)
	}
	ids, err := s.store.Acknowledge(ctx, AckParams{
		InfraID:      in.InfraCtx.Infra.InfraID,
		Code:         sig.Code,
		MetadataJSON: ackMeta,
	})
	if err != nil {
		return fmt.Errorf("alerts: ack %s: %w", sig.Code, err)
	}
	// Python emits one webhook per ack'd row. UPDATE can match >1 open
	// alert when stale rows were left behind by earlier runs or a
	// concurrent raise — fan out so the closed_alerts migration and
	// webhook fanout stay 1:1 with the rows that actually transitioned.
	if len(ids) == 0 {
		return s.notify(ctx, in, sig, ActionAck, 0, entry, desc)
	}
	for _, id := range ids {
		if err := s.notify(ctx, in, sig, ActionAck, id, entry, desc); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) notify(ctx context.Context, in StateInputs, sig Signal, action Action, alertID int64, entry CatalogEntry, desc string) error {
	if s.notifier == nil {
		return nil
	}
	// Webhook display_name + DB display_name must agree (Python writes
	// the same `display_name` string into both, see state_service.py
	// create_alert_params line 1005 + _process_alert_webhooks line
	// 1480). Resolve per-emit override first; fall back to the catalog.
	displayName := sig.DisplayName
	if displayName == "" {
		displayName = entry.DisplayName
	}
	return s.notifier.NotifyAlert(ctx, Notification{
		Alert: Alert{
			Code:        sig.Code,
			Severity:    entry.DefaultSeverity,
			Action:      action,
			OrgID:       in.InfraCtx.Infra.OrgID,
			VenueID:     in.InfraCtx.Infra.VenueID,
			InfraID:     in.InfraCtx.Infra.InfraID,
			AlertID:     alertID,
			Timestamp:   in.Timestamp,
			DisplayName: displayName,
			Description: desc,
			Metadata:    sig.Metadata,
		},
		InfraName:  in.InfraCtx.Infra.InfraName,
		InfraType:  infraTypeName(in.InfraCtx.Infra.InfraCategory),
		InfraMAC:   in.InfraCtx.Infra.DeviceSerial.String(),
		InfraModel: in.InfraCtx.Infra.InfraSerial,
		OrgName:    in.InfraCtx.Infra.OrgName,
		VenueName:  in.InfraCtx.Infra.VenueName,
		VenueID:    in.InfraCtx.Infra.VenueID,
	})
}

// renderTemplate substitutes {device_serial}, {ip_address},
// {aaa_server}, {aaa_port}, {aaa_rtt_avg} placeholders with values
// from meta. Unknown placeholders are passed through unchanged. We
// avoid importing text/template since the placeholders are fixed.
func renderTemplate(tmpl string, mac shared.MAC, meta map[string]any) string {
	out := tmpl
	out = replace(out, "{device_serial}", mac.String())
	if v, ok := meta["ip_address"]; ok {
		out = replace(out, "{ip_address}", asString(v))
	}
	if v, ok := meta["aaa_server"]; ok {
		out = replace(out, "{aaa_server}", asString(v))
	}
	if v, ok := meta["aaa_port"]; ok {
		out = replace(out, "{aaa_port}", asString(v))
	}
	if v, ok := meta["aaa_rtt_avg"]; ok {
		out = replace(out, "{aaa_rtt_avg}", asString(v))
	}
	return out
}

// needsMetadataFilter reports whether the ack UPDATE must include a
// metadata_payload predicate. Matches Python's split between
// alert_ack_query (no filter) and alert_ack_query_with_description.
// AAA + DNS alarms can have multiple concurrent instances per infra
// keyed by server/port, so the filter is required to avoid acking
// siblings. Other alarms are 1-per-infra and skip the filter.
func needsMetadataFilter(code Code) bool {
	switch code {
	case CodeAAANoResponse, CodeAAASlowResponse, CodeDNSUnreachable:
		return true
	}
	return false
}

// encodeAckMetadata produces the ack-filter blob. Per-code, only the
// identity keys participate so per-message-variable fields (e.g.
// aaa_rtt_avg on alr_7) don't break the auto-clear UPDATE's exact
// metadata_payload match against the stored row.
func encodeAckMetadata(code Code, meta map[string]any) []byte {
	var keep []string
	switch code {
	case CodeAAANoResponse, CodeAAASlowResponse:
		keep = []string{"aaa_server", "aaa_port"}
	case CodeDNSUnreachable:
		keep = []string{"ip_address"}
	default:
		return encodeMetadata(meta)
	}
	filtered := make(map[string]any, len(keep))
	for _, k := range keep {
		if v, ok := meta[k]; ok {
			filtered[k] = v
		}
	}
	return encodeMetadata(filtered)
}

// encodeMetadata returns a deterministic JSON encoding of meta. Used
// for both the alerts.metadata_payload column and the affected_entities
// JSON. We hand-roll a tiny encoder so this hot path doesn't pull
// encoding/json into the alerts package.
func encodeMetadata(meta map[string]any) []byte {
	if len(meta) == 0 {
		return []byte("{}")
	}
	// Stable ordering: sort keys so identical metadata always
	// produces identical bytes (matters for the Ack WHERE-match).
	keys := make([]string, 0, len(meta))
	for k := range meta {
		keys = append(keys, k)
	}
	// Tiny stable sort.
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j-1] > keys[j]; j-- {
			keys[j-1], keys[j] = keys[j], keys[j-1]
		}
	}
	buf := make([]byte, 0, 64)
	buf = append(buf, '{')
	for i, k := range keys {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = appendQuoted(buf, k)
		buf = append(buf, ':')
		buf = appendValue(buf, meta[k])
	}
	buf = append(buf, '}')
	return buf
}

func appendQuoted(buf []byte, s string) []byte {
	buf = append(buf, '"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '"', '\\':
			buf = append(buf, '\\', c)
		default:
			buf = append(buf, c)
		}
	}
	return append(buf, '"')
}

func appendValue(buf []byte, v any) []byte {
	switch t := v.(type) {
	case string:
		return appendQuoted(buf, t)
	case int:
		return append(buf, []byte(itoa(t))...)
	case int64:
		return append(buf, []byte(itoa(int(t)))...)
	case bool:
		if t {
			return append(buf, "true"...)
		}
		return append(buf, "false"...)
	case nil:
		return append(buf, "null"...)
	default:
		return appendQuoted(buf, asString(t))
	}
}

func asString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case int:
		return itoa(t)
	case int64:
		return itoa(int(t))
	case bool:
		if t {
			return "true"
		}
		return "false"
	default:
		return ""
	}
}

func replace(s, old, new string) string {
	return strings.ReplaceAll(s, old, new)
}

// infraTypeName returns the display-string form Python passes as
// `infra_type` (lowercase "switch" for switch, uppercase "AP" for AP).
// Used in the per-infra alarm display strings ("High temperature
// reported by switch", etc).
func infraTypeName(c int) string {
	if c == 2 {
		return "switch"
	}
	return "AP"
}

// encodeAffectedEntities builds the JSONB list written into the
// alerts.affected_entities column:
//
//	[{"infra_id": <int>, "infra_name": "<name>", "infra_category": "ap"|"switch"}]
//
// The category value is *lowercase* — "switch" when the DB category
// is 2, otherwise "ap". Downstream consumers parse this exactly.
//
// Hand-rolled to preserve the key order (infra_id, infra_name,
// infra_category) expected by consumers.
func encodeAffectedEntities(infra infrastructure.Infrastructure) []byte {
	cat := "ap"
	if infra.InfraCategory == 2 {
		cat = "switch"
	}
	var b []byte
	b = append(b, '[', '{')
	b = append(b, `"infra_id":`...)
	b = appendValue(b, infra.InfraID.Int64())
	b = append(b, `,"infra_name":`...)
	b = appendQuoted(b, infra.InfraName)
	b = append(b, `,"infra_category":`...)
	b = appendQuoted(b, cat)
	b = append(b, '}', ']')
	return b
}
