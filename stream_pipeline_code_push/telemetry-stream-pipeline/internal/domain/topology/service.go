// Package topology owns the orchestrator for the topology consumer.
//
// The topology flow handles three message families:
//
//   1. UE events — client_join / client_leave / client_migrate.
//      Routed to the events service via a CGW-shaped UE event.
//
//   2. cgw_startup_group_notification — handled by the shard-startup
//      sub-flow.
//
//   3. topomap_infra_join / topomap_infra_leave — routing wired but
//      currently disabled.
//
//   4. infrastructure_group_topomap_graph — sequence-tracking exempt;
//      no-op.
//
// The seq-gap detector fires a topomap-generate request to the CGW
// CNC topic when a gap is detected — this is the recovery trigger
// the CGW orchestrator uses to re-emit the missed messages.
package topology

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	gojson "github.com/goccy/go-json"
	"github.com/google/uuid"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/client"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/events"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/infrastructure"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/logging"
)

// CNCPublisher publishes topomap-generate requests to the CGW CNC
// topic. Implementation in internal/transport/delivery/topology.go.
type CNCPublisher interface {
	PublishTopomapGenerate(ctx context.Context, p TopomapGenerateRequest) error
}

// ShardStartupHandler is the contract for the cgw_startup branch.
// Implementation lives in domain/shard_startup.
type ShardStartupHandler interface {
	HandleShardStartup(ctx context.Context, infraGroupID int64) error
}

// TopomapGenerateRequest is the payload published to CNC on gap
// detection. Also reused by the shard-startup follow-up.
type TopomapGenerateRequest struct {
	InfraGroupID int64
	UUID         string

	// ConsumerMetadata is set ONLY for the gap-detection trigger.
	// The shard-startup follow-up omits this block.
	HasConsumerMetadata bool
	SenderPartition     int32
	SenderID            string
}

// Service is the public façade.
type Service struct {
	infra   *infrastructure.Service
	events  *events.Service
	cnc     CNCPublisher
	shard   ShardStartupHandler
	seq     *SeqDetector
	cgwMode bool
}

// Config bundles dependencies.
type Config struct {
	Infra        *infrastructure.Service
	Events       *events.Service
	CNCPublisher CNCPublisher
	ShardStartup ShardStartupHandler
	CGWMode      bool

	// MaxSeqEntries bounds the in-memory seq-detector LRU. 0 → 10000.
	MaxSeqEntries int
}

// NewService validates and constructs.
func NewService(cfg Config) (*Service, error) {
	if cfg.Infra == nil {
		return nil, errors.New("topology: infra service required")
	}
	if cfg.Events == nil {
		return nil, errors.New("topology: events service required")
	}
	return &Service{
		infra:   cfg.Infra,
		events:  cfg.Events,
		cnc:     cfg.CNCPublisher,
		shard:   cfg.ShardStartup,
		seq:     NewSeqDetector(cfg.MaxSeqEntries),
		cgwMode: cfg.CGWMode,
	}, nil
}

// topomapSkipSeqTypes lists payload types that bypass sequence tracking.
var topomapSkipSeqTypes = map[string]struct{}{
	"infrastructure_group_topomap_graph": {},
}

// Process is the entrypoint. The partition argument is passed from
// the consumer middleware so the seq-detector can scope its state
// correctly.
func (s *Service) Process(ctx context.Context, partition int32, raw []byte) error {
	logger := logging.FromContext(ctx)

	var msg map[string]any
	if err := gojson.Unmarshal(raw, &msg); err != nil {
		return fmt.Errorf("topology: parse: %w", err)
	}

	eventType := getString(msg, "type")

	// Sequence tracking — skip for the topomap_graph type.
	if _, skip := topomapSkipSeqTypes[eventType]; !skip {
		infraGroupID := getInt64(msg, "infra_group_id")
		seq := getInt64(msg, "sequence_number")
		if infraGroupID != 0 && seq != 0 {
			outcome, last := s.seq.Track(partition, infraGroupID, seq)
			if outcome == OutcomeGap {
				logger.Warn("topology seq gap detected",
					"partition", partition,
					"infra_group_id", infraGroupID,
					"expected", last+1,
					"got", seq,
				)
				if s.cnc != nil {
					// SenderID mirrors Python's consumer.memberid()
					// fallback ("unknown" when the consumer hasn't
					// joined a group yet). Wiring the real librdkafka
					// memberid through the worker stack would let us
					// drop the literal — tracked separately.
					_ = s.cnc.PublishTopomapGenerate(ctx, TopomapGenerateRequest{
						InfraGroupID:        infraGroupID,
						UUID:                uuid.NewString(),
						HasConsumerMetadata: true,
						SenderPartition:     partition,
						SenderID:            "unknown",
					})
				}
			}
		}
	}

	// Dispatch.
	switch eventType {
	case "infrastructure_group_topomap_graph":
		// No-op.
		return nil
	case "cgw_startup_group_notification":
		if s.shard == nil {
			return nil
		}
		infraGroupID := getInt64(msg, "infra_group_id")
		if infraGroupID == 0 {
			return nil
		}
		return s.shard.HandleShardStartup(ctx, infraGroupID)
	case "topomap_infra_join", "topomap_infra_leave":
		// Currently disabled. Leave the routing here but no-op for
		// now. Re-enabling would route into the connection.Service
		// via an adapter.
		logger.Debug("topomap_infra_* routing disabled", "type", eventType)
		return nil
	default:
		// Default UE event path.
		return s.processUEEvent(ctx, eventType, msg)
	}
}

// processUEEvent handles client_join / client_leave / client_migrate
// messages from the topology topic.
func (s *Service) processUEEvent(ctx context.Context, msgType string, msg map[string]any) error {
	logger := logging.FromContext(ctx)

	// Map the inbound type to a canonical client.* event_type.
	var standardized client.EventType
	switch msgType {
	case "client_join":
		standardized = client.EventClientJoin
	case "client_leave":
		standardized = client.EventClientLeave
	case "client_migrate":
		standardized = client.EventClientMigrate
	default:
		// Unsupported topology message — log + skip.
		logger.Debug("topology: unsupported UE event type", "type", msgType)
		return nil
	}

	// Resolve device_serial — topology MAC has dashes that need
	// stripping. The shared.MAC parser handles dashes natively.
	macStr := getString(msg, "infra_group_infra")
	if macStr == "" {
		macStr = getString(msg, "infra_group_infra_device")
	}
	mac, err := shared.ParseMAC(macStr)
	if err != nil {
		logger.Debug("topology: invalid device MAC", "value", macStr)
		return nil
	}

	infraCtx, err := s.infra.GetContext(ctx, mac, parseCloudHeaderJSON(msg["cloud-header"]))
	if err != nil {
		if !errors.Is(err, infrastructure.ErrNotFound) {
			return fmt.Errorf("topology: infra lookup: %w", err)
		}
		return nil
	}

	// Skip rules: virtual warehouse, disabled infra.
	if int(infraCtx.Infra.OrgTypeID) == 4 {
		return nil
	}
	if !infraCtx.Infra.Enabled {
		return nil
	}

	// Build the UE event inputs. Topology UE events come with a
	// different schema than notification UE events: port_params is
	// nested differently for client_migrate vs client_join/leave,
	// and AAA fields live under aaa_data (not at top level).
	clientMACStr := normalizeColonMAC(getString(msg, "client"))
	clientMAC, _ := shared.ParseMAC(clientMACStr)

	timestamp, _ := shared.ParseEpoch(msg["timestamp"])
	connType := strings.ToLower(getString(msg, "connection_type"))

	in := events.UEEventInputs{
		Topic:        events.TopicTopology,
		EventType:    standardized,
		Timestamp:    timestamp,
		DeviceSerial: mac,
		InfraContext: infraCtx,
		BaseInputs: client.BaseEventInputs{
			DeviceSerial:     mac,
			ClientMAC:        clientMAC,
			ConnType:         connType,
			DisconnectReason: getString(msg, "disconnect_reason"),
			PanID:            optInt64(msg, "pan_id"),
			PskID:            optInt64(msg, "psk_id"),
			// Topology join messages carry the client IP at the top
			// level (Python lifts it into ipv4_addresses; we mirror).
			IPAddress: getString(msg, "ipaddress"),
		},
	}

	// Wire port-params depending on event type. For client_migrate
	// the inline ssid/band/channel fields are at the top level;
	// otherwise they're nested under port_params.
	if standardized == client.EventClientMigrate {
		in.BaseInputs.SSID = getString(msg, "ssid")
		in.BaseInputs.Band = getString(msg, "band")
		in.BaseInputs.Channel = getString(msg, "channel")
		in.BaseInputs.ChannelWidth = getString(msg, "channel_width")
		in.BaseInputs.RSSI = optInt64(msg, "rssi")
		in.BaseInputs.VLANID = getString(msg, "vlan_id")
		// Migrate carries source_data with the prior AP's fields.
		// Decode it into MigrateSourcePayload.
		if src := getMap(msg, "source_data"); src != nil {
			in.BaseInputs.SourcePayload = decodeMigrateSourcePayload(src)
		}
	} else {
		port := getMap(msg, "port_params")
		in.BaseInputs.SSID = getString(port, "ssid")
		in.BaseInputs.Band = getString(port, "band")
		in.BaseInputs.Channel = getString(port, "channel")
		in.BaseInputs.ChannelWidth = getString(port, "channel_width")
		in.BaseInputs.RSSI = optInt64(port, "rssi")
		in.BaseInputs.VLANID = getString(port, "vlan_id")
		in.BaseInputs.CloudID = getString(port, "network_id")
		// Wired-specific fields: port_name lands in the realtime row
		// (for AP wired uplink) and in the switches JSON (for Switch
		// infras). Mirrors Python topology.py:366-378.
		in.BaseInputs.PortName = getString(port, "port_name")
		in.BaseInputs.VlanIDInt = optInt64(port, "vlan_id")
	}

	// AAA — topology messages carry these under aaa_data; the wrapping
	// envelope can be null (wired) or an object (wireless). Mirrors
	// Python topology.py:144-158 which flattens these into the inner
	// payload before passing them on.
	aaaData := getMap(msg, "aaa_data")
	radiusAttrsArr := getList(aaaData, "aaa_radius_attributes")
	in.AAAInputs = client.AAAInnerPayload{
		AAAServer:           getString(aaaData, "aaa_server"),
		AAAPort:             getString(aaaData, "aaa_port"),
		AAARTT:              getString(aaaData, "aaa_rtt"),
		AAAUsername:         getString(aaaData, "aaa_username"),
		AAAReplyMsg:         getString(aaaData, "aaa_replymsg"),
		AAARadiusAttributes: encodeJSON(radiusAttrsArr),
	}

	// Catalog lookup for impact + push-notification metadata. Python
	// drops the message entirely when the standardized type is not in
	// ap_events_json (topology.py:319-321); mirror that gate.
	meta, ok := events.LookupAPEvent(string(standardized))
	if !ok {
		logger.Debug("topology: unknown event type, dropping", "type", string(standardized))
		return nil
	}
	in.EventMeta = meta

	// AP-side wired LAN-port gate. Skip wired events on AP infra
	// when the port name doesn't start with "LAN".
	if connType == client.ClientTypeWired && infraCtx.Infra.InfraCategory == 1 {
		port := getString(getMap(msg, "port_params"), "port_name")
		if port != "" && !strings.HasPrefix(strings.ToUpper(port), "LAN") {
			logger.Debug("topology: skipping wired UE on non-LAN port", "port", port)
			return nil
		}
	}

	return s.events.ProcessUEEvent(ctx, in)
}

// decodeMigrateSourcePayload extracts the prior-AP fields the
// migrate-rewrite payload references. The wire shape carries the
// prior cloud-header under source_data["cloud-header"] (object or
// JSON-encoded string); shasta-infra inside it is the old infra_id.
// Mirrors Python topology.py:184-205 which calls
// self._parse_cloud_header(source_data.get("cloud-header", "")).
//
// AAA fields on the wire live under source_data["aaa_data"]; the
// flat fallback (source_data["aaa_server"], ...) is preserved for
// payloads that pre-flatten the bundle.
func decodeMigrateSourcePayload(src map[string]any) *client.MigrateSourcePayload {
	out := &client.MigrateSourcePayload{
		OldBand:        getString(src, "band"),
		OldChannel:     getString(src, "channel"),
		OldRSSI:        optInt64(src, "rssi"),
		OldSSID:        getString(src, "ssid"),
		OldVlanID:      getString(src, "vlan_id"),
		OldAAAServer:   getString(src, "aaa_server"),
		OldAAAPort:     optInt64(src, "aaa_port"),
		OldAAARTT:      optInt64(src, "aaa_rtt"),
		OldAAAUsername: getString(src, "aaa_username"),
		OldAAAReplyMsg: getString(src, "aaa_replymsg"),
	}
	// Lift nested aaa_data.* over the flat fallback when present.
	if aaa := getMap(src, "aaa_data"); aaa != nil {
		if v := getString(aaa, "aaa_server"); v != "" {
			out.OldAAAServer = v
		}
		if v := optInt64(aaa, "aaa_port"); v != nil {
			out.OldAAAPort = v
		}
		if v := optInt64(aaa, "aaa_rtt"); v != nil {
			out.OldAAARTT = v
		}
		if v := getString(aaa, "aaa_username"); v != "" {
			out.OldAAAUsername = v
		}
		if v := getString(aaa, "aaa_replymsg"); v != "" {
			out.OldAAAReplyMsg = v
		}
	}
	// Parse the prior cloud-header (object or JSON-encoded string)
	// for shasta-infra (the old infra_id).
	if hdr := parseCloudHeaderJSON(src["cloud-header"]); hdr != nil && hdr.InfraID != nil {
		out.OldInfraID = *hdr.InfraID
	}
	return out
}

// parseCloudHeaderJSON handles the topology cloud-header which
// arrives as either a nested object OR a JSON-encoded string.
func parseCloudHeaderJSON(v any) *infrastructure.CloudHeader {
	if v == nil {
		return nil
	}
	switch x := v.(type) {
	case string:
		if x == "" {
			return nil
		}
		var hdr map[string]any
		if err := gojson.Unmarshal([]byte(x), &hdr); err != nil {
			return nil
		}
		return parseCloudHeaderMap(hdr)
	case map[string]any:
		return parseCloudHeaderMap(x)
	}
	return nil
}

func parseCloudHeaderMap(hdr map[string]any) *infrastructure.CloudHeader {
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

// normalizeColonMAC replaces colons with dashes in CGW client MACs.
// Topology emits MACs like "aa:bb:cc:dd:ee:ff"; we strip separators
// at parse time so the MAC type's canonical form holds.
func normalizeColonMAC(s string) string {
	if s == "" {
		return s
	}
	return strings.ReplaceAll(s, ":", "")
}

// encodeJSON marshals v to bytes. Returns nil for nil v.
func encodeJSON(v any) []byte {
	if v == nil {
		return nil
	}
	buf, err := gojson.Marshal(v)
	if err != nil {
		return nil
	}
	return buf
}

// _ keeps time imported.
var _ = time.Time{}

// helpers (mirrors of the notification package's permissive coercion).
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
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case string:
		var n int64
		_, _ = fmt.Sscanf(x, "%d", &n)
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

// getList returns the []any at key. Returns nil for missing/non-list
// values so callers can pass directly into encodeJSON.
func getList(m map[string]any, key string) []any {
	if m == nil {
		return nil
	}
	v, ok := m[key]
	if !ok || v == nil {
		return nil
	}
	if ll, ok := v.([]any); ok {
		return ll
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
