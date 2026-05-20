package flows

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	gjson "github.com/tidwall/gjson"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/connection"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/pipeline"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/worker"
)

// ConnectionProcessor is the pipeline.Processor implementation for the
// CGW connection topic. It owns parsing for the four CGW payload kinds
// and delegates orchestration to *connection.Service.
//
// Ordering is strict-per-MAC: messages within a partition are
// processed in offset order. The MAC is also the Kafka partition key
// in the producer's contract, so per-device FIFO holds across the
// fleet without keyed-dispatcher fan-out.
type ConnectionProcessor struct {
	service *connection.Service
	topic   string
}

// NewConnectionProcessor constructs the processor for the given
// configured connection topic name.
func NewConnectionProcessor(topic string, service *connection.Service) (*ConnectionProcessor, error) {
	if service == nil {
		return nil, errors.New("connection processor: service required")
	}
	if topic == "" {
		return nil, errors.New("connection processor: topic required")
	}
	return &ConnectionProcessor{topic: topic, service: service}, nil
}

// Parse implements pipeline.Processor. Returns *connection.Event on
// success or pipeline.Permanent on malformed payloads — the
// middleware routes those to the DLQ.
func (p *ConnectionProcessor) Parse(raw []byte) (pipeline.Event, error) {
	ev, err := parseCGWConnection(raw)
	if err != nil {
		return nil, pipeline.Permanent(err)
	}
	return ev, nil
}

// Ordering implements pipeline.Processor. The connection flow uses
// strict-per-partition ordering. The Kafka partition key is the MAC
// already, so we don't need a sub-key dispatcher.
func (p *ConnectionProcessor) Ordering() worker.TopicSpec {
	return worker.TopicSpec{
		Topic:       p.topic,
		Mode:        worker.OrderStrict,
		Parallelism: 1,
	}
}

// Process implements pipeline.Processor. Type-asserts the event and
// delegates to the connection service.
func (p *ConnectionProcessor) Process(ctx context.Context, event pipeline.Event) error {
	ev, ok := event.(*connection.Event)
	if !ok {
		return pipeline.Permanent(fmt.Errorf("connection processor: unexpected event type %T", event))
	}
	return p.service.Process(ctx, ev)
}

// parseCGWConnection routes by the top-level "type" field. The four
// supported kinds map directly onto connection.Kind. The legacy
// "topomap_*" aliases (emitted by the topology topic in some bridge
// scenarios) are normalized to their infra_join / infra_leave
// equivalents.
func parseCGWConnection(raw []byte) (*connection.Event, error) {
	if len(raw) == 0 {
		return nil, errors.New("connection: empty payload")
	}
	if !gjson.ValidBytes(raw) {
		return nil, errors.New("connection: invalid json")
	}

	typeRes := gjson.GetBytes(raw, "type")
	if !typeRes.Exists() {
		return nil, errors.New("connection: missing 'type'")
	}
	kindStr := typeRes.String()
	switch kindStr {
	case "topomap_infra_join":
		kindStr = "infra_join"
	case "topomap_infra_leave":
		kindStr = "infra_leave"
	}

	header, err := parseCloudHeader(raw)
	if err != nil {
		return nil, err
	}

	macRes := gjson.GetBytes(raw, "infra_group_infra")
	if !macRes.Exists() {
		return nil, errors.New("connection: missing 'infra_group_infra'")
	}
	mac, err := shared.ParseMAC(macRes.String())
	if err != nil {
		return nil, fmt.Errorf("connection: parse mac: %w", err)
	}

	tsRes := gjson.GetBytes(raw, "timestamp")
	if !tsRes.Exists() {
		return nil, errors.New("connection: missing 'timestamp'")
	}
	tsValue, payloadEpoch, err := readEpoch(tsRes)
	if err != nil {
		return nil, fmt.Errorf("connection: timestamp: %w", err)
	}

	ev := &connection.Event{
		DeviceSerial: mac,
		Timestamp:    tsValue,
		PayloadEpoch: payloadEpoch,
		CloudHeader:  header,
	}

	switch kindStr {
	case string(connection.KindInfraJoin):
		ev.Kind = connection.KindInfraJoin
		ev.Status = connection.StatusConnected
		if err := fillInfraJoin(ev, raw); err != nil {
			return nil, err
		}
	case string(connection.KindInfraLeave):
		ev.Kind = connection.KindInfraLeave
		ev.Status = connection.StatusDisconnected
	case string(connection.KindCloudConnectMark):
		ev.Kind = connection.KindCloudConnectMark
		ev.Status = connection.StatusConnected
		fillCloudMark(ev, raw)
	case string(connection.KindCloudDisconnectMark):
		ev.Kind = connection.KindCloudDisconnectMark
		ev.Status = connection.StatusDisconnected
		fillCloudMark(ev, raw)
	case string(connection.KindCloudDisconnection):
		// Legacy controller payload. DB writes mirror infra_leave, but
		// the InfraPayload carries `details.cause`. We preserve the
		// distinct Kind so the publish path can branch on it.
		ev.Kind = connection.KindCloudDisconnection
		ev.Status = connection.StatusDisconnected
	default:
		return nil, fmt.Errorf("connection: unsupported type %q", kindStr)
	}
	return ev, nil
}

// readEpoch returns the parsed time.Time plus the original epoch
// number so downstream payloads can quote the original units.
func readEpoch(r gjson.Result) (time.Time, int64, error) {
	switch r.Type {
	case gjson.Number:
		n := r.Int()
		t, perr := shared.ParseEpoch(n)
		if perr != nil {
			return time.Time{}, 0, perr
		}
		return t, n, nil
	case gjson.String:
		t, perr := shared.ParseEpoch(r.Str)
		if perr != nil {
			return time.Time{}, 0, perr
		}
		// We still want to surface the int form when the string is
		// numeric; otherwise we fall back to 0 (informational only).
		var asInt int64
		if v, ok := stringToInt64(r.Str); ok {
			asInt = v
		}
		return t, asInt, nil
	default:
		return time.Time{}, 0, fmt.Errorf("unsupported timestamp type %v", r.Type)
	}
}

// readEpochTyped is a strongly-typed wrapper around readEpoch used
// where the caller knows it wants a (time.Time, int64).
func stringToInt64(s string) (int64, bool) {
	var n int64
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int64(c-'0')
	}
	return n, len(s) > 0
}

// fillInfraJoin parses the inner connect_message_payload and
// populates the infra_join-specific fields. The inner payload is JSON
// that may arrive in either of two shapes:
//
//   - legacy: a JSON-encoded string (the producer wraps the object in
//     quotes and escapes inner quotes — `"{\"params\":{...}}"`).
//   - current: a nested JSON object (`{"params":{...}}`).
//
// gjson's .String() returns the inner JSON text in either case (the
// raw quoted bytes for the string form, the object's serialized
// representation for the object form), so we accept both transparently.
func fillInfraJoin(ev *connection.Event, raw []byte) error {
	innerJSON := gjson.GetBytes(raw, "connect_message_payload").String()
	if innerJSON == "" {
		// Some test payloads omit the inner JSON; treat it as a join
		// without capabilities rather than an error.
		ev.PublicIP = parsePublicIP(gjson.GetBytes(raw, "infra_public_ip").Str)
		return nil
	}
	inner := []byte(innerJSON)
	if !gjson.ValidBytes(inner) {
		return errors.New("connection: invalid connect_message_payload json")
	}

	params := gjson.GetBytes(inner, "params")
	if !params.Exists() {
		return errors.New("connection: missing connect_message_payload.params")
	}

	if v := params.Get("firmware"); v.Exists() {
		ev.ReportedFirmware = v.String()
	}
	if v := params.Get("reason"); v.Exists() {
		ev.RebootReason = v.String()
	}
	if cap := params.Get("capabilities"); cap.Exists() {
		if v := cap.Get("compatible"); v.Exists() {
			ev.TipCompatModel = v.String()
		}
		if v := cap.Get("poe-capabilities.power-budget"); v.Exists() {
			pb := v.Int()
			ev.PowerBudget = &pb
		}
	}
	if dhcp := params.Get("dhcp-vsi.up0v0"); dhcp.Exists() {
		ev.DhcpVSIJSON = normalizeDhcpVSI(dhcp)
	}
	if wifi := params.Get("wifi-macaddresses.wifi-macaddresses"); wifi.IsArray() {
		ev.WifiMACs = parseWifiMACs(wifi)
	}
	if cert := gjson.GetBytes(raw, "certificate_metadata"); cert.Exists() && cert.Type != gjson.Null {
		ev.CertMetadata = []byte(cert.Raw)
	}
	ev.PublicIP = parsePublicIP(gjson.GetBytes(raw, "infra_public_ip").Str)
	return nil
}

// fillCloudMark reads the orgId/venueId fields that cloud_*_mark
// payloads embed at the top level.
func fillCloudMark(ev *connection.Event, raw []byte) {
	if v := gjson.GetBytes(raw, "orgId"); v.Exists() {
		o := shared.OrgID(v.Int())
		ev.MarkOrg = &o
	}
	if v := gjson.GetBytes(raw, "venueId"); v.Exists() {
		ven := shared.VenueID(v.Int())
		ev.MarkVenue = &ven
	}
}

// normalizeDhcpVSI strips a leading "0x"/"0X" from the value field
// and returns the JSON-serialized object. The (possibly modified)
// gjson result is re-rendered as a string so the encoding stays
// stable.
func normalizeDhcpVSI(node gjson.Result) string {
	v := node.Get("value")
	rendered := node.Raw
	if v.Exists() && v.Type == gjson.String {
		raw := v.Str
		if strings.HasPrefix(raw, "0x") || strings.HasPrefix(raw, "0X") {
			stripped := raw[2:]
			// Replace the value field via gjson's raw-string slice.
			// For simplicity and parity, re-marshal manually using
			// json.Marshal on a synthetic map; this allocation only
			// fires on payloads that include dhcp-vsi.
			repl := map[string]any{}
			node.ForEach(func(k, val gjson.Result) bool {
				if k.Str == "value" {
					repl[k.Str] = stripped
					return true
				}
				switch val.Type {
				case gjson.String:
					repl[k.Str] = val.Str
				case gjson.Number:
					repl[k.Str] = val.Num
				case gjson.True:
					repl[k.Str] = true
				case gjson.False:
					repl[k.Str] = false
				default:
					repl[k.Str] = val.Value()
				}
				return true
			})
			if buf, err := marshalJSON(repl); err == nil {
				rendered = string(buf)
			}
		}
	}
	return rendered
}

// parseWifiMACs extracts the per-band BSSID arrays. The "band"
// field uses a nested-array shape ([["5G"]]); we read band[0][0].
func parseWifiMACs(arr gjson.Result) []connection.WifiMACEntry {
	var out []connection.WifiMACEntry
	arr.ForEach(func(_, item gjson.Result) bool {
		band := ""
		if b := item.Get("band"); b.IsArray() {
			b.ForEach(func(_, inner gjson.Result) bool {
				if inner.IsArray() {
					inner.ForEach(func(_, leaf gjson.Result) bool {
						band = leaf.String()
						return false
					})
				} else {
					band = inner.String()
				}
				return false
			})
		}
		var bssids []string
		if bs := item.Get("bssids"); bs.IsArray() {
			bs.ForEach(func(_, v gjson.Result) bool {
				bssids = append(bssids, v.String())
				return true
			})
		}
		if band != "" {
			out = append(out, connection.WifiMACEntry{Band: band, BSSIDs: bssids})
		}
		return true
	})
	return out
}

// parsePublicIP extracts the host portion from a
// "<serial>@<ip>:<port>" string. CGW payloads come pre-trimmed to
// "<ip>:<port>"; we tolerate both shapes.
func parsePublicIP(s string) string {
	if s == "" {
		return ""
	}
	// If there's an "@", drop the prefix.
	if at := strings.IndexByte(s, '@'); at >= 0 {
		s = s[at+1:]
	}
	// Split on first ":" to drop the port.
	if colon := strings.IndexByte(s, ':'); colon >= 0 {
		s = s[:colon]
	}
	return s
}
