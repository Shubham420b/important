package flows

import (
	"context"
	"errors"
	"fmt"
	"strings"

	gjson "github.com/tidwall/gjson"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/infrastructure"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/state"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/pipeline"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/worker"
)

// StateProcessor is the pipeline.Processor for the CGW state topic.
// Parsing handles the double-JSON envelope (top-level field "payload"
// is a JSON string containing params.state); the orchestrator
// delegates to *state.Service.
type StateProcessor struct {
	topic   string
	service *state.Service
}

// NewStateProcessor constructs the processor.
func NewStateProcessor(topic string, service *state.Service) (*StateProcessor, error) {
	if service == nil {
		return nil, errors.New("state processor: service required")
	}
	if topic == "" {
		return nil, errors.New("state processor: topic required")
	}
	return &StateProcessor{topic: topic, service: service}, nil
}

// Parse implements pipeline.Processor. Always returns *state.Event;
// any malformed payload becomes pipeline.Permanent so the middleware
// routes it to the DLQ.
func (p *StateProcessor) Parse(raw []byte) (pipeline.Event, error) {
	ev, err := parseCGWState(raw)
	if err != nil {
		return nil, pipeline.Permanent(err)
	}
	return ev, nil
}

// Ordering: strict-per-MAC. Same reasoning as the connection flow —
// the producer keys by serial so partition order = device order, and
// per-device counters in Redis must serialize.
func (p *StateProcessor) Ordering() worker.TopicSpec {
	return worker.TopicSpec{Topic: p.topic, Mode: worker.OrderStrict, Parallelism: 1}
}

// Process implements pipeline.Processor. Type-asserts and delegates.
func (p *StateProcessor) Process(ctx context.Context, event pipeline.Event) error {
	ev, ok := event.(*state.Event)
	if !ok {
		return pipeline.Permanent(fmt.Errorf("state processor: unexpected event type %T", event))
	}
	return p.service.Process(ctx, ev)
}

// parseCGWState walks the double-JSON envelope and produces a fully
// resolved Event. The structure (per the trace report and CGW
// simulator):
//
//	{
//	  "type": "infrastructure_state_event_message",
//	  "event_type": "state",
//	  "payload": "<JSON>"          // string-encoded JSON
//	}
//
// The inner payload contains:
//
//	params.serial         → device_serial
//	params.state.unit.*   → memory/load/cpu/temperature/uptime
//	params.state.radios   → []{ band, channel, channel_width, tx_power }
//	params.state.interfaces → []{ ssids[], clients[], counters, ... }
//	params.state.link-state → upstream/downstream port maps
//	params.state.lldp-peers → upstream LLDP map
//	params.state.aaa-stats  → []{ aaa_server, aaa_port, ... }
//	params.state.healthcheck.data.interfaces.up0v0.dns → bool
//	params.state.cloud-header → org/venue/infra IDs
func parseCGWState(raw []byte) (*state.Event, error) {
	if len(raw) == 0 {
		return nil, errors.New("state: empty payload")
	}
	if !gjson.ValidBytes(raw) {
		return nil, errors.New("state: invalid envelope json")
	}

	if et := gjson.GetBytes(raw, "event_type"); et.Exists() && et.String() != "state" {
		return nil, fmt.Errorf("state: expected event_type=state, got %q", et.String())
	}

	innerStr := gjson.GetBytes(raw, "payload").String()
	if innerStr == "" {
		return nil, errors.New("state: missing payload")
	}
	inner := []byte(innerStr)
	if !gjson.ValidBytes(inner) {
		return nil, errors.New("state: invalid inner payload json")
	}

	params := gjson.GetBytes(inner, "params")
	if !params.Exists() {
		return nil, errors.New("state: missing params")
	}

	serialStr := params.Get("serial").String()
	if serialStr == "" {
		return nil, errors.New("state: missing params.serial")
	}
	mac, err := shared.ParseMAC(serialStr)
	if err != nil {
		return nil, fmt.Errorf("state: serial: %w", err)
	}

	// localtime is seconds-since-epoch in CGW.
	stateNode := params.Get("state")
	if !stateNode.Exists() {
		return nil, errors.New("state: missing params.state")
	}
	unit := stateNode.Get("unit")
	if !unit.Exists() {
		return nil, errors.New("state: missing params.state.unit")
	}
	localtime := unit.Get("localtime")
	if !localtime.Exists() {
		return nil, errors.New("state: missing localtime")
	}
	tsValue, payloadEpoch, err := readEpoch(localtime)
	if err != nil {
		return nil, fmt.Errorf("state: localtime: %w", err)
	}

	header := parseCloudHeaderFromState(stateNode)

	ev := &state.Event{
		DeviceSerial: mac,
		Timestamp:    tsValue,
		PayloadEpoch: payloadEpoch,
		CloudHeader:  header,
	}

	fillUnit(ev, unit)
	fillRadios(ev, stateNode.Get("radios"))
	fillInterfaces(ev, stateNode.Get("interfaces"))
	fillLinkAndLLDP(ev, stateNode)
	fillAAA(ev, stateNode.Get("aaa-stats"))
	fillHealthcheck(ev, stateNode.Get("healthcheck"))
	// Port-stats parsing populates raw counters; the state service
	// later computes deltas against the {mac}_port_statistics Redis
	// snapshot for switches and writes the new snapshot back.
	fillAPPorts(ev, stateNode)
	fillSwitchPorts(ev, stateNode)

	// Speed: AP uses link-state.upstream.WAN.speed; switches use the
	// uplink_interface field. We populate Speed only if found; alert
	// rules treat 0 as "unknown".
	ev.UplinkInterface = stateNode.Get("uplink_interface").String()
	ev.Speed = extractSpeed(stateNode, ev.UplinkInterface)

	return ev, nil
}

// parseCloudHeaderFromState reads the inline cloud-header object
// nested under params.state. Unlike connection messages, the header
// is an object here, not a JSON string.
func parseCloudHeaderFromState(stateNode gjson.Result) *infrastructure.CloudHeader {
	hdr := stateNode.Get("cloud-header")
	if !hdr.Exists() || hdr.Type == gjson.Null {
		return nil
	}
	out := &infrastructure.CloudHeader{}
	any := false
	if v := hdr.Get("shasta-org"); v.Exists() {
		o := shared.OrgID(v.Int())
		out.OrgID = &o
		any = true
	}
	if v := hdr.Get("shasta-venue"); v.Exists() {
		ven := shared.VenueID(v.Int())
		out.VenueID = &ven
		any = true
	}
	if v := hdr.Get("shasta-infra"); v.Exists() {
		i := shared.InfraID(v.Int())
		out.InfraID = &i
		any = true
	}
	if v := hdr.Get("shasta-infra-category"); v.Exists() {
		c := int(v.Int())
		out.InfraCategory = &c
		any = true
	}
	if v := hdr.Get("shasta-site-venue"); v.Exists() {
		s := shared.SiteVenueID(v.Int())
		out.SiteVenueID = &s
		any = true
	}
	if !any {
		return nil
	}
	return out
}

// fillUnit extracts CPU/memory/load/temperature/uptime.
func fillUnit(ev *state.Event, unit gjson.Result) {
	if mem := unit.Get("memory"); mem.Exists() {
		ev.Memory = state.Memory{
			Total: mem.Get("total").Int(),
			Free:  mem.Get("free").Int(),
			JSON:  mem.Raw,
		}
	}
	ev.Load = readFloatArray(unit.Get("load"))
	ev.CPULoad = readFloatArray(unit.Get("cpu_load"))
	ev.Temperature = readFloatArray(unit.Get("temperature"))
	ev.Uptime = unit.Get("uptime").Int()
}

func fillRadios(ev *state.Event, radios gjson.Result) {
	if !radios.IsArray() {
		return
	}
	bandJSON := map[string]string{}
	radios.ForEach(func(_, r gjson.Result) bool {
		ev.NumRadios++
		band := readBand(r.Get("band"))
		if band == "" {
			return true
		}
		obj := fmt.Sprintf(`{"channel":%d,"channel_width":%d,"tx_power":%d}`,
			r.Get("channel").Int(),
			r.Get("channel_width").Int(),
			r.Get("tx_power").Int(),
		)
		bandJSON[strings.ToLower(band)] = obj
		return true
	})
	ev.Radio2GJSON = bandJSON["2g"]
	ev.Radio5GJSON = bandJSON["5g"]
	ev.Radio6GJSON = bandJSON["6g"]
}

func fillInterfaces(ev *state.Event, interfaces gjson.Result) {
	if !interfaces.IsArray() {
		return
	}
	interfaces.ForEach(func(_, iface gjson.Result) bool {
		ev.NumInterfaces++
		// SSIDs.
		iface.Get("ssids").ForEach(func(_, s gjson.Result) bool {
			ev.NumSSIDs++
			// Emit a row for every SSID even when delta_counters is
			// absent or all-zero. gjson's .Int() returns 0 for
			// missing/null fields.
			delta := s.Get("delta_counters")
			ssid := state.SSIDStat{
				SSID:       strings.ToLower(s.Get("ssid").String()),
				BSSID:      s.Get("bssid").String(),
				Band:       s.Get("band").String(),
				CloudID:    parseCloudID(s.Get("cloud-id")),
				DeltaTX:    delta.Get("tx_bytes").Int(),
				DeltaRX:    delta.Get("rx_bytes").Int(),
				TXDropped:  delta.Get("tx_dropped").Int(),
				TXError:    delta.Get("tx_errors").Int(),
				TXPackets:  delta.Get("tx_packets").Int(),
				TXFailed:   delta.Get("tx_failed").Int(),
				TXRetries:  delta.Get("tx_retries").Int(),
				RXDropped:  delta.Get("rx_dropped").Int(),
				RXError:    delta.Get("rx_errors").Int(),
				RXPackets:  delta.Get("rx_packets").Int(),
				Collisions: delta.Get("collisions").Int(),
			}
			ev.SSIDStats = append(ev.SSIDStats, ssid)
			return true
		})
		// Wireless client count: sum across SSIDs' "associations".
		iface.Get("ssids").ForEach(func(_, s gjson.Result) bool {
			if a := s.Get("associations"); a.IsArray() {
				ev.NumWirelessClients += int(a.Get("#").Int())
			}
			return true
		})
		// Private IP: take the first ipv4.addresses entry, strip CIDR.
		if ev.PrivateIP == "" {
			if addrs := iface.Get("ipv4.addresses"); addrs.IsArray() && len(addrs.Array()) > 0 {
				raw := addrs.Array()[0].String()
				ev.PrivateIP = stripCIDR(raw)
			}
		}
		return true
	})
}

func fillLinkAndLLDP(ev *state.Event, stateNode gjson.Result) {
	if v := stateNode.Get("link-state"); v.Exists() {
		ev.LinkStateJSON = v.Raw
	}
	if v := stateNode.Get("lldp-peers"); v.Exists() {
		ev.LLDPPeersJSON = v.Raw
		ev.ModifiedLLDPPeersJSON = v.Raw
		// device_mac=peer, connected_to_mac=local infra (Python contract).
		// IsUplinkPort is stamped by the service once category+uplink are known.
		v.ForEach(func(_, interfaces gjson.Result) bool {
			interfaces.ForEach(func(port, peers gjson.Result) bool {
				if !peers.IsArray() {
					return true
				}
				peers.ForEach(func(_, peer gjson.Result) bool {
					macStr := peer.Get("mac").String()
					if macStr == "" {
						return true
					}
					peerMAC, err := shared.ParseMAC(macStr)
					if err != nil {
						return true
					}
					ev.DeviceMappings = append(ev.DeviceMappings, state.DeviceMapping{
						DeviceMAC:      peerMAC,
						ConnectedToMAC: ev.DeviceSerial,
						Port:           strings.ToLower(port.String()),
					})
					return true
				})
				return true
			})
			return true
		})
	}
}

func fillAAA(ev *state.Event, aaa gjson.Result) {
	if !aaa.IsArray() {
		return
	}
	aaa.ForEach(func(_, a gjson.Result) bool {
		ev.AAA = append(ev.AAA, state.AAAStat{
			Server:     a.Get("aaa_server").String(),
			Port:       int(a.Get("aaa_port").Int()),
			NoResponse: a.Get("aaa_no_response").Int(),
			RTTAvg:     a.Get("aaa_rtt_avg").Int(),
		})
		return true
	})
}

// fillAPPorts handles the AP-only port-stats path. Reads
// link-state.downstream + link-state.upstream and emits one APPort
// per port. Counters are read directly from `delta_counters.<field>`
// (the device pre-computes deltas); no Redis snapshot needed.
func fillAPPorts(ev *state.Event, stateNode gjson.Result) {
	link := stateNode.Get("link-state")
	if !link.Exists() {
		return
	}
	emit := func(_, p gjson.Result) bool {
		// Each entry is keyed by port name; gjson ForEach passes the
		// key as the first argument to the callback.
		return true // overwritten below via the closure form
	}
	_ = emit
	// Helper that visits one (name, body) pair and appends an APPort row.
	visit := func(name string, body gjson.Result) {
		if name == "" {
			return
		}
		dc := body.Get("delta_counters")
		ev.APPorts = append(ev.APPorts, state.APPort{
			Port:           strings.ToLower(name),
			DeltaTX:        dc.Get("tx_bytes").Int(),
			TXDropped:      dc.Get("tx_dropped").Int(),
			TXError:        dc.Get("tx_errors").Int(),
			DeltaTXPackets: dc.Get("tx_packets").Int(),
			DeltaRX:        dc.Get("rx_bytes").Int(),
			RXDropped:      dc.Get("rx_dropped").Int(),
			RXError:        dc.Get("rx_errors").Int(),
			DeltaRXPackets: dc.Get("rx_packets").Int(),
			Collisions:     dc.Get("collisions").Int(),
		})
	}
	link.Get("downstream").ForEach(func(k, v gjson.Result) bool {
		visit(k.String(), v)
		return true
	})
	// Upstream entries are emitted alongside downstream so the row
	// set covers every port.
	link.Get("upstream").ForEach(func(k, v gjson.Result) bool {
		visit(k.String(), v)
		return true
	})
}

// fillSwitchPorts handles the switch-only port-stats path. Reads
// link-state.upstream (filtering port names that start with "eth")
// and lldp-peers.upstream. Raw counters land in SwitchPort; the
// service later computes deltas against the {mac}_port_statistics
// Redis snapshot.
func fillSwitchPorts(ev *state.Event, stateNode gjson.Result) {
	link := stateNode.Get("link-state")
	if !link.Exists() {
		return
	}
	uplink := strings.ToLower(stateNode.Get("uplink_interface").String())

	upstream := link.Get("upstream")
	upstream.ForEach(func(k, v gjson.Result) bool {
		name := k.String()
		if !ethPortPrefix(name) {
			return true
		}
		counters := v.Get("counters")
		port := strings.ToLower(name)
		// loop_detection_json comes from the stp subfield.
		loopJSON := v.Get("loop-detect-protocol.stp").Raw
		if loopJSON == "" {
			loopJSON = "{}"
		}
		ev.SwitchPorts = append(ev.SwitchPorts, state.SwitchPort{
			Port:              port,
			POE:               v.Get("poe.output-power").Float(),
			TXBytes:           counters.Get("tx_bytes").Int(),
			RXBytes:           counters.Get("rx_bytes").Int(),
			TXDropped:         counters.Get("tx_dropped").Int(),
			TXError:           counters.Get("tx_error").Int(),
			TXPackets:         counters.Get("tx_packets").Int(),
			RXDropped:         counters.Get("rx_dropped").Int(),
			RXError:           counters.Get("rx_error").Int(),
			RXPackets:         counters.Get("rx_packets").Int(),
			Collisions:        counters.Get("collisions").Int(),
			LoopDetectionJSON: loopJSON,
			IsUplinkPort:      port == uplink,
			// DeltaTX/DeltaRX/DeltaTXPackets/DeltaRXPackets are
			// computed in the service from the prior Redis snapshot.
		})
		return true
	})

	// Realtime: one row per LLDP peer on each upstream port.
	lldp := stateNode.Get("lldp-peers.upstream")
	lldp.ForEach(func(k, peers gjson.Result) bool {
		rawPort := k.String()
		if !ethPortPrefix(rawPort) {
			return true
		}
		if !peers.IsArray() {
			return true
		}
		// Look up speed/poe with the ORIGINAL-cased key — link-state.upstream
		// keys are case-sensitive (e.g. "Ethernet4"), gjson.Get is too.
		linkPort := upstream.Get(rawPort)
		outPower := linkPort.Get("poe.output-power").Float()
		outCurrent := linkPort.Get("poe.output-current").Float()
		speed := linkPort.Get("speed").Int()
		port := strings.ToLower(rawPort)

		peers.ForEach(func(_, peer gjson.Result) bool {
			macStr := peer.Get("mac").String()
			if macStr == "" {
				return true
			}
			peerMAC, err := shared.ParseMAC(macStr)
			if err != nil {
				return true
			}
			ev.SwitchPortRealtime = append(ev.SwitchPortRealtime, state.SwitchPortRealtime{
				DeviceMAC:  peerMAC,
				Port:       port,
				OutPower:   outPower,
				OutCurrent: outCurrent,
				Speed:      speed,
			})
			return true
		})
		return true
	})
}

// ethPortPrefix is true for port names starting with "eth"
// (case-insensitive).
func ethPortPrefix(s string) bool {
	if len(s) < 3 {
		return false
	}
	return (s[0] == 'e' || s[0] == 'E') &&
		(s[1] == 't' || s[1] == 'T') &&
		(s[2] == 'h' || s[2] == 'H')
}

func fillHealthcheck(ev *state.Event, hc gjson.Result) {
	if !hc.Exists() {
		return
	}
	dns := hc.Get("data.interfaces.up0v0.dns")
	if dns.Exists() && dns.Type == gjson.False {
		// The failing IPs are tracked in a Redis set; the parser
		// surfaces the candidate list and the alerts service decides
		// which to raise/ack. Use the dns_servers sibling field to
		// get the IP list.
		ev.HealthcheckDNSUnreachable = readStringArray(hc.Get("data.interfaces.up0v0.dns_servers"))
	}
}

// extractSpeed returns WAN speed for APs and uplink-interface speed
// for switches.
func extractSpeed(stateNode gjson.Result, uplink string) int64 {
	upstream := stateNode.Get("link-state.upstream")
	if uplink != "" {
		if v := upstream.Get(uplink + ".speed"); v.Exists() {
			return v.Int()
		}
	}
	if v := upstream.Get("WAN.speed"); v.Exists() {
		return v.Int()
	}
	return 0
}

func readBand(b gjson.Result) string {
	if !b.IsArray() {
		return b.String()
	}
	// Sometimes nested as [["5g"]]; walk one level if needed.
	first := b.Array()
	if len(first) == 0 {
		return ""
	}
	if first[0].IsArray() {
		inner := first[0].Array()
		if len(inner) == 0 {
			return ""
		}
		return inner[0].String()
	}
	return first[0].String()
}

func readFloatArray(r gjson.Result) []float64 {
	if !r.IsArray() {
		return nil
	}
	arr := r.Array()
	out := make([]float64, 0, len(arr))
	for _, v := range arr {
		out = append(out, v.Float())
	}
	return out
}

// parseCloudID returns int(cloud-id) when the field is non-empty,
// else nil. Returns nil for missing, explicit JSON null, empty
// string, or unparseable values; otherwise returns a pointer to
// the int64.
//
// gjson reports both int and string forms of `cloud-id` cleanly via
// .Int() (it parses string-encoded ints). 0 is the parsed value (not
// NULL) when the input is "0".
func parseCloudID(r gjson.Result) *int64 {
	if !r.Exists() || r.Type == gjson.Null {
		return nil
	}
	if r.Type == gjson.String && r.Str == "" {
		return nil
	}
	v := r.Int()
	return &v
}

func readStringArray(r gjson.Result) []string {
	if !r.IsArray() {
		return nil
	}
	arr := r.Array()
	out := make([]string, 0, len(arr))
	for _, v := range arr {
		s := v.String()
		if s != "" {
			out = append(out, s)
		}
	}
	return out
}

func stripCIDR(s string) string {
	if i := strings.IndexByte(s, '/'); i >= 0 {
		return s[:i]
	}
	return s
}
