// Command test_state_e2e drives the state topic with a matrix of
// malformed/edge-case payloads to verify the pipeline handles them
// robustly.
//
// Run alongside `./bin/stream`. Watch the pipeline logs while this
// produces. After completion, query infra_stats_history /
// infra_stats_realtime / device_mapping / infra_ssid_stats_history /
// ap_port_stats_history to verify side effects.
//
// This is a dev-only utility; do not ship.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	ck "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

const (
	kafkaBroker = "localhost:9092"
	topic       = "state"
	deviceMAC   = "0ce0fc97f142" // matches the dev AP captured payload
	infraID     = 325
	orgID       = 139
	venueID     = 183
	siteVenueID = 183
)

type testCase struct {
	num  int
	name string
	json string
}

func nowSeconds() int64 { return time.Now().Unix() }

// inner builds the JSON-RPC `payload` object for the state envelope.
// Caller passes overrides as a map of dotted-path → raw JSON values
// they want to inject; an empty path replaces the entire inner.
//
// To keep this readable, callers usually pass a single override that
// targets the field under test; everything else falls back to the
// happy-path values.
type override struct {
	// rawInner, when non-empty, replaces the entire inner JSON-RPC
	// payload. Used for the malformed-inner cases.
	rawInner string
	// envelopeOverride, when non-empty, replaces the entire envelope.
	envelopeOverride string

	// Per-field surgical overrides:
	dropField      string // dotted path under params (e.g. "state.unit") to delete
	serial         *string
	localtime      *string // raw JSON value: number, string, etc.
	cloudHeader    *string // raw JSON value or "null"
	uptime         *int64
	band           *string // raw JSON value for radios[0].band
	radioChannel   *int64
	dnsServersBool *bool // false → also injects healthcheck.dns=false
	infraCategory  *int  // override shasta-infra-category in the cloud-header
	bandSecondTo   string // when set, mutates radios[1].band raw value
	uplinkIface    *string
	speedKey       *string // override link-state.upstream.WAN to .upstream.<key>
	emptySSIDs     bool
	noInterfaces   bool
	noPayloadField bool
	wrongEventType *string // override event_type
}

// buildInner produces the inner JSON-RPC `payload` object for one case.
// Returns the string-form (caller wraps it in the envelope).
//
// Override semantics: passes through happyInnerTemplate, mutating only
// the fields the case cares about.
func buildInner(o override, ts int64, uptime int64) string {
	if o.rawInner != "" {
		return o.rawInner
	}
	serial := deviceMAC
	if o.serial != nil {
		serial = *o.serial
	}
	cat := 1
	if o.infraCategory != nil {
		cat = *o.infraCategory
	}
	cloudHdr := fmt.Sprintf(`"cloud-header":{"shasta-infra":%d,"shasta-infra-category":%d,"shasta-org":%d,"shasta-venue":%d}`, infraID, cat, orgID, venueID)
	if o.cloudHeader != nil {
		if *o.cloudHeader == "" {
			// Emit explicit null instead of stripping the field; stripping
			// leaves a stray comma in the surrounding object.
			cloudHdr = `"cloud-header":null`
		} else {
			cloudHdr = `"cloud-header":` + *o.cloudHeader
		}
	}

	localtime := fmt.Sprintf(`"localtime":%d`, ts)
	if o.localtime != nil {
		localtime = `"localtime":` + *o.localtime
	}

	upt := uptime
	if o.uptime != nil {
		upt = *o.uptime
	}

	// Radios block — happy path = 2g + 5g.
	band1 := `[["2G"]]`
	if o.band != nil {
		band1 = *o.band
	}
	band2 := `[["5G"]]`
	if o.bandSecondTo != "" {
		band2 = o.bandSecondTo
	}
	radioChan1 := int64(1)
	if o.radioChannel != nil {
		radioChan1 = *o.radioChannel
	}
	radios := fmt.Sprintf(`"radios":[{"band":%s,"channel":%d,"channel_width":20,"tx_power":27,"temperature":35},{"band":%s,"channel":36,"channel_width":40,"tx_power":27,"temperature":35}]`, band1, radioChan1, band2)

	// Healthcheck block — by default DNS is healthy (true). When
	// dnsServersBool is set to false we flip and add a dns_servers
	// list so the alerts evaluator gets candidates.
	hcDNS := `"dns":true`
	hcDNSServers := ""
	if o.dnsServersBool != nil && !*o.dnsServersBool {
		hcDNS = `"dns":false`
		hcDNSServers = `,"dns_servers":["192.168.6.1","192.168.6.2"]`
	}
	hc := fmt.Sprintf(`"healthcheck":{"data":{"unit":{"memory":29},"interfaces":{"up0v0":{%s%s}}},"sanity":100}`, hcDNS, hcDNSServers)

	// Interfaces block — keeps SSID array; emptySSIDs flips ssids:[]
	// and noInterfaces drops the array entirely.
	ssids := `[{"band":"2G","bssid":"0c:e0:fc:97:f1:44","cloud-id":"85","delta_counters":{"rx_bytes":0,"rx_packets":0,"tx_bytes":43079,"tx_packets":465},"ssid":"DevTestBed"},{"associations":[{"station":"b8:27:eb:c4:18:11","rssi":-17}],"band":"5G","bssid":"8e:e0:fc:97:f1:44","cloud-id":"85","delta_counters":{"rx_bytes":4846,"rx_packets":57,"tx_bytes":45463,"tx_packets":490},"ssid":"DevTestBed"}]`
	if o.emptySSIDs {
		ssids = `[]`
	}
	interfaces := fmt.Sprintf(`"interfaces":[{"ipv4":{"addresses":["192.168.6.172/24"]},"location":"/interfaces/0","name":"up0v0","ssids":%s,"uptime":%d}]`, ssids, upt)
	if o.noInterfaces {
		interfaces = `"interfaces":[]`
	}

	// Link-state — speed under WAN by default.
	wanKey := "WAN"
	if o.speedKey != nil {
		wanKey = *o.speedKey
	}
	linkState := fmt.Sprintf(`"link-state":{"downstream":{"LAN":{"carrier":0,"counters":{"rx_bytes":0,"tx_bytes":0},"delta_counters":{"rx_bytes":0,"tx_bytes":0}}},"upstream":{"%s":{"carrier":1,"counters":{"rx_bytes":73537998,"tx_bytes":20761185},"delta_counters":{"rx_bytes":53199,"tx_bytes":14363},"duplex":"full","speed":1000}}}`, wanKey)

	// LLDP — one upstream peer with mac.
	lldp := `"lldp-peers":{"downstream":{},"upstream":{"WAN":[{"capability":["Bridge","Router"],"mac":"0c:e0:fc:81:f7:10","management_ips":"192.168.6.70"}]}}`

	uplinkIface := ""
	if o.uplinkIface != nil {
		uplinkIface = fmt.Sprintf(`,"uplink_interface":"%s"`, *o.uplinkIface)
	}

	stateBlock := fmt.Sprintf(`"state":{"aaa-stats":[],%s,%s,%s,%s,%s,%s,"unit":{"cpu_load":[6,6,7],"delta_uptime":60,"load":[0.03,0.07,0.09],%s,"memory":{"buffered":0,"cached":46301184,"free":362344448,"total":508510208},"temperature":[46,46],"uptime":%d}%s}`,
		cloudHdr, hc, interfaces, linkState, lldp, radios, localtime, upt, uplinkIface)

	params := fmt.Sprintf(`"params":{"serial":"%s",%s}`, serial, stateBlock)
	return fmt.Sprintf(`{"jsonrpc":"2.0","method":"state",%s,"reporter_shard_id":0}`, params)
}

// buildEnvelope wraps the inner under the CGW state envelope. Always
// embeds payload as a JSON object (state parser handles both forms via
// gjson .String()).
func buildEnvelope(o override, ts int64) string {
	if o.envelopeOverride != "" {
		return o.envelopeOverride
	}
	uptime := int64(88059)
	if o.uptime != nil {
		uptime = *o.uptime
	}
	inner := buildInner(o, ts, uptime)
	eventType := `"event_type":"state"`
	if o.wrongEventType != nil {
		eventType = fmt.Sprintf(`"event_type":"%s"`, *o.wrongEventType)
	}
	if o.noPayloadField {
		// Build envelope without payload key.
		return fmt.Sprintf(`{"type":"infrastructure_state_event_message",%s,"timestamp":%d}`, eventType, ts)
	}
	return fmt.Sprintf(`{"type":"infrastructure_state_event_message",%s,"payload":%s,"timestamp":%d}`, eventType, inner, ts)
}

// strPtr / int64Ptr / intPtr / boolPtr are small helpers to reduce noise.
func strPtr(s string) *string { return &s }
func int64Ptr(i int64) *int64 { return &i }
func intPtr(i int) *int       { return &i }
func boolPtr(b bool) *bool    { return &b }

// cases builds the test matrix. Each case has a unique localtime
// (nowSeconds + offset) so we can identify rows in the DB.
func cases() []testCase {
	base := nowSeconds()
	ts := func(off int64) int64 { return base + off }

	out := []testCase{
		// ─── 1. happy path AP state (full payload — verbatim shape) ───────────
		{1, "happy_ap_state", buildEnvelope(override{}, ts(1))},

		// ─── 2. payload as JSON-encoded STRING (legacy form) ──────────────────
		{2, "payload_as_string", func() string {
			inner := buildInner(override{}, ts(2), 88060)
			// Embed inner as a JSON string (escape quotes).
			escaped := strings.ReplaceAll(inner, `\`, `\\`)
			escaped = strings.ReplaceAll(escaped, `"`, `\"`)
			return fmt.Sprintf(`{"type":"infrastructure_state_event_message","event_type":"state","payload":"%s","timestamp":%d}`, escaped, ts(2))
		}()},

		// ─── 3. empty payload bytes (DLQ — parser) ────────────────────────────
		{3, "empty_payload", ``},

		// ─── 4. invalid envelope JSON (DLQ) ───────────────────────────────────
		{4, "invalid_envelope_json", `{not json`},

		// ─── 5. event_type != "state" (DLQ) ───────────────────────────────────
		{5, "wrong_event_type", buildEnvelope(override{wrongEventType: strPtr("config")}, ts(5))},

		// ─── 6. missing payload field (DLQ) ───────────────────────────────────
		{6, "missing_payload_field", buildEnvelope(override{noPayloadField: true}, ts(6))},

		// ─── 7. payload empty string (DLQ — parser treats "" as missing) ──────
		{7, "empty_payload_string", fmt.Sprintf(`{"type":"infrastructure_state_event_message","event_type":"state","payload":"","timestamp":%d}`, ts(7))},

		// ─── 8. inner JSON malformed (DLQ) ────────────────────────────────────
		{8, "inner_json_malformed", buildEnvelope(override{rawInner: `{not json`}, ts(8))},

		// ─── 9. missing params (DLQ) ──────────────────────────────────────────
		{9, "missing_params", buildEnvelope(override{rawInner: `{"jsonrpc":"2.0","method":"state"}`}, ts(9))},

		// ─── 10. missing params.serial (DLQ) ──────────────────────────────────
		{10, "missing_serial", buildEnvelope(override{rawInner: fmt.Sprintf(`{"jsonrpc":"2.0","method":"state","params":{"state":{"unit":{"localtime":%d,"uptime":1000}}}}`, ts(10))}, ts(10))},

		// ─── 11. bad MAC in serial (DLQ) ──────────────────────────────────────
		{11, "bad_mac_serial", buildEnvelope(override{serial: strPtr("not-a-mac")}, ts(11))},

		// ─── 12. missing params.state (DLQ) ───────────────────────────────────
		{12, "missing_state_block", buildEnvelope(override{rawInner: fmt.Sprintf(`{"jsonrpc":"2.0","method":"state","params":{"serial":"%s"}}`, deviceMAC)}, ts(12))},

		// ─── 13. missing state.unit (DLQ) ─────────────────────────────────────
		{13, "missing_unit", buildEnvelope(override{rawInner: fmt.Sprintf(`{"jsonrpc":"2.0","method":"state","params":{"serial":"%s","state":{"radios":[]}}}`, deviceMAC)}, ts(13))},

		// ─── 14. missing localtime (DLQ) ──────────────────────────────────────
		{14, "missing_localtime", buildEnvelope(override{rawInner: fmt.Sprintf(`{"jsonrpc":"2.0","method":"state","params":{"serial":"%s","state":{"unit":{"uptime":1000}}}}`, deviceMAC)}, ts(14))},

		// ─── 15. localtime as digit-string (success — readEpoch parses) ───────
		{15, "localtime_string", buildEnvelope(override{localtime: strPtr(fmt.Sprintf(`"%d"`, ts(15)))}, ts(15))},

		// ─── 16. localtime as float (success — gjson int-truncates) ───────────
		{16, "localtime_float", buildEnvelope(override{localtime: strPtr("1.778e9")}, ts(16))},

		// ─── 17. high uptime first → seeds Redis cache for case 18 ────────────
		{17, "uptime_high_seed", buildEnvelope(override{uptime: int64Ptr(99999)}, ts(17))},

		// ─── 18. uptime regression vs case 17 → reboot detected ──────────────
		// Sleep is configured between messages so 17 commits to Redis
		// before 18 reads. The pipeline should publish a synthetic
		// pipeline.unit.boot-up to KAFKA_AP_EVENTS_TOPIC.
		{18, "uptime_regression_reboot", buildEnvelope(override{uptime: int64Ptr(60)}, ts(18))},

		// ─── 19. band as string (not array) → readBand handles ────────────────
		{19, "band_as_string", buildEnvelope(override{band: strPtr(`"5G"`)}, ts(19))},

		// ─── 20. band doubly-nested already (covered by happy path); use single-level array ───
		{20, "band_single_array", buildEnvelope(override{band: strPtr(`["2G"]`)}, ts(20))},

		// ─── 21. radio channel 0 (success — recorded as 0) ────────────────────
		{21, "radio_channel_zero", buildEnvelope(override{radioChannel: int64Ptr(0)}, ts(21))},

		// ─── 22. cloud-header missing entirely (success — uses cached infra) ──
		{22, "no_cloud_header", buildEnvelope(override{cloudHeader: strPtr("")}, ts(22))},

		// ─── 23. cloud-header explicit null (success — same as missing) ───────
		{23, "cloud_header_null", buildEnvelope(override{cloudHeader: strPtr("null")}, ts(23))},

		// ─── 24. empty interfaces array (success, num_interfaces=0) ───────────
		{24, "empty_interfaces", buildEnvelope(override{noInterfaces: true}, ts(24))},

		// ─── 25. empty SSIDs (success, num_ssids=0, no SSID rows inserted) ────
		{25, "empty_ssids", buildEnvelope(override{emptySSIDs: true}, ts(25))},

		// ─── 26. DNS healthy (default — already covered, included for clarity) ─
		{26, "dns_healthy", buildEnvelope(override{dnsServersBool: boolPtr(true)}, ts(26))},

		// ─── 27. DNS unreachable → alerts evaluator should flag ───────────────
		{27, "dns_unreachable", buildEnvelope(override{dnsServersBool: boolPtr(false)}, ts(27))},

		// ─── 28. uplink_interface set, but no matching upstream key → speed=0 ─
		{28, "uplink_iface_no_match", buildEnvelope(override{uplinkIface: strPtr("eth1")}, ts(28))},

		// ─── 29. WAN renamed → extractSpeed falls back, returns 0 ─────────────
		{29, "wan_renamed_no_speed", buildEnvelope(override{speedKey: strPtr("WAN2")}, ts(29))},

		// ─── 30. infra-category 2 (Switch) but payload has AP shape ───────────
		// Tests cloud-header overlay: infraCtx.Infra.InfraCategory is
		// overlaid by the inbound. Service uses category to gate the
		// switch-port delta path.
		{30, "category_overlay_switch", buildEnvelope(override{infraCategory: intPtr(2)}, ts(30))},

		// ─── 31. Pythonic single-quoted JSON (DLQ — gjson rejects) ────────────
		{31, "py_single_quotes", `{'type':'infrastructure_state_event_message','event_type':'state','payload':'{}'}`},

		// ─── 32. duplicate of #1 → idempotent reprocess (success, second row) ─
		{32, "happy_state_replay", buildEnvelope(override{}, ts(32))},

		// ─── 33. localtime negative (success — gjson .Int() returns -1) ───────
		// Surfaces whether the parser accepts negative epochs; documents
		// behaviour for future hardening.
		{33, "localtime_negative", buildEnvelope(override{localtime: strPtr("-1")}, ts(33))},
	}
	return out
}

func main() {
	dryRun := flag.Bool("dry", false, "print payloads but don't produce")
	delay := flag.Duration("delay", 2*time.Second, "delay between messages")
	broker := flag.String("broker", kafkaBroker, "kafka bootstrap server")
	flag.Parse()

	tcs := cases()

	if *dryRun {
		for _, c := range tcs {
			fmt.Printf("[%2d] %-30s | %s\n", c.num, c.name, summarize(c.json))
		}
		return
	}

	p, err := ck.NewProducer(&ck.ConfigMap{
		"bootstrap.servers": *broker,
		"acks":              "all",
	})
	if err != nil {
		log.Fatalf("kafka producer: %v", err)
	}
	defer p.Close()

	go func() {
		for e := range p.Events() {
			if m, ok := e.(*ck.Message); ok && m.TopicPartition.Error != nil {
				log.Printf("DELIVERY FAIL: %v", m.TopicPartition.Error)
			}
		}
	}()

	startEpoch := time.Now().UTC().Format(time.RFC3339Nano)
	fmt.Printf("test run started at %s\n", startEpoch)
	fmt.Printf("device_mac=%s topic=%s broker=%s\n\n", deviceMAC, topic, *broker)

	t := topic
	for _, c := range tcs {
		err := p.Produce(&ck.Message{
			TopicPartition: ck.TopicPartition{Topic: &t, Partition: ck.PartitionAny},
			Key:            []byte(deviceMAC),
			Value:          []byte(c.json),
		}, nil)
		if err != nil {
			fmt.Printf("[%2d] %-30s | PRODUCE ERROR: %v\n", c.num, c.name, err)
		} else {
			fmt.Printf("[%2d] %-30s | sent (%d bytes)\n", c.num, c.name, len(c.json))
		}
		time.Sleep(*delay)
	}

	remaining := p.Flush(5000)
	fmt.Printf("\nflush done; %d messages still in queue\n", remaining)
	fmt.Fprintf(os.Stdout, "\ntest_start_epoch: %s\n", startEpoch)
}

func summarize(s string) string {
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) > 90 {
		return s[:87] + "..."
	}
	return s
}
