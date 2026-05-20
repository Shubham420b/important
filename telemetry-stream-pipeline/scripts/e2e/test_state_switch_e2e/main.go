// Command test_state_switch_e2e drives the state topic with switch-shaped
// payloads to verify the switch path: SwitchPort row generation,
// IsUplinkPort flagging, ethX port-name gating, POE capture, LLDP-peer
// SwitchPortRealtime rows, and counter-delta computation against the
// {mac}_port_statistics Redis snapshot.
//
// Run alongside `./bin/stream`. Watch the pipeline logs while this
// produces. After completion, query switch_port_stats_history /
// switch_port_stats_realtime / device_mapping to verify side effects.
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
	deviceMAC   = "0ce0fc81f710" // dev switch
	infraID     = 285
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

// switchOverride controls which fields the case-builder mutates from
// the canonical happy switch payload. Empty fields fall back to
// happy-path values.
type switchOverride struct {
	rawInner       string  // replaces entire inner JSON-RPC payload
	noPayloadField bool    // omit the envelope's payload key
	wrongEventType *string // override event_type
	rawEnvelope    string  // replaces entire envelope

	serial       *string // override params.serial
	localtime    *string // raw JSON value
	cloudHeader  *string // raw JSON for cloud-header; "null" → null; "" → emit null
	uptime       *int64
	uplinkIface  *string // override uplink_interface (default "Ethernet0")

	infraCategory *int // cloud-header shasta-infra-category override

	// Counter overrides — when non-nil, replace Ethernet0's tx/rx values
	// to drive specific delta-computation scenarios.
	eth0TXBytes   *int64
	eth0RXBytes   *int64
	eth0TXPackets *int64
	eth0RXPackets *int64

	// Structural overrides:
	noLLDPPeers     bool   // emit empty lldp-peers
	lldpOnNonEth    bool   // add LLDP peer under Vlan1 (should be skipped)
	lldpBadMAC      bool   // include a peer with malformed MAC (should be tolerated)
	missingSTP      bool   // strip loop-detect-protocol on Ethernet0
	noUpstream      bool   // emit empty link-state.upstream
	nonEthPortOnly  bool   // emit only "Vlan1" port (no eth* ports)
	emptySwitchPoE  bool   // strip top-level unit.poe
	huge24PortBurst bool   // produce all 28 ports with realistic counter growth
}

// buildSwitchInner produces the inner JSON-RPC payload for a switch.
// The base shape mirrors the captured device sample (28 EthernetN
// ports, Vlan1 SVI, lldp-peers, mac-address-list, stp metadata, unit
// block).
func buildSwitchInner(o switchOverride, ts, upt int64) string {
	if o.rawInner != "" {
		return o.rawInner
	}
	serial := deviceMAC
	if o.serial != nil {
		serial = *o.serial
	}
	cat := 2
	if o.infraCategory != nil {
		cat = *o.infraCategory
	}
	cloudHdr := fmt.Sprintf(`"cloud-header":{"shasta-infra":%d,"shasta-infra-category":%d,"shasta-org":%d,"shasta-site-venue":%d,"shasta-venue":%d}`,
		infraID, cat, orgID, siteVenueID, venueID)
	if o.cloudHeader != nil {
		if *o.cloudHeader == "" {
			cloudHdr = `"cloud-header":null`
		} else {
			cloudHdr = `"cloud-header":` + *o.cloudHeader
		}
	}

	localtime := fmt.Sprintf(`"localtime":%d`, ts)
	if o.localtime != nil {
		localtime = `"localtime":` + *o.localtime
	}

	uplink := "Ethernet0"
	if o.uplinkIface != nil {
		uplink = *o.uplinkIface
	}

	// Default Ethernet0 counters. The service's computeSwitchPortDeltas
	// keeps an absolute snapshot in Redis ({mac}_port_statistics) and
	// computes delta = current - previous when current > previous.
	eth0TX := int64(263197558)
	eth0RX := int64(80022122)
	eth0TXPkts := int64(2211690)
	eth0RXPkts := int64(294942)
	if o.eth0TXBytes != nil {
		eth0TX = *o.eth0TXBytes
	}
	if o.eth0RXBytes != nil {
		eth0RX = *o.eth0RXBytes
	}
	if o.eth0TXPackets != nil {
		eth0TXPkts = *o.eth0TXPackets
	}
	if o.eth0RXPackets != nil {
		eth0RXPkts = *o.eth0RXPackets
	}

	// Compose link-state.upstream port entries. We populate Ethernet0
	// (uplink with carrier+counters), Ethernet4 (carrier+POE+LLDP),
	// Ethernet6 (carrier+POE+LLDP), and three carrier=false ports.
	// LLDP peers go on a subset.
	stpEth0 := `,"loop-detect-protocol":{"stp":{"bridge-id":"32768.0CE0FC81F710","cost":100000,"protocol":"RSTP","role":"Disabled","root-bridge-id":"32768.0CE0FC81F710","state":"Forwarding","transitions":1}}`
	if o.missingSTP {
		stpEth0 = ""
	}

	eth0 := fmt.Sprintf(`"Ethernet0":{"carrier":true,"counters":{"collisions":0,"multicast":1759153,"rx_bytes":%d,"rx_dropped":0,"rx_error":0,"rx_packets":%d,"tx_bytes":%d,"tx_dropped":0,"tx_error":0,"tx_packets":%d},"delta_counters":{},"duplex":"full"%s,"poe":{"output-current":0,"output-power":0},"speed":100}`,
		eth0RX, eth0RXPkts, eth0TX, eth0TXPkts, stpEth0)
	eth4 := `"Ethernet4":{"carrier":true,"counters":{"rx_bytes":51457957,"tx_bytes":2379324,"rx_packets":1141,"tx_packets":27765},"loop-detect-protocol":{"stp":{"protocol":"RSTP","state":"Forwarding"}},"poe":{"output-power":6183},"speed":100}`
	eth6 := `"Ethernet6":{"carrier":true,"counters":{"rx_bytes":21159610,"tx_bytes":78837192,"rx_packets":106933,"tx_packets":918337},"loop-detect-protocol":{"stp":{"protocol":"RSTP","state":"Forwarding"}},"poe":{"output-power":5244},"speed":1000}`
	eth8 := `"Ethernet8":{"carrier":true,"counters":{"rx_bytes":2013648,"tx_bytes":73746421,"rx_packets":10390,"tx_packets":906408},"loop-detect-protocol":{"stp":{"protocol":"RSTP","state":"Forwarding"}},"poe":{"output-power":5070},"speed":100}`
	eth1Down := `"Ethernet1":{"carrier":false,"counters":{"rx_bytes":0,"tx_bytes":0},"loop-detect-protocol":{"stp":{"protocol":"RSTP","state":"Discarding"}},"poe":{"output-power":0}}`
	eth2Down := `"Ethernet2":{"carrier":false,"counters":{"rx_bytes":0,"tx_bytes":0},"loop-detect-protocol":{"stp":{"protocol":"RSTP","state":"Discarding"}},"poe":{"output-power":0}}`
	vlan1 := `"Vlan1":{"carrier":true,"counters":{"rx_bytes":0,"tx_bytes":0}}`

	upstreamParts := []string{eth0, eth1Down, eth2Down, eth4, eth6, eth8, vlan1}

	// huge24PortBurst: emit additional Ethernet9..27 with growing counters
	// for high-cardinality stress tests.
	if o.huge24PortBurst {
		for i := 9; i <= 27; i++ {
			extra := fmt.Sprintf(`"Ethernet%d":{"carrier":true,"counters":{"rx_bytes":%d,"tx_bytes":%d,"rx_packets":%d,"tx_packets":%d},"loop-detect-protocol":{"stp":{"protocol":"RSTP","state":"Forwarding"}},"poe":{"output-power":%d},"speed":1000}`,
				i, 1000+i*100, 2000+i*100, 50+i, 60+i, 1000*i)
			upstreamParts = append(upstreamParts, extra)
		}
	}

	upstream := "{" + strings.Join(upstreamParts, ",") + "}"
	if o.noUpstream {
		upstream = "{}"
	}
	if o.nonEthPortOnly {
		upstream = "{" + vlan1 + "}"
	}
	linkState := fmt.Sprintf(`"link-state":{"upstream":%s,"downstream":{}}`, upstream)

	// LLDP peers: Ethernet4 (AP-5fa1), Ethernet6 (AP-f142), Ethernet8 (AP-75b0).
	lldpPeers := []string{
		`"Ethernet4":[{"capability":["Bridge"],"mac":"24:FE:9A:10:5F:A1","management-ips":["192.168.6.254"],"port":"Ethernet4"}]`,
		`"Ethernet6":[{"capability":["Bridge"],"mac":"0C:E0:FC:97:F1:43","management-ips":["192.168.6.172"],"port":"Ethernet6"}]`,
		`"Ethernet8":[{"capability":["Bridge"],"mac":"D4:BA:BA:A1:75:B0","management-ips":["192.168.6.11"],"port":"Ethernet8"}]`,
	}
	if o.lldpBadMAC {
		lldpPeers = append(lldpPeers, `"Ethernet0":[{"mac":"not-a-mac","port":"Ethernet0"}]`)
	}
	if o.lldpOnNonEth {
		// Should be skipped by the parser's ethPortPrefix gate.
		lldpPeers = append(lldpPeers, `"Vlan1":[{"mac":"AA:BB:CC:DD:EE:FF","port":"Vlan1"}]`)
	}
	lldp := fmt.Sprintf(`"lldp-peers":{"upstream":{%s},"downstream":{}}`, strings.Join(lldpPeers, ","))
	if o.noLLDPPeers {
		lldp = `"lldp-peers":{"upstream":{},"downstream":{}}`
	}

	// Top-level unit block. Switch payloads include unit.poe with
	// power-budget; the parser does not currently read this for switches
	// (it's for AP infra_join), but include it for shape fidelity.
	unitPoE := `,"poe":{"max-power-budget":780000,"power-consumed":33306,"power-status":"ON"}`
	if o.emptySwitchPoE {
		unitPoE = ""
	}
	unit := fmt.Sprintf(`"unit":{"delta_uptime":86,"load":[0.001,0.002,0.002],%s,"memory":{"buffered":49152,"cached":139808768,"free":701456384,"total":1031667712}%s,"uptime":%d}`,
		localtime, unitPoE, upt)

	stateBlock := fmt.Sprintf(`"state":{"interfaces":[],%s,%s,%s,"uplink_interface":"%s",%s}`,
		cloudHdr, linkState, lldp, uplink, unit)
	params := fmt.Sprintf(`"params":{"serial":"%s",%s}`, serial, stateBlock)
	return fmt.Sprintf(`{"jsonrpc":"2.0","method":"state",%s,"reporter_shard_id":0}`, params)
}

func buildSwitchEnvelope(o switchOverride, ts int64) string {
	if o.rawEnvelope != "" {
		return o.rawEnvelope
	}
	upt := int64(89845)
	if o.uptime != nil {
		upt = *o.uptime
	}
	inner := buildSwitchInner(o, ts, upt)
	eventType := `"event_type":"state"`
	if o.wrongEventType != nil {
		eventType = fmt.Sprintf(`"event_type":"%s"`, *o.wrongEventType)
	}
	if o.noPayloadField {
		return fmt.Sprintf(`{"type":"infrastructure_state_event_message",%s,"timestamp":%d}`, eventType, ts)
	}
	return fmt.Sprintf(`{"type":"infrastructure_state_event_message",%s,"payload":%s,"timestamp":%d}`,
		eventType, inner, ts)
}

func strPtr(s string) *string { return &s }
func int64Ptr(i int64) *int64 { return &i }
func intPtr(i int) *int       { return &i }

// cases builds the matrix. Each case has a unique localtime offset
// (nowSeconds + offset) so DB rows are easy to identify by timestamp.
func cases() []testCase {
	base := nowSeconds()
	ts := func(off int64) int64 { return base + off }

	out := []testCase{
		// ─── 1. happy switch state (full payload) ─────────────────────────────
		{1, "happy_switch_state", buildSwitchEnvelope(switchOverride{}, ts(1))},

		// ─── 2. payload as JSON-encoded STRING (legacy form) ──────────────────
		{2, "payload_as_string", func() string {
			inner := buildSwitchInner(switchOverride{}, ts(2), 89846)
			escaped := strings.ReplaceAll(inner, `\`, `\\`)
			escaped = strings.ReplaceAll(escaped, `"`, `\"`)
			return fmt.Sprintf(`{"type":"infrastructure_state_event_message","event_type":"state","payload":"%s","timestamp":%d}`, escaped, ts(2))
		}()},

		// ─── 3-14. parse-class failures (mirror AP harness 3-14) ──────────────
		{3, "empty_payload", ``},
		{4, "invalid_envelope_json", `{not json`},
		{5, "wrong_event_type", buildSwitchEnvelope(switchOverride{wrongEventType: strPtr("config")}, ts(5))},
		{6, "missing_payload_field", buildSwitchEnvelope(switchOverride{noPayloadField: true}, ts(6))},
		{7, "empty_payload_string", fmt.Sprintf(`{"type":"infrastructure_state_event_message","event_type":"state","payload":"","timestamp":%d}`, ts(7))},
		{8, "inner_json_malformed", buildSwitchEnvelope(switchOverride{rawInner: `{not json`}, ts(8))},
		{9, "missing_params", buildSwitchEnvelope(switchOverride{rawInner: `{"jsonrpc":"2.0","method":"state"}`}, ts(9))},
		{10, "missing_serial", buildSwitchEnvelope(switchOverride{rawInner: fmt.Sprintf(`{"jsonrpc":"2.0","method":"state","params":{"state":{"unit":{"localtime":%d,"uptime":1000}}}}`, ts(10))}, ts(10))},
		{11, "bad_mac_serial", buildSwitchEnvelope(switchOverride{serial: strPtr("not-a-mac")}, ts(11))},
		{12, "missing_state_block", buildSwitchEnvelope(switchOverride{rawInner: fmt.Sprintf(`{"jsonrpc":"2.0","method":"state","params":{"serial":"%s"}}`, deviceMAC)}, ts(12))},
		{13, "missing_unit", buildSwitchEnvelope(switchOverride{rawInner: fmt.Sprintf(`{"jsonrpc":"2.0","method":"state","params":{"serial":"%s","state":{"link-state":{}}}}`, deviceMAC)}, ts(13))},
		{14, "missing_localtime", buildSwitchEnvelope(switchOverride{rawInner: fmt.Sprintf(`{"jsonrpc":"2.0","method":"state","params":{"serial":"%s","state":{"unit":{"uptime":1000}}}}`, deviceMAC)}, ts(14))},

		// ─── 15. localtime as digit-string ───────────────────────────────────
		{15, "localtime_string", buildSwitchEnvelope(switchOverride{localtime: strPtr(fmt.Sprintf(`"%d"`, ts(15)))}, ts(15))},

		// ─── 16. localtime as float ──────────────────────────────────────────
		{16, "localtime_float", buildSwitchEnvelope(switchOverride{localtime: strPtr("1.778e9")}, ts(16))},

		// ─── 17. high-uptime seed for case 18 reboot ─────────────────────────
		{17, "uptime_high_seed_switch", buildSwitchEnvelope(switchOverride{uptime: int64Ptr(99999)}, ts(17))},

		// ─── 18. uptime regression → reboot detected + boot-up published ─────
		{18, "uptime_regression_reboot", buildSwitchEnvelope(switchOverride{uptime: int64Ptr(60)}, ts(18))},

		// ─── 19. cold-start switch (counter snapshot empty) — all deltas = 0 ─
		// First time this device is seen with these specific counters so
		// {mac}_port_statistics has nothing to diff against. After this
		// case, Redis has the snapshot for #20 to compute against.
		{19, "switch_cold_start_no_snapshot", buildSwitchEnvelope(switchOverride{
			eth0TXBytes:   int64Ptr(100000),
			eth0RXBytes:   int64Ptr(50000),
			eth0TXPackets: int64Ptr(1000),
			eth0RXPackets: int64Ptr(500),
		}, ts(19))},

		// ─── 20. counter growth → deltas computed (current > previous) ───────
		// Snapshot from #19 was tx=100000/rx=50000. New = +5000 each.
		{20, "switch_counter_growth", buildSwitchEnvelope(switchOverride{
			eth0TXBytes:   int64Ptr(105000),
			eth0RXBytes:   int64Ptr(55000),
			eth0TXPackets: int64Ptr(1100),
			eth0RXPackets: int64Ptr(600),
		}, ts(20))},

		// ─── 21. counter regression (current < previous) → delta = 0 ─────────
		// Simulates counter wrap or device reboot between samples.
		// Snapshot from #20: tx=105000/rx=55000. Inject smaller values.
		{21, "switch_counter_regression", buildSwitchEnvelope(switchOverride{
			eth0TXBytes:   int64Ptr(50000),
			eth0RXBytes:   int64Ptr(20000),
			eth0TXPackets: int64Ptr(500),
			eth0RXPackets: int64Ptr(200),
		}, ts(21))},

		// ─── 22. counter exactly equal → delta = 0 (no growth, idempotent) ───
		// After #21 snapshot is tx=50000/rx=20000. Use the same.
		{22, "switch_counter_no_growth", buildSwitchEnvelope(switchOverride{
			eth0TXBytes:   int64Ptr(50000),
			eth0RXBytes:   int64Ptr(20000),
			eth0TXPackets: int64Ptr(500),
			eth0RXPackets: int64Ptr(200),
		}, ts(22))},

		// ─── 23. uplink_interface="" → no port flagged uplink, speed=0 ───────
		// extractSpeed falls back to WAN.speed which doesn't exist → 0.
		{23, "uplink_iface_empty", buildSwitchEnvelope(switchOverride{
			uplinkIface: strPtr(""),
		}, ts(23))},

		// ─── 24. uplink_interface points at non-existent port → speed=0 ──────
		{24, "uplink_iface_phantom", buildSwitchEnvelope(switchOverride{
			uplinkIface: strPtr("Ethernet99"),
		}, ts(24))},

		// ─── 25. only non-eth port (Vlan1) → no SwitchPort rows ──────────────
		{25, "only_non_eth_port", buildSwitchEnvelope(switchOverride{
			nonEthPortOnly: true,
		}, ts(25))},

		// ─── 26. empty link-state.upstream → no SwitchPort rows ──────────────
		{26, "empty_upstream", buildSwitchEnvelope(switchOverride{
			noUpstream: true,
		}, ts(26))},

		// ─── 27. empty lldp-peers → no SwitchPortRealtime rows ───────────────
		{27, "empty_lldp_peers", buildSwitchEnvelope(switchOverride{
			noLLDPPeers: true,
		}, ts(27))},

		// ─── 28. LLDP peer on Vlan1 (non-eth port) → skipped ─────────────────
		{28, "lldp_on_non_eth", buildSwitchEnvelope(switchOverride{
			lldpOnNonEth: true,
		}, ts(28))},

		// ─── 29. LLDP peer with malformed MAC → tolerated (peer skipped) ─────
		{29, "lldp_bad_peer_mac", buildSwitchEnvelope(switchOverride{
			lldpBadMAC: true,
		}, ts(29))},

		// ─── 30. missing loop-detect-protocol on a port → defaults to "{}" ───
		{30, "missing_stp_block", buildSwitchEnvelope(switchOverride{
			missingSTP: true,
		}, ts(30))},

		// ─── 31. missing top-level unit.poe (no per-device PoE summary) ──────
		// Switch parser doesn't currently consume unit.poe, but verify
		// the absence doesn't crash the flow.
		{31, "missing_unit_poe", buildSwitchEnvelope(switchOverride{
			emptySwitchPoE: true,
		}, ts(31))},

		// ─── 32. category-overlay: cloud-header says AP (1) on switch payload ─
		// Service routes to AP path → switch-port-delta block skipped,
		// SwitchPort rows discarded; AP-port path runs but finds no AP
		// ports (parser still populates SwitchPorts based on shape).
		// Should process gracefully, not DLQ.
		{32, "category_overlay_ap", buildSwitchEnvelope(switchOverride{
			infraCategory: intPtr(1),
		}, ts(32))},

		// ─── 33. all 28 ports populated → high-cardinality stress ────────────
		{33, "all_28_ports_populated", buildSwitchEnvelope(switchOverride{
			huge24PortBurst: true,
		}, ts(33))},

		// ─── 34. lowercase ethernet0 (parser is case-insensitive on prefix) ──
		// ethPortPrefix is case-insensitive, but the captured port name
		// is preserved (lowercased to "ethernet0" by parser). Verify this
		// flows through cleanly.
		{34, "lowercase_eth_port", buildSwitchEnvelope(switchOverride{
			rawInner: func() string {
				inner := buildSwitchInner(switchOverride{}, ts(34), 89849)
				return strings.Replace(inner, `"Ethernet0":{`, `"ethernet0":{`, 1)
			}(),
		}, ts(34))},

		// ─── 35. cloud-header missing → use cached infra (switch=2) ──────────
		{35, "no_cloud_header", buildSwitchEnvelope(switchOverride{
			cloudHeader: strPtr(""),
		}, ts(35))},

		// ─── 36. py single-quoted JSON → DLQ ─────────────────────────────────
		{36, "py_single_quotes", `{'type':'infrastructure_state_event_message','event_type':'state','payload':'{}'}`},

		// ─── 37. localtime negative → DLQ (state.go epoch validation) ────────
		{37, "localtime_negative", buildSwitchEnvelope(switchOverride{
			localtime: strPtr("-1"),
		}, ts(37))},

		// ─── 38. final replay → confirms idempotency on switch path ──────────
		{38, "switch_replay_idempotent", buildSwitchEnvelope(switchOverride{}, ts(38))},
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
			fmt.Printf("[%2d] %-32s | %s\n", c.num, c.name, summarize(c.json))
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
	fmt.Printf("device_mac=%s topic=%s broker=%s (switch path)\n\n", deviceMAC, topic, *broker)

	t := topic
	for _, c := range tcs {
		err := p.Produce(&ck.Message{
			TopicPartition: ck.TopicPartition{Topic: &t, Partition: ck.PartitionAny},
			Key:            []byte(deviceMAC),
			Value:          []byte(c.json),
		}, nil)
		if err != nil {
			fmt.Printf("[%2d] %-32s | PRODUCE ERROR: %v\n", c.num, c.name, err)
		} else {
			fmt.Printf("[%2d] %-32s | sent (%d bytes)\n", c.num, c.name, len(c.json))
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
