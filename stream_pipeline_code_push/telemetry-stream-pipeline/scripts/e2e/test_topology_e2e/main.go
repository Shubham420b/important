// Command test_topology_e2e drives the topology topic with scenarios
// that exercise the client_join / client_leave state machine
// (wired + wireless, AP + Switch) and verifies the resulting rows in
// userdevice_events + device_realtime_clients_new.
//
// Run alongside `./bin/stream`. Reads DB creds from .env. No cleanup.
//
// Devices under test:
//
//	AP     infra_id=358  mac=0ce0fc97f142  org=139 venue=183
//	Switch infra_id=285  mac=0ce0fc81f710  org=139 venue=183
package main

import (
	"bufio"
	"context"
	"database/sql"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	ck "github.com/confluentinc/confluent-kafka-go/v2/kafka"
	_ "github.com/jackc/pgx/v5/stdlib"
)

const (
	apInfraID     = int64(358)
	apMAC         = "0ce0fc97f142"
	switchInfraID = int64(285)
	switchMAC     = "0ce0fc81f710"
	orgID         = int64(139)
	venueID       = int64(183)
	siteID        = int64(183)

	topologyTopic = "topology"
	kafkaBroker   = "localhost:9092"
	pollEachIter  = 250 * time.Millisecond
	pollMaxWait   = 25 * time.Second
)

// ─── DB plumbing ─────────────────────────────────────────────────────

func loadEnv() (host, name, user, pass, sslmode string) {
	f, err := os.Open(findEnvFile())
	if err != nil {
		log.Fatalf("open .env: %v", err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<16), 1<<16)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		eq := strings.IndexByte(line, '=')
		if eq < 0 {
			continue
		}
		k, v := line[:eq], line[eq+1:]
		switch k {
		case "TELEMETRY_DB_URL":
			if c := strings.IndexByte(v, ':'); c >= 0 {
				host = v[:c]
			} else {
				host = v
			}
		case "TELEMETRY_DB_NAME":
			name = v
		case "TELEMETRY_DB_USERNAME":
			user = v
		case "TELEMETRY_DB_PASSWORD":
			pass = v
		case "TELEMETRY_DB_SSLMODE":
			sslmode = v
		}
	}
	if host == "" || name == "" || user == "" || pass == "" {
		log.Fatalf(".env missing TELEMETRY_DB_* keys")
	}
	if sslmode == "" {
		sslmode = "require"
	}
	return
}

func findEnvFile() string {
	cwd, err := os.Getwd()
	if err != nil {
		log.Fatalf("getwd: %v", err)
	}
	for dir := cwd; ; {
		candidate := filepath.Join(dir, ".env")
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	log.Fatalf("no .env found upward from %s", cwd)
	return ""
}

func openDB() *sql.DB {
	h, n, u, p, s := loadEnv()
	dsn := fmt.Sprintf(
		"host=%s port=5432 dbname=%s user=%s password=%s sslmode=%s connect_timeout=20",
		h, n, u, p, s,
	)
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		log.Fatalf("sql.Open: %v", err)
	}
	if err := db.PingContext(context.Background()); err != nil {
		log.Fatalf("db ping: %v", err)
	}
	return db
}

// ─── Row snapshots ───────────────────────────────────────────────────

// realtimeRow is the slice of device_realtime_clients_new we assert on.
// All fields are nullable in DB so we use sql.Null* + slice types.
type realtimeRow struct {
	MAC            string
	Status         string
	ClientType     string
	SSID           sql.NullString
	Band           sql.NullString
	Channel        sql.NullString
	NetworkID      sql.NullInt64
	Port           sql.NullString
	Switches       []byte
	IPv4Addresses  pgArray // text[] surfaces as a Postgres array literal via pgx-stdlib
	AAAServer      sql.NullString
	AAAPort        sql.NullInt64
	AAAUsername    sql.NullString
	AAAReplyMsg    sql.NullString
	AAAAttributes  []byte
	AAAVlanID      sql.NullInt64
	EventType      sql.NullString
}

// pgArray scans a Postgres array literal ("{a,b,c}") into []string.
// pgx-stdlib reports text[] columns as a single string at the
// database/sql layer; we parse it here so the harness's existing
// []string consumers work unchanged.
type pgArray []string

func (a *pgArray) Scan(src any) error {
	if src == nil {
		*a = nil
		return nil
	}
	var s string
	switch v := src.(type) {
	case string:
		s = v
	case []byte:
		s = string(v)
	default:
		return fmt.Errorf("pgArray: unsupported type %T", src)
	}
	if len(s) < 2 || s[0] != '{' || s[len(s)-1] != '}' {
		return fmt.Errorf("pgArray: not a Postgres array literal: %q", s)
	}
	body := s[1 : len(s)-1]
	if body == "" {
		*a = nil
		return nil
	}
	// Postgres quotes elements containing commas/quotes; this harness
	// only needs to handle plain IPv4 strings, so a naive split is
	// sufficient. Revisit if scenarios start storing quoted entries.
	*a = strings.Split(body, ",")
	return nil
}

func realtimeFor(db *sql.DB, mac string, orgID int64) (realtimeRow, bool) {
	const q = `
		SELECT
			mac, userdevice_status, client_type, ssid, band, channel,
			network_id, port, switches, ipv4_addresses,
			aaa_server, aaa_port, aaa_username, aaa_replymsg, aaa_attributes, aaa_vlan_id,
			event_type
		FROM device_realtime_clients_new
		WHERE mac = $1 AND org_id = $2
		LIMIT 1
	`
	var r realtimeRow
	err := db.QueryRow(q, mac, orgID).Scan(
		&r.MAC, &r.Status, &r.ClientType, &r.SSID, &r.Band, &r.Channel,
		&r.NetworkID, &r.Port, &r.Switches, &r.IPv4Addresses,
		&r.AAAServer, &r.AAAPort, &r.AAAUsername, &r.AAAReplyMsg, &r.AAAAttributes, &r.AAAVlanID,
		&r.EventType,
	)
	if err == sql.ErrNoRows {
		return r, false
	}
	if err != nil {
		log.Fatalf("realtime query (mac=%s): %v", mac, err)
	}
	return r, true
}

// latestTimelineRow returns the most recent userdevice_events row for
// this client + org.
type timelineRow struct {
	Status        string
	EventType     string
	ClientType    sql.NullString
	SSID          sql.NullString
	Band          sql.NullString
	Port          sql.NullString
	AAAServer     sql.NullString
	AAAPort       sql.NullInt64
	AAAUsername   sql.NullString
	AAAAttributes []byte
}

func latestTimelineRow(db *sql.DB, mac string, orgID int64) (timelineRow, bool) {
	const q = `
		SELECT
			userdevice_status, event_type, NULL::text AS client_type, ssid, band, port,
			aaa_server, aaa_port, aaa_username, aaa_attributes
		FROM userdevice_events
		WHERE mac = $1 AND org_id = $2
		ORDER BY timestamp DESC
		LIMIT 1
	`
	var r timelineRow
	err := db.QueryRow(q, mac, orgID).Scan(
		&r.Status, &r.EventType, &r.ClientType, &r.SSID, &r.Band, &r.Port,
		&r.AAAServer, &r.AAAPort, &r.AAAUsername, &r.AAAAttributes,
	)
	if err == sql.ErrNoRows {
		return r, false
	}
	if err != nil {
		log.Fatalf("timeline query: %v", err)
	}
	return r, true
}

// ─── Kafka producer ──────────────────────────────────────────────────

func newProducer() *ck.Producer {
	p, err := ck.NewProducer(&ck.ConfigMap{
		"bootstrap.servers": kafkaBroker,
		"acks":              "all",
		"linger.ms":         5,
	})
	if err != nil {
		log.Fatalf("kafka NewProducer: %v", err)
	}
	go func() {
		for e := range p.Events() {
			if m, ok := e.(*ck.Message); ok && m.TopicPartition.Error != nil {
				log.Fatalf("kafka delivery failed: %v", m.TopicPartition.Error)
			}
		}
	}()
	return p
}

func produceOne(p *ck.Producer, body string) {
	t := topologyTopic
	msg := &ck.Message{
		TopicPartition: ck.TopicPartition{Topic: &t, Partition: ck.PartitionAny},
		Key:            []byte(apMAC),
		Value:          []byte(body),
	}
	if err := p.Produce(msg, nil); err != nil {
		log.Fatalf("produce: %v", err)
	}
	if r := p.Flush(15_000); r != 0 {
		log.Fatalf("flush left %d messages in queue", r)
	}
}

// ─── Payload builders ────────────────────────────────────────────────

func nowMicros() int64 { return time.Now().UnixMicro() }

// cloudHeader returns the inline JSON for shasta-org/venue/site/infra.
func cloudHeader(infraID int64, infraCat int) string {
	return fmt.Sprintf(
		`"cloud-header":{"shasta-org":%d,"shasta-venue":%d,"shasta-site-venue":%d,"shasta-infra":%d,"shasta-infra-category":%d}`,
		orgID, venueID, siteID, infraID, infraCat,
	)
}

// wiredJoin builds a wired client_join. infraCat must match the
// infra's actual category (1=AP, 2=Switch) because the cloud-header
// overlays that field onto the cached infra context — sending a
// wrong category disables the AP-side LAN-port gate.
func wiredJoin(clientMAC, infraSerial string, infraID int64, infraCat int, seq, ts int64, port string, vlan int) string {
	return fmt.Sprintf(
		`{"type":"client_join","reporter_shard_id":0,"infra_group_id":%d,"client":"%s","infra_group_infra":"%s","connection_type":"wired","port_params":{"port_name":"%s","vlan_id":%d},"aaa_data":null,%s,"sequence_number":%d,"timestamp":%d}`,
		venueID, clientMAC, infraSerial, port, vlan, cloudHeader(infraID, infraCat), seq, ts,
	)
}

func wiredLeave(clientMAC, infraSerial string, infraID int64, infraCat int, seq, ts int64, port string) string {
	return fmt.Sprintf(
		`{"type":"client_leave","reporter_shard_id":0,"infra_group_id":%d,"client":"%s","infra_group_infra":"%s","connection_type":"wired","port_params":{"port_name":"%s"},"aaa_data":null,%s,"sequence_number":%d,"timestamp":%d}`,
		venueID, clientMAC, infraSerial, port, cloudHeader(infraID, 2), seq, ts,
	)
}

func wirelessJoin(clientMAC string, infraID, seq, ts int64, ssid, ip string) string {
	aaa := `"aaa_data":{"aaa_port":1812,"aaa_radius_attributes":[{"attr":1,"desc":"","val":"demo"},{"attr":18,"desc":"","val":"Request processed"}],"aaa_replymsg":"Request processed","aaa_rtt":20,"aaa_server":"10.0.0.1","aaa_username":"demo"}`
	port := fmt.Sprintf(`"port_params":{"ssid":"%s","band":"5G","channel":36,"channel_width":20,"rssi":-50,"network_id":"1000"}`, ssid)
	return fmt.Sprintf(
		`{"type":"client_join","reporter_shard_id":0,"infra_group_id":%d,"client":"%s","infra_group_infra":"%s","connection_type":"wireless",%s,%s,%s,"sequence_number":%d,"ipaddress":"%s","timestamp":%d}`,
		venueID, clientMAC, apMAC, port, aaa, cloudHeader(infraID, 1), seq, ip, ts,
	)
}

func wirelessLeave(clientMAC string, infraID, seq, ts int64) string {
	aaa := `"aaa_data":{"aaa_port":1812,"aaa_radius_attributes":[{"attr":1,"type":1,"val":"64656d6f"},{"attr":18,"type":1,"val":"526571756573742070726f636573736564"}],"aaa_replymsg":"Request processed","aaa_rtt":20,"aaa_server":"10.0.0.1","aaa_username":"demo"}`
	return fmt.Sprintf(
		`{"type":"client_leave","reporter_shard_id":0,"infra_group_id":%d,"client":"%s","infra_group_infra":"%s","connection_type":"wireless","port_params":{"band":"5G"},%s,%s,"sequence_number":%d,"timestamp":%d}`,
		venueID, clientMAC, apMAC, aaa, cloudHeader(infraID, 1), seq, ts,
	)
}

// wirelessMigrate builds a client_migrate payload matching the
// production wire shape: top-level ssid/band/channel/rssi, nested
// source_data with the prior AP's cloud-header carrying shasta-infra
// (the old infra_id).
func wirelessMigrate(clientMAC string, newInfraID, oldInfraID, seq, ts int64, newSSID, newBand string, newChannel, newRSSI int) string {
	sourceData := fmt.Sprintf(
		`"source_data":{"cloud-header":{"shasta-infra":%d,"shasta-infra-category":1,"shasta-venue":%d},"connection_type":"wireless","ssid":"%s","band":"2G","port_name":null,"channel":1,"rssi":-75,"vlan_id":null,"infra_group_infra_device":"%s","aaa_data":null}`,
		oldInfraID, venueID, newSSID, apMAC,
	)
	return fmt.Sprintf(
		`{"type":"client_migrate","reporter_shard_id":0,"infra_group_id":%d,"client":"%s","infra_group_infra_device":"%s","connection_type":"wireless","ssid":"%s","band":"%s",%s,"sequence_number":%d,"channel":%d,"rssi":%d,"vlan_id":null,%s,"aaa_data":null,"timestamp":%d}`,
		venueID, clientMAC, apMAC, newSSID, newBand, cloudHeader(newInfraID, 1), seq, newChannel, newRSSI, sourceData, ts,
	)
}

// ─── Scenarios ───────────────────────────────────────────────────────

// expectation captures DB state assertions after a payload is produced.
type expectation struct {
	mac        string
	status     string // expected userdevice_status in realtime row; "" → don't check
	ssid       string // expected ssid; "" → don't check
	band       string // expected band; "" → don't check
	port       string // expected port column; "" → don't check
	switchesOk bool   // expect non-null switches JSON
	aaaServer  string // expected aaa_server; "" → don't check
	username   string // expected aaa_username; "" → don't check
	ipv4       string // expected ipv4_addresses[0]; "" → don't check
	aaaAttrsOk bool   // expect aaa_attributes to be a non-empty JSON array

	// eventType (timeline): expected userdevice_events.event_type for
	// the latest row. "" → don't check. Used to verify migrate
	// rewrites to client.roaming.pipeline.
	eventType string

	// notesOnly = true means produce the payload but don't assert
	// against the realtime row. Used for "dropped on the floor" cases.
	notesOnly bool
}

type scenario struct {
	name     string
	body     string
	expect   expectation
}

func wirelessClientMAC() string { return "02-00-00-00-00-10" }
func wiredClientMAC() string    { return "02-00-00-00-00-20" }

// colonForm converts the dash-form MAC to colon-form, mirroring Python.
func colonForm(dashMAC string) string {
	return strings.ReplaceAll(dashMAC, "-", ":")
}

func scenarios() []scenario {
	base := nowMicros()
	ts := func(offsetSec int64) int64 { return base + offsetSec*1_000_000 }
	wMAC := wirelessClientMAC()
	wColon := colonForm(wMAC)
	dMAC := wiredClientMAC()
	dColon := colonForm(dMAC)

	return []scenario{
		{
			name: "wireless join → realtime row exists with aaa + ipv4",
			body: wirelessJoin(wMAC, apInfraID, 1, ts(1), "DemoSSID", "10.0.0.50"),
			expect: expectation{
				mac:        wColon,
				status:     "connected",
				ssid:       "DemoSSID",
				aaaServer:  "10.0.0.1",
				username:   "demo",
				ipv4:       "10.0.0.50",
				aaaAttrsOk: true,
			},
		},
		{
			name: "wireless leave → row flips to disconnected",
			body: wirelessLeave(wMAC, apInfraID, 2, ts(2)),
			expect: expectation{
				mac:    wColon,
				status: "disconnected",
			},
		},
		{
			name: "duplicate wireless leave → no row change, no error",
			body: wirelessLeave(wMAC, apInfraID, 3, ts(3)),
			expect: expectation{
				mac:    wColon,
				status: "disconnected",
			},
		},
		{
			name: "wireless rejoin with new IP → row connected, new ipv4",
			body: wirelessJoin(wMAC, apInfraID, 4, ts(4), "DemoSSID", "10.0.0.51"),
			expect: expectation{
				mac:    wColon,
				status: "connected",
				ipv4:   "10.0.0.51",
			},
		},
		{
			name: "wireless rejoin same IP → idempotent, still connected",
			body: wirelessJoin(wMAC, apInfraID, 5, ts(5), "DemoSSID", "10.0.0.51"),
			expect: expectation{
				mac:    wColon,
				status: "connected",
				ipv4:   "10.0.0.51",
			},
		},
		{
			name: "wired join on Switch → switches JSON populated",
			body: wiredJoin(dMAC, switchMAC, switchInfraID, 2, 1, ts(6), "Ethernet5", 1),
			expect: expectation{
				mac:        dColon,
				status:     "connected",
				port:       "Ethernet5",
				switchesOk: true,
			},
		},
		{
			name: "wired leave on Switch → row flips to disconnected",
			body: wiredLeave(dMAC, switchMAC, switchInfraID, 2, 2, ts(7), "Ethernet5"),
			expect: expectation{
				mac:    dColon,
				status: "disconnected",
			},
		},
		{
			name: "wired join on AP with LAN port → port column populated",
			body: wiredJoin(dMAC, apMAC, apInfraID, 1, 8, ts(8), "LAN1", 100),
			expect: expectation{
				mac:    dColon,
				status: "connected",
				port:   "LAN1",
			},
		},
		{
			name: "wired join on AP with non-LAN port → DROPPED (not LAN-prefix)",
			body: wiredJoin(dMAC, apMAC, apInfraID, 1, 9, ts(9), "WAN1", 100),
			expect: expectation{
				// LAN-port gate at service.go:316 drops non-LAN wired
				// events on AP infras BEFORE writing. The realtime row
				// should still show LAN1 (from the prior scenario).
				mac:    dColon,
				status: "connected",
				port:   "LAN1",
			},
		},
		{
			name: "unknown event type → DROPPED, realtime untouched",
			body: fmt.Sprintf(
				`{"type":"client_associate","reporter_shard_id":0,"infra_group_id":%d,"client":"%s","infra_group_infra":"%s","connection_type":"wireless","port_params":{"band":"5G"},%s,"sequence_number":10,"timestamp":%d}`,
				venueID, wMAC, apMAC, cloudHeader(apInfraID, 1), ts(10),
			),
			expect: expectation{
				mac:    wColon,
				status: "connected",
			},
		},
		{
			name: "malformed cloud-header → dropped before infra lookup",
			body: fmt.Sprintf(
				`{"type":"client_join","reporter_shard_id":0,"infra_group_id":%d,"client":"%s","infra_group_infra":"%s","connection_type":"wireless","port_params":{"band":"5G"},"cloud-header":"{not json","sequence_number":11,"timestamp":%d}`,
				venueID, wMAC, apMAC, ts(11),
			),
			expect: expectation{notesOnly: true},
		},
		{
			name: "missing client MAC → dropped (ClientMAC.IsZero)",
			body: fmt.Sprintf(
				`{"type":"client_join","reporter_shard_id":0,"infra_group_id":%d,"infra_group_infra":"%s","connection_type":"wireless","port_params":{"band":"5G"},%s,"sequence_number":12,"timestamp":%d}`,
				venueID, apMAC, cloudHeader(apInfraID, 1), ts(12),
			),
			expect: expectation{notesOnly: true},
		},
		// ─── client_migrate (band change) ────────────────────────────────
		{
			name: "client_migrate (2G→5G) → realtime rewrites event_type to client.roaming.pipeline",
			body: wirelessMigrate(wMAC, apInfraID, apInfraID-1, 13, ts(13), "DemoSSID", "5G", 157, -57),
			expect: expectation{
				mac:       wColon,
				status:    "connected",
				band:      "5G",
				eventType: "client.roaming.pipeline",
			},
		},
		// ─── Sequence-gap detection ─────────────────────────────────────
		// Producing seq=100 after the running counters should trigger
		// the gap detection path. We can't assert the CNC topomap
		// payload from here (no consumer wired up), but we CAN assert
		// that the message itself processes successfully — meaning
		// the gap detector advanced `last` past the missing range
		// rather than crashing or dropping the message.
		{
			name: "sequence gap (jump from N to N+100) → message still processed",
			body: wirelessJoin(wMAC, apInfraID, 100, ts(14), "DemoSSID", "10.0.0.99"),
			expect: expectation{
				mac:    wColon,
				status: "connected",
				ipv4:   "10.0.0.99",
			},
		},
		// ─── Replay (seq <= last) ────────────────────────────────────────
		// After the gap to seq=100 the detector's `last` is 100.
		// Producing seq=50 is a replay — the detector should silently
		// drop the gap path but still process the message body.
		{
			name: "sequence replay (seq < last) → message still processed",
			body: wirelessLeave(wMAC, apInfraID, 50, ts(15)),
			expect: expectation{
				mac:    wColon,
				status: "disconnected",
			},
		},
	}
}

// ─── Assertion ───────────────────────────────────────────────────────

func evaluate(db *sql.DB, e expectation) (bool, string) {
	if e.notesOnly {
		return true, "produced; no DB assertion"
	}
	row, ok := realtimeFor(db, e.mac, orgID)
	if !ok {
		return false, fmt.Sprintf("no realtime row for mac=%s", e.mac)
	}
	if e.status != "" && row.Status != e.status {
		return false, fmt.Sprintf("status=%s (want %s)", row.Status, e.status)
	}
	if e.ssid != "" && (!row.SSID.Valid || row.SSID.String != e.ssid) {
		return false, fmt.Sprintf("ssid=%v (want %q)", row.SSID.String, e.ssid)
	}
	if e.band != "" && (!row.Band.Valid || row.Band.String != e.band) {
		return false, fmt.Sprintf("band=%v (want %q)", row.Band.String, e.band)
	}
	if e.port != "" && (!row.Port.Valid || row.Port.String != e.port) {
		return false, fmt.Sprintf("port=%v (want %q)", row.Port.String, e.port)
	}
	if e.switchesOk && len(row.Switches) == 0 {
		return false, "switches JSON is NULL/empty"
	}
	if e.aaaServer != "" && (!row.AAAServer.Valid || row.AAAServer.String != e.aaaServer) {
		return false, fmt.Sprintf("aaa_server=%v (want %q)", row.AAAServer.String, e.aaaServer)
	}
	if e.username != "" && (!row.AAAUsername.Valid || row.AAAUsername.String != e.username) {
		return false, fmt.Sprintf("aaa_username=%v (want %q)", row.AAAUsername.String, e.username)
	}
	if e.ipv4 != "" {
		found := false
		for _, ip := range row.IPv4Addresses {
			if ip == e.ipv4 {
				found = true
				break
			}
		}
		if !found {
			return false, fmt.Sprintf("ipv4_addresses=%v (want %s)", row.IPv4Addresses, e.ipv4)
		}
	}
	if e.aaaAttrsOk {
		if len(row.AAAAttributes) == 0 || string(row.AAAAttributes) == "null" {
			return false, "aaa_attributes is NULL/empty"
		}
	}
	if e.eventType != "" {
		tr, ok := latestTimelineRow(db, e.mac, orgID)
		if !ok {
			return false, fmt.Sprintf("no timeline row for mac=%s", e.mac)
		}
		if tr.EventType != e.eventType {
			return false, fmt.Sprintf("timeline event_type=%s (want %s)", tr.EventType, e.eventType)
		}
	}
	return true, ""
}

// ─── Runner ──────────────────────────────────────────────────────────

func runScenario(db *sql.DB, p *ck.Producer, idx int, s scenario) (bool, string) {
	produceOne(p, s.body)
	deadline := time.Now().Add(pollMaxWait)
	var lastWhy string
	for {
		time.Sleep(pollEachIter)
		ok, why := evaluate(db, s.expect)
		if ok {
			return true, fmt.Sprintf("PASS  #%02d  %s", idx, s.name)
		}
		lastWhy = why
		if time.Now().After(deadline) {
			return false, fmt.Sprintf("FAIL  #%02d  %s — %s", idx, s.name, lastWhy)
		}
	}
}

func main() {
	flag.Parse()
	db := openDB()
	defer db.Close()
	p := newProducer()
	defer p.Close()

	scns := scenarios()
	log.Printf("test_topology_e2e: %d scenarios", len(scns))

	passed, failed := 0, 0
	for i, s := range scns {
		ok, summary := runScenario(db, p, i+1, s)
		log.Println(summary)
		if ok {
			passed++
		} else {
			failed++
		}
	}

	log.Printf("\nSUMMARY: %d passed, %d failed (total %d)", passed, failed, len(scns))
	if failed > 0 {
		os.Exit(1)
	}
}
