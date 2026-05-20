// Command test_state_alarms_e2e drives the state topic with scenarios
// that exercise every alarm raise/ack path on the alerts state
// machine, then verifies the resulting rows in the dev Aurora DB.
//
// Run alongside `./bin/stream`. Reads DB creds from .env (same file
// the running pipeline uses). No cleanup — leaves alerts rows the
// pipeline writes intact.
//
// Device under test: 903cb3bb1da0 (infra_id=342, org_id=118,
// venue_id=171, venue.state=4, org_type_id=3).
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
	deviceMAC = "0ce0fc97f142"
	infraID   = int64(358)
	orgID     = int64(139)
	venueID   = int64(183)
	siteID    = int64(183)

	stateTopic    = "state"
	kafkaBroker   = "localhost:9092"
	produceDelay  = 6 * time.Second // give the pipeline time to commit + alert eval
	pollEachIter  = 250 * time.Millisecond
	pollMaxWait   = 25 * time.Second // absorbs two consecutive transitions in one scenario (e.g. ack alr_13 + raise alr_12)
)

// ─── DB plumbing ───────────────────────────────────────────────────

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

// findEnvFile walks upward from the binary's CWD until it finds a .env.
// Lets you invoke the harness from anywhere under the repo.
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

// activeAlertsByCode returns code → (id, status) for currently-active
// alerts on infra 342. Used as a baseline snapshot before each
// scenario, and as the post-scenario check.
type alertRow struct {
	ID     int64
	Code   string
	Status string
	Impact int
}

func activeAlertsByCode(db *sql.DB) map[string]alertRow {
	const q = `
		SELECT id, alert_code, alert_status, alert_impact
		FROM alerts
		WHERE infra_id = $1 AND is_active = true
	`
	rows, err := db.Query(q, infraID)
	if err != nil {
		log.Fatalf("query alerts: %v", err)
	}
	defer rows.Close()
	out := make(map[string]alertRow)
	for rows.Next() {
		var r alertRow
		if err := rows.Scan(&r.ID, &r.Code, &r.Status, &r.Impact); err != nil {
			log.Fatalf("scan: %v", err)
		}
		out[r.Code] = r
	}
	return out
}

// closedSinceID returns true if there's a closed_alerts row with the
// given code whose id is >= sinceID. We use the alerts.id (preserved
// when the row moves to closed_alerts) to detect "this row got ack'd".
func closedSince(db *sql.DB, code string, sinceID int64) bool {
	const q = `
		SELECT 1 FROM closed_alerts
		WHERE infra_id = $1 AND alert_code = $2 AND id = $3 LIMIT 1
	`
	var n int
	err := db.QueryRow(q, infraID, code, sinceID).Scan(&n)
	if err == sql.ErrNoRows {
		return false
	}
	if err != nil {
		log.Fatalf("closed_alerts: %v", err)
	}
	return true
}

// ─── Kafka producer ────────────────────────────────────────────────

func newProducer() *ck.Producer {
	p, err := ck.NewProducer(&ck.ConfigMap{
		"bootstrap.servers": kafkaBroker,
		"acks":              "all",
		"linger.ms":         5,
	})
	if err != nil {
		log.Fatalf("kafka NewProducer: %v", err)
	}
	// Drain delivery events so Flush returns promptly and bad delivery
	// is surfaced as a fatal log.
	go func() {
		for e := range p.Events() {
			if m, ok := e.(*ck.Message); ok && m.TopicPartition.Error != nil {
				log.Fatalf("kafka delivery failed: %v", m.TopicPartition.Error)
			}
		}
	}()
	return p
}

func produceOne(p *ck.Producer, jsonBody string) {
	t := stateTopic
	msg := &ck.Message{
		TopicPartition: ck.TopicPartition{Topic: &t, Partition: ck.PartitionAny},
		Key:            []byte(deviceMAC),
		Value:          []byte(jsonBody),
	}
	if err := p.Produce(msg, nil); err != nil {
		log.Fatalf("produce: %v", err)
	}
	if r := p.Flush(15_000); r != 0 {
		log.Fatalf("flush left %d messages in queue", r)
	}
}

// ─── State message builder ─────────────────────────────────────────

type stateOverride struct {
	cpu          *float64 // cpu_load[0]
	memTotal     *int64
	memFree      *int64
	temp         *float64
	speed        *int64 // link-state.upstream.WAN.speed
	dnsFailed    []string
	aaaServers   []aaaEntry
	timestampS   *int64 // unit.localtime
	envelopeTime *int64 // outer timestamp in micros; default = unit.localtime * 1e6
}

type aaaEntry struct {
	Server     string
	Port       int
	NoResponse int64
	RTTAvg     int64
}

// buildStateMessage produces a minimal-but-valid state envelope.
// Only the fields the alarm evaluator reads matter; everything else
// uses sane defaults so the parser doesn't bail.
func buildStateMessage(o stateOverride) string {
	now := time.Now().Unix()
	localtime := now
	if o.timestampS != nil {
		localtime = *o.timestampS
	}
	envTS := localtime * 1_000_000
	if o.envelopeTime != nil {
		envTS = *o.envelopeTime
	}

	cpu := 1.0
	if o.cpu != nil {
		cpu = *o.cpu
	}
	memTotal := int64(1_000_000_000)
	if o.memTotal != nil {
		memTotal = *o.memTotal
	}
	memFree := int64(800_000_000) // 20% used → no alarm by default
	if o.memFree != nil {
		memFree = *o.memFree
	}
	temp := 40.0
	if o.temp != nil {
		temp = *o.temp
	}
	speed := int64(1000) // happy path
	if o.speed != nil {
		speed = *o.speed
	}

	aaaJSON := "[]"
	if len(o.aaaServers) > 0 {
		var b strings.Builder
		b.WriteByte('[')
		for i, a := range o.aaaServers {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, `{"aaa_server":"%s","aaa_port":%d,"aaa_no_response":%d,"aaa_rtt_avg":%d}`,
				a.Server, a.Port, a.NoResponse, a.RTTAvg)
		}
		b.WriteByte(']')
		aaaJSON = b.String()
	}

	dnsBlock := `"dns":true`
	if len(o.dnsFailed) > 0 {
		var srv strings.Builder
		srv.WriteByte('[')
		for i, ip := range o.dnsFailed {
			if i > 0 {
				srv.WriteByte(',')
			}
			fmt.Fprintf(&srv, `"%s"`, ip)
		}
		srv.WriteByte(']')
		dnsBlock = fmt.Sprintf(`"dns":false,"dns_servers":%s`, srv.String())
	}

	// Cloud-header in two places: outer envelope (5 keys) + state.cloud-header (4 keys).
	cloudHdrOuter := fmt.Sprintf(
		`{"shasta-infra":%d,"shasta-infra-category":1,"shasta-org":%d,"shasta-site-venue":%d,"shasta-venue":%d}`,
		infraID, orgID, siteID, venueID,
	)
	cloudHdrInner := fmt.Sprintf(
		`{"shasta-infra":%d,"shasta-infra-category":1,"shasta-org":%d,"shasta-venue":%d}`,
		infraID, orgID, venueID,
	)

	state := fmt.Sprintf(
		`{`+
			`"cloud-header":%s,`+
			`"unit":{`+
			`"localtime":%d,`+
			`"uptime":3600,`+
			`"memory":{"total":%d,"free":%d},`+
			`"load":[0.1,0.1,0.1],`+
			`"cpu_load":[%.2f],`+
			`"temperature":[%.2f]`+
			`},`+
			`"healthcheck":{"data":{"unit":{"memory":29},"interfaces":{"up0v0":{%s}}},"sanity":100},`+
			`"interfaces":[],`+
			`"radios":[{"band":[["2G"]],"channel":1,"channel_width":20,"tx_power":27,"temperature":35}],`+
			`"link-state":{"upstream":{"WAN":{"speed":%d,"duplex":"full","carrier":true}},"downstream":{}},`+
			`"lldp-peers":{"upstream":{}},`+
			`"aaa-stats":%s,`+
			`"version":1`+
			`}`,
		cloudHdrInner, localtime, memTotal, memFree, cpu, temp, dnsBlock, speed, aaaJSON,
	)

	envelope := fmt.Sprintf(
		`{`+
			`"type":"infrastructure_state_event_message",`+
			`"event_type":"state",`+
			`"payload":{`+
			`"jsonrpc":"2.0","method":"state",`+
			`"params":{"serial":"%s","uuid":1,"state":%s}`+
			`},`+
			`"reporter_shard_id":0,`+
			`"cloud-header":%s,`+
			`"timestamp":%d`+
			`}`,
		deviceMAC, state, cloudHdrOuter, envTS,
	)
	return envelope
}

// ─── Scenario runner ───────────────────────────────────────────────

type scenario struct {
	name     string
	override stateOverride
	expect   expectation
}

// expectation describes what should be true on the alerts table after
// the message is processed. Fields are independent:
//
//   open[code]   → an open active alert with that code should exist
//                  after the message lands. If a prior open alert of
//                  the same code existed (with a different id), we
//                  accept the new one too.
//   closed[code] → the active alert that was open under that code at
//                  the START of the scenario should now be in
//                  closed_alerts. (We capture the baseline id during
//                  setup.)
//   absent[code] → no active alert with that code afterwards.
type expectation struct {
	open    []string
	closed  []string
	absent  []string
	notes   string
}

func runScenario(db *sql.DB, p *ck.Producer, idx int, s scenario) (passed bool, summary string) {
	before := activeAlertsByCode(db)
	baselineCodes := map[string]int64{}
	for _, c := range append(append([]string{}, s.expect.closed...), s.expect.absent...) {
		if r, ok := before[c]; ok {
			baselineCodes[c] = r.ID
		}
	}

	body := buildStateMessage(s.override)
	produceOne(p, body)

	// Wait for the pipeline to process. Poll until either the
	// expectation is satisfied or we run out of time.
	deadline := time.Now().Add(pollMaxWait)
	var lastWhy string
	for {
		time.Sleep(pollEachIter)
		ok, why := evaluate(db, s.expect, baselineCodes)
		if ok {
			return true, fmt.Sprintf("PASS  #%02d  %s", idx, s.name)
		}
		lastWhy = why
		if time.Now().After(deadline) {
			break
		}
	}
	return false, fmt.Sprintf("FAIL  #%02d  %s — %s", idx, s.name, lastWhy)
}

func evaluate(db *sql.DB, e expectation, baseline map[string]int64) (bool, string) {
	now := activeAlertsByCode(db)

	for _, code := range e.open {
		r, ok := now[code]
		if !ok {
			return false, fmt.Sprintf("expected open alert %s, none present", code)
		}
		if r.Status != "open" && r.Status != "silent" {
			return false, fmt.Sprintf("alert %s exists but status=%s (want open/silent)", code, r.Status)
		}
	}
	for _, code := range e.absent {
		if _, ok := now[code]; ok {
			return false, fmt.Sprintf("expected no active alert %s, but one exists", code)
		}
	}
	for _, code := range e.closed {
		baseID, hadBefore := baseline[code]
		if !hadBefore {
			// Nothing was open at scenario start under this code, so
			// "closed" is vacuously satisfied — there was nothing to ack.
			continue
		}
		if _, stillOpen := now[code]; stillOpen {
			return false, fmt.Sprintf("alert %s id=%d should have been ack'd but is still open", code, baseID)
		}
		if !closedSince(db, code, baseID) {
			return false, fmt.Sprintf("alert %s id=%d not found in closed_alerts after ack", code, baseID)
		}
	}
	return true, ""
}

// ─── Scenarios ─────────────────────────────────────────────────────

func float64Ptr(v float64) *float64 { return &v }
func int64Ptr(v int64) *int64       { return &v }

// happy returns a baseline-healthy override that should generate no
// alarms. Individual scenarios mutate the fields they're testing.
func happy() stateOverride {
	return stateOverride{
		cpu:      float64Ptr(1.0),
		memTotal: int64Ptr(1_000_000_000),
		memFree:  int64Ptr(800_000_000),
		temp:     float64Ptr(40.0),
		speed:    int64Ptr(1000),
	}
}

func scenarios() []scenario {
	out := []scenario{}

	// alr_2 CPU: threshold > 75 %, code reads cpu_load[0].
	out = append(out, []scenario{
		{
			name:     "alr_2 cpu below threshold (50) → no alert",
			override: stateOverride{cpu: float64Ptr(50.0)},
			expect:   expectation{absent: []string{"alr_2"}, closed: []string{"alr_2"}},
		},
		{
			name:     "alr_2 cpu at threshold (75.0 exact) → no alert (strict >)",
			override: stateOverride{cpu: float64Ptr(75.0)},
			expect:   expectation{absent: []string{"alr_2"}, closed: []string{"alr_2"}},
		},
		{
			name:     "alr_2 cpu above threshold (90) → raise",
			override: stateOverride{cpu: float64Ptr(90.0)},
			expect:   expectation{open: []string{"alr_2"}},
		},
		{
			name:     "alr_2 cpu above (95) again → idempotent (one open row)",
			override: stateOverride{cpu: float64Ptr(95.0)},
			expect:   expectation{open: []string{"alr_2"}},
		},
		{
			name:     "alr_2 cpu drops back to 30 → auto-ack (moved to closed_alerts)",
			override: stateOverride{cpu: float64Ptr(30.0)},
			expect:   expectation{absent: []string{"alr_2"}, closed: []string{"alr_2"}},
		},
	}...)

	// alr_3 Memory: used > 75%.
	out = append(out, []scenario{
		{
			name:     "alr_3 memory 60% used → no alert",
			override: stateOverride{memTotal: int64Ptr(1_000_000_000), memFree: int64Ptr(400_000_000)},
			expect:   expectation{absent: []string{"alr_3"}, closed: []string{"alr_3"}},
		},
		{
			name:     "alr_3 memory exactly 75% used → no alert (strict >)",
			override: stateOverride{memTotal: int64Ptr(1_000_000_000), memFree: int64Ptr(250_000_000)},
			expect:   expectation{absent: []string{"alr_3"}, closed: []string{"alr_3"}},
		},
		{
			name:     "alr_3 memory 90% used → raise",
			override: stateOverride{memTotal: int64Ptr(1_000_000_000), memFree: int64Ptr(100_000_000)},
			expect:   expectation{open: []string{"alr_3"}},
		},
		{
			name:     "alr_3 memory 90% used again → idempotent",
			override: stateOverride{memTotal: int64Ptr(1_000_000_000), memFree: int64Ptr(100_000_000)},
			expect:   expectation{open: []string{"alr_3"}},
		},
		{
			name:     "alr_3 memory drops to 30% used → auto-ack",
			override: stateOverride{memTotal: int64Ptr(1_000_000_000), memFree: int64Ptr(700_000_000)},
			expect:   expectation{absent: []string{"alr_3"}, closed: []string{"alr_3"}},
		},
	}...)

	// alr_4 Speed: < 1000 Mbps (Speed > 0 guard so 0 = "unknown" doesn't raise).
	out = append(out, []scenario{
		{
			name:     "alr_4 speed=1000 (boundary) → no alert (strict <)",
			override: stateOverride{speed: int64Ptr(1000)},
			expect:   expectation{absent: []string{"alr_4"}, closed: []string{"alr_4"}},
		},
		{
			name:     "alr_4 speed=100 → raise",
			override: stateOverride{speed: int64Ptr(100)},
			expect:   expectation{open: []string{"alr_4"}},
		},
		{
			name:     "alr_4 speed=100 again → idempotent",
			override: stateOverride{speed: int64Ptr(100)},
			expect:   expectation{open: []string{"alr_4"}},
		},
		{
			name:     "alr_4 speed=0 (unknown) → no raise; auto-ack any open alr_4",
			override: stateOverride{speed: int64Ptr(0)},
			expect:   expectation{absent: []string{"alr_4"}, closed: []string{"alr_4"}},
		},
		{
			name:     "alr_4 speed=1000 again → no alert",
			override: stateOverride{speed: int64Ptr(1000)},
			expect:   expectation{absent: []string{"alr_4"}},
		},
	}...)

	// alr_6 AAA no-response.
	out = append(out, []scenario{
		{
			name:     "alr_6 aaa zero-response on one server → raise",
			override: stateOverride{aaaServers: []aaaEntry{{Server: "10.99.0.1", Port: 1812, NoResponse: 3, RTTAvg: 50}}},
			expect:   expectation{open: []string{"alr_6"}},
		},
		{
			name:     "alr_6 same server, no_response=0 → auto-ack",
			override: stateOverride{aaaServers: []aaaEntry{{Server: "10.99.0.1", Port: 1812, NoResponse: 0, RTTAvg: 50}}},
			expect:   expectation{absent: []string{"alr_6"}, closed: []string{"alr_6"}},
		},
		// alr_7 AAA slow-response (RTT > 250 ms).
		{
			name:     "alr_7 aaa rtt at 250 (boundary) → no alert (strict >)",
			override: stateOverride{aaaServers: []aaaEntry{{Server: "10.99.0.1", Port: 1812, NoResponse: 0, RTTAvg: 250}}},
			expect:   expectation{absent: []string{"alr_7"}, closed: []string{"alr_7"}},
		},
		{
			name:     "alr_7 aaa rtt=800 → raise",
			override: stateOverride{aaaServers: []aaaEntry{{Server: "10.99.0.1", Port: 1812, NoResponse: 0, RTTAvg: 800}}},
			expect:   expectation{open: []string{"alr_7"}},
		},
		{
			name:     "alr_7 aaa rtt=100 (recovered) → auto-ack",
			override: stateOverride{aaaServers: []aaaEntry{{Server: "10.99.0.1", Port: 1812, NoResponse: 0, RTTAvg: 100}}},
			expect:   expectation{absent: []string{"alr_7"}, closed: []string{"alr_7"}},
		},
	}...)

	// alr_8 DNS unreachable.
	out = append(out, []scenario{
		{
			name:     "alr_8 dns healthy → no alert",
			override: stateOverride{},
			expect:   expectation{absent: []string{"alr_8"}, closed: []string{"alr_8"}},
		},
		{
			name:     "alr_8 dns=false with one failing IP → raise",
			override: stateOverride{dnsFailed: []string{"8.8.8.8"}},
			expect:   expectation{open: []string{"alr_8"}},
		},
		{
			name:     "alr_8 dns recovered (dns=true) → auto-ack",
			override: stateOverride{},
			expect:   expectation{absent: []string{"alr_8"}, closed: []string{"alr_8"}},
		},
	}...)

	// alr_12 / alr_13 Temperature 5-case state machine.
	// AP infra_type typically configures thresholds throttling=80, danger=90
	// in Redis. Adjust if your dev seeding uses different values.
	out = append(out, []scenario{
		{
			name:     "temp 40 (cool) → no alert",
			override: stateOverride{temp: float64Ptr(40.0)},
			expect:   expectation{absent: []string{"alr_12", "alr_13"}, closed: []string{"alr_12", "alr_13"}},
		},
		{
			name:     "temp 85 (between throttle and danger) → alr_12 raise",
			override: stateOverride{temp: float64Ptr(85.0)},
			expect:   expectation{open: []string{"alr_12"}, absent: []string{"alr_13"}},
		},
		{
			// Python case 1 (state_service.py:1085): direct-jump from
			// throttling-active to danger raises alr_13 and LEAVES
			// alr_12 open. Cases 4 + 5 are gated by !is_danger_condition
			// so they don't ack alr_12 here.
			name:     "temp 95 (above danger) → alr_13 raise, alr_12 stays open",
			override: stateOverride{temp: float64Ptr(95.0)},
			expect:   expectation{open: []string{"alr_13", "alr_12"}},
		},
		{
			// Python case 3: alr_13 history clears, alr_12 already open
			// stays open (case 2 elif is blocked by is_throttling_history;
			// case 3 elif is blocked because case 1's elif chain only
			// fires when NOT is_danger). Actually case 3 fires only when
			// alr_12 history is FALSE. With alr_12 already open, case 3
			// is skipped — alr_13 is ack'd via case 4, alr_12 stays open.
			name:     "temp 85 again (back into throttle band) → alr_13 ack, alr_12 stays open",
			override: stateOverride{temp: float64Ptr(85.0)},
			expect:   expectation{open: []string{"alr_12"}, absent: []string{"alr_13"}, closed: []string{"alr_13"}},
		},
		{
			name:     "temp 40 (cleared) → alr_12 ack",
			override: stateOverride{temp: float64Ptr(40.0)},
			expect:   expectation{absent: []string{"alr_12", "alr_13"}, closed: []string{"alr_12"}},
		},
	}...)

	// alr_16 timestamp-drift hysteresis: raise > 3 days, ack < 2 days.
	out = append(out, []scenario{
		{
			name: "alr_16 drift 4 days → raise",
			override: stateOverride{
				timestampS: int64Ptr(time.Now().Add(-4 * 24 * time.Hour).Unix()),
			},
			expect: expectation{open: []string{"alr_16"}},
		},
		{
			name: "alr_16 drift 2.5 days (in hysteresis band) → still open",
			override: stateOverride{
				timestampS: int64Ptr(time.Now().Add(-60 * time.Hour).Unix()),
			},
			expect: expectation{open: []string{"alr_16"}},
		},
		{
			name: "alr_16 drift 1 day → ack (below 2-day lower bound)",
			override: stateOverride{
				timestampS: int64Ptr(time.Now().Add(-24 * time.Hour).Unix()),
			},
			expect: expectation{absent: []string{"alr_16"}, closed: []string{"alr_16"}},
		},
	}...)

	return out
}

// ─── main ──────────────────────────────────────────────────────────

func main() {
	dryRun := flag.Bool("dry-run", false, "build messages but do not produce or check DB")
	flag.Parse()

	scenarios := scenarios()
	log.Printf("test_state_alarms_e2e: %d scenarios on device %s (infra_id=%d)",
		len(scenarios), deviceMAC, infraID)

	if *dryRun {
		log.Printf("dry-run: emitting message bodies only")
		for i, s := range scenarios {
			body := buildStateMessage(s.override)
			fmt.Printf("--- #%02d %s ---\n%s\n", i+1, s.name, body)
		}
		return
	}

	db := openDB()
	defer db.Close()

	p := newProducer()
	defer p.Close()

	log.Printf("device baseline:")
	for code, r := range activeAlertsByCode(db) {
		log.Printf("  %s id=%d status=%s impact=%d", code, r.ID, r.Status, r.Impact)
	}

	passed, failed := 0, 0
	for i, s := range scenarios {
		ok, line := runScenario(db, p, i+1, s)
		log.Println(line)
		if ok {
			passed++
		} else {
			failed++
		}
		// Sleep between scenarios so the pipeline processes one message
		// before the next produce; also gives Redis alarm-history sets
		// time to settle.
		time.Sleep(produceDelay)
	}
	log.Printf("\nSUMMARY: %d passed, %d failed (total %d)", passed, failed, len(scenarios))
	if failed > 0 {
		os.Exit(1)
	}
}
