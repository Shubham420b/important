// test_topomap_sample drives the topomap pipeline (Decode → Flatten
// → Project / ProjectSwitchEdges → service.Process via a no-op store
// + publisher) against the captured production sample at tmp.txt at
// the repo root.
//
// The sample is the inner `infrastructure_group_topomap_graph` (i.e.
// what CGW emits *before* it wraps the message in the cnc_res
// envelope). We wrap it in the outer envelope our Decode expects, so
// this exercises the exact bytes the live consumer would see.
//
// No DB, no Kafka — purely the in-memory transform path. Output is a
// human-readable summary suitable for sanity checks before wiring the
// topic into production.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	gojson "github.com/goccy/go-json"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/client"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/topomap"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/vendor"
)

// no-op store: counts calls and records the helper-overwrite rows so
// we can sanity-check what would land in drcn_helper_topology.
type noopStore struct {
	helperRows []topomap.OnlineRow

	infraSnapshotCalls int
	drcSnapshotCalls   int
	helperOverwrites   int
	onlineUpserts      int
	offlineUpserts     int

	switchClientsCalls  int
	switchRealtimeCalls int
	switchEventsCalls   int
	switchActiveCalls   int

	// infraSnapshot is the (mac → display_name) map. The harness
	// pre-populates it from the SAMPLE itself: every AP in the
	// payload becomes a "registered" infra so flatten doesn't drop
	// every client at the inner-join step.
	infraSnapshot map[string]string
}

func (s *noopStore) GetInfraSnapshot(_ context.Context) (map[string]string, error) {
	s.infraSnapshotCalls++
	return s.infraSnapshot, nil
}
func (s *noopStore) GetDRCSnapshot(_ context.Context, _ []string) ([]topomap.DRCSnapshotRow, error) {
	s.drcSnapshotCalls++
	return nil, nil
}
func (s *noopStore) OverwriteHelperTable(_ context.Context, rows []topomap.OnlineRow) error {
	s.helperOverwrites++
	s.helperRows = rows
	return nil
}
func (s *noopStore) RunOnlineUpsert(_ context.Context) (int64, error) {
	s.onlineUpserts++
	return 0, nil
}
func (s *noopStore) RunOfflineUpsert(_ context.Context, _ []string) (int64, error) {
	s.offlineUpserts++
	return 0, nil
}
func (s *noopStore) UpsertSwitchClients(_ context.Context, _ []topomap.SwitchEdge) error {
	s.switchClientsCalls++
	return nil
}
func (s *noopStore) UpsertSwitchRealtime(_ context.Context, _ []string) error {
	s.switchRealtimeCalls++
	return nil
}
func (s *noopStore) CreateSwitchUEEvents(_ context.Context, _ []topomap.SwitchEdge) ([]string, error) {
	s.switchEventsCalls++
	return nil, nil
}
func (s *noopStore) GetActiveSwitchUEs(_ context.Context, _ []topomap.SwitchEdge) ([]string, error) {
	s.switchActiveCalls++
	return nil, nil
}

// noopPublisher counts emits.
type noopPublisher struct {
	joins, leaves, switchJoin, switchLeave int
}

func (p *noopPublisher) PublishClientJoin(_ context.Context, _ topomap.ClientEvent) error {
	p.joins++
	return nil
}
func (p *noopPublisher) PublishClientLeave(_ context.Context, _ topomap.ClientEvent) error {
	p.leaves++
	return nil
}
func (p *noopPublisher) PublishSwitchJoin(_ context.Context, _ int64, _ string) error {
	p.switchJoin++
	return nil
}
func (p *noopPublisher) PublishSwitchLeave(_ context.Context, _ int64, _ string) error {
	p.switchLeave++
	return nil
}

// realAAA wraps the production client.Service decoder via an inert
// adapter — we don't need a DB-backed store for AAA decode since the
// dictionary is loaded on demand.
type passthroughAAA struct{}

func (passthroughAAA) BuildAAADetails(in client.AAAInnerPayload, _ client.EventType) client.AAADetails {
	// Minimal: just round-trip the raw attributes back so the
	// helper-row JSON column is populated. Production wire-up uses
	// *client.Service; the harness doesn't have a Postgres connection
	// so we can't construct that. The downstream effect is the same
	// shape (bytes through), only without RADIUS dictionary lookups.
	return client.AAADetails{
		AAAAttributes: in.AAARadiusAttributes,
	}
}

func main() {
	repoRoot := repoRootFromHarness()
	samplePath := filepath.Join(repoRoot, "tmp.txt")

	raw, err := os.ReadFile(samplePath)
	if err != nil {
		die("read sample %q: %v", samplePath, err)
	}
	// The captured file starts with a U+200B (ZWSP) prefix — strip
	// any leading whitespace + BOM/ZWSP variants so the JSON parser
	// sees a clean opening brace.
	// Strip BOM (U+FEFF), ZWSP (U+200B), and whitespace from the head
	// of the payload. Escapes only; this source file itself stays clean.
	raw = []byte(strings.TrimLeft(string(raw), "\ufeff\u200b\t\r\n "))
	fmt.Printf("Loaded sample: %s (%d bytes)\n", samplePath, len(raw))

	// The sample IS the inner graph (its top-level "type" is
	// "infrastructure_group_topomap_graph"). The live cnc_res topic
	// wraps it in an envelope:
	//   { type: "infrastructure_group_topomap_generate_response",
	//     cloud-header: "<json-encoded string>",
	//     infrastructure_group_topomap_graph: { ... } }
	// Wrap before handing to Decode so we exercise the exact path
	// the production consumer takes.
	wrapped := wrapAsCNCResponse(raw)
	fmt.Printf("Wrapped envelope: %d bytes\n", len(wrapped))

	decodeStart := time.Now()
	msg, err := topomap.Decode(wrapped)
	decodeElapsed := time.Since(decodeStart)
	if err != nil {
		die("decode: %v", err)
	}
	fmt.Printf("Decode elapsed: %.3fms\n", float64(decodeElapsed.Microseconds())/1000)
	fmt.Println()
	fmt.Println("=== Decode ===")
	fmt.Printf("  type:            %s\n", msg.Type)
	fmt.Printf("  infra_group_id:  %d\n", msg.InfraGroupID)
	fmt.Printf("  org_id:          %d\n", msg.OrgID)
	fmt.Printf("  site_venue_id:   %d\n", msg.SiteVenueID)
	fmt.Printf("  sequence_number: %d\n", msg.SequenceNumber)
	fmt.Printf("  timestamp:       %s (epoch=%d)\n",
		msg.Timestamp.UTC().Format(time.RFC3339Nano), msg.Timestamp.UnixMicro())
	fmt.Printf("  nodes total:     %d\n", len(msg.Nodes))

	// Per-type node counts.
	apCount, switchCount, clientCount, otherCount := 0, 0, 0, 0
	parentCount := 0
	for _, n := range msg.Nodes {
		switch n.Type {
		case "AP":
			apCount++
		case "Switch":
			switchCount++
		case "client":
			clientCount++
		default:
			otherCount++
		}
		parentCount += len(n.ParentNodes)
	}
	fmt.Printf("  by type:         AP=%d Switch=%d client=%d other=%d\n",
		apCount, switchCount, clientCount, otherCount)
	fmt.Printf("  parent edges:    %d (avg %.2f per node)\n",
		parentCount, float64(parentCount)/float64(len(msg.Nodes)))

	// Build infraNames from the AP/Switch nodes in the payload so
	// flatten doesn't drop everything at the inner-join step.
	infraNames := map[string]string{}
	for macKey, n := range msg.Nodes {
		if n.Type == "AP" || n.Type == "Switch" {
			bare := normalizeBare(macKey)
			infraNames[bare] = fmt.Sprintf("%s-%s", n.Type, bare[len(bare)-6:])
		}
	}
	fmt.Printf("  infra snapshot:  %d entries seeded from sample\n", len(infraNames))

	ptStart := time.Now()
	parentType := topomap.BuildParentTypeIndex(msg)
	ptElapsed := time.Since(ptStart)

	vluStart := time.Now()
	vlu := topomap.DefaultVendorLookup()
	vluElapsed := time.Since(vluStart)

	flatStart := time.Now()
	rows := topomap.Flatten(msg, parentType, infraNames, vlu, passthroughAAA{})
	flatElapsed := time.Since(flatStart)

	fmt.Println()
	fmt.Println("=== Flatten ===")
	fmt.Printf("  flat rows:       %d (%.2fms)\n", len(rows), float64(flatElapsed.Microseconds())/1000)
	// Breakdown of flat rows by (parent_type, node_type).
	flatBreak := map[string]int{}
	for _, r := range rows {
		flatBreak[fmt.Sprintf("%s-on-%s", r.Type, r.ParentType)]++
	}
	for k, v := range flatBreak {
		fmt.Printf("    %-20s %d\n", k, v)
	}

	projStart := time.Now()
	online := topomap.Project(rows, int64(msg.SiteVenueID))
	projElapsed := time.Since(projStart)

	swStart := time.Now()
	edgesPreview := topomap.ProjectSwitchEdges(rows)
	swElapsed := time.Since(swStart)
	_ = edgesPreview // ProjectSwitchEdges is repeated below for reporting; this just times it

	fmt.Println()
	fmt.Println("=== Project (client-on-AP, dedup by mac) ===")
	fmt.Printf("  online rows:     %d\n", len(online))
	if len(online) > 0 {
		sample := online[0]
		// Marshal once for compact display.
		j, _ := json.MarshalIndent(struct {
			MAC          string `json:"mac"`
			DeviceSerial string `json:"device_serial"`
			OrgID        int64  `json:"org_id"`
			VenueID      int64  `json:"venue_id"`
			InfraID      int64  `json:"infra_id"`
			SiteVenueID  int64  `json:"site_venue_id"`
			SSID         string `json:"ssid"`
			Band         string `json:"band"`
			Channel      *int64 `json:"channel"`
			ClientType   string `json:"client_type"`
			Vendor       string `json:"vendor"`
			NetworkID    string `json:"network_id"`
			IPv4Address  string `json:"ipv4_address"`
			InfraName    string `json:"infra_name"`
			EventType    string `json:"event_type"`
		}{
			sample.MAC, sample.DeviceSerial, sample.OrgID, sample.VenueID,
			sample.InfraID, sample.SiteVenueID, sample.SSID, sample.Band,
			sample.Channel, sample.ClientType, sample.Vendor,
			sample.NetworkID, sample.IPv4Address, sample.InfraName, sample.EventType,
		}, "    ", "  ")
		fmt.Printf("  sample row:\n    %s\n", string(j))
	}

	edges := topomap.ProjectSwitchEdges(rows)
	fmt.Println()
	fmt.Println("=== ProjectSwitchEdges ===")
	fmt.Printf("  switch edges:    %d\n", len(edges))

	// Invariants — fail loudly so the harness doubles as a smoke test.
	var problems []string
	for _, r := range online {
		if r.MAC == "" {
			problems = append(problems, "online row with empty MAC")
		}
		if r.DeviceSerial == "" {
			problems = append(problems, fmt.Sprintf("online row %s: empty device_serial", r.MAC))
		}
		if r.OrgID == 0 {
			problems = append(problems, fmt.Sprintf("online row %s: org_id=0", r.MAC))
		}
		if r.EventType != "client.join.pipeline" {
			problems = append(problems, fmt.Sprintf("online row %s: event_type=%q", r.MAC, r.EventType))
		}
		if r.UserDeviceStatus != "connected" {
			problems = append(problems, fmt.Sprintf("online row %s: userdevice_status=%q", r.MAC, r.UserDeviceStatus))
		}
		if !strings.Contains(r.MAC, ":") {
			problems = append(problems, fmt.Sprintf("online row %s: MAC not colon-form", r.MAC))
		}
	}
	// Dedup invariant: per (org, mac) only one online row.
	seen := map[string]struct{}{}
	for _, r := range online {
		k := fmt.Sprintf("%d/%s", r.OrgID, r.MAC)
		if _, dup := seen[k]; dup {
			problems = append(problems, "duplicate (org,mac) in online set: "+k)
		}
		seen[k] = struct{}{}
	}

	fmt.Println()
	fmt.Println("=== Invariants ===")
	if len(problems) == 0 {
		fmt.Println("  all OK")
	} else {
		for _, p := range problems {
			fmt.Println("  ✗ " + p)
		}
	}

	// Now run the full service.Process to exercise the orchestrator
	// end-to-end with the no-op store + publisher.
	store := &noopStore{infraSnapshot: infraNames}
	pub := &noopPublisher{}
	svc, err := topomap.NewService(topomap.Config{
		Store:     store,
		Publisher: pub,
		Vendor:    vlu,
		AAA:       passthroughAAA{},
	})
	if err != nil {
		die("new service: %v", err)
	}

	procStart := time.Now()
	if err := svc.Process(context.Background(), wrapped); err != nil {
		die("service.Process: %v", err)
	}
	procElapsed := time.Since(procStart)

	fmt.Println()
	fmt.Println("=== Service.Process orchestration ===")
	fmt.Printf("  total elapsed:           %.2fms\n", float64(procElapsed.Microseconds())/1000)
	fmt.Printf("  store.GetInfraSnapshot:  %d\n", store.infraSnapshotCalls)
	fmt.Printf("  store.GetDRCSnapshot:    %d\n", store.drcSnapshotCalls)
	fmt.Printf("  store.OverwriteHelper:   %d  (rows: %d)\n", store.helperOverwrites, len(store.helperRows))
	fmt.Printf("  store.RunOnlineUpsert:   %d\n", store.onlineUpserts)
	fmt.Printf("  store.RunOfflineUpsert:  %d\n", store.offlineUpserts)
	fmt.Printf("  store.UpsertSwitchClients:%d\n", store.switchClientsCalls)
	fmt.Printf("  store.UpsertSwitchRealtime:%d\n", store.switchRealtimeCalls)
	fmt.Printf("  store.CreateSwitchUEEvents:%d\n", store.switchEventsCalls)
	fmt.Printf("  store.GetActiveSwitchUEs:%d\n", store.switchActiveCalls)
	fmt.Printf("  publisher.ClientJoin:    %d\n", pub.joins)
	fmt.Printf("  publisher.ClientLeave:   %d\n", pub.leaves)
	fmt.Printf("  publisher.SwitchJoin:    %d\n", pub.switchJoin)
	fmt.Printf("  publisher.SwitchLeave:   %d\n", pub.switchLeave)

	// The drcSnapshot we returned is empty, so every online row
	// should be classified as newly-joined.
	if pub.joins != len(online) {
		fmt.Printf("  WARN expected joins=%d (== online rows), got %d\n", len(online), pub.joins)
	}

	// Per-stage timing roll-up. The first run is cold (Go runtime,
	// vendor OUI table load, JSON decoder cache, etc), so we report
	// both the cold pass above and a warm-loop median below.
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	fmt.Println()
	fmt.Println("=== Per-stage timing (cold pass) ===")
	fmt.Printf("  Decode (outer envelope + nodes):  %7.3fms\n", ms(decodeElapsed))
	fmt.Printf("  BuildParentTypeIndex:             %7.3fms\n", ms(ptElapsed))
	fmt.Printf("  DefaultVendorLookup (init):       %7.3fms\n", ms(vluElapsed))
	fmt.Printf("  Flatten (parent-explode+enrich):  %7.3fms\n", ms(flatElapsed))
	fmt.Printf("  Project (filter+dedupe):          %7.3fms\n", ms(projElapsed))
	fmt.Printf("  ProjectSwitchEdges:               %7.3fms\n", ms(swElapsed))
	fmt.Printf("  Service.Process total:            %7.3fms\n", ms(procElapsed))

	// Warm loop. 50 iterations — long enough to amortize anything not
	// hit during the cold pass, short enough to keep the harness
	// snappy. Median is more robust than mean for latency reporting.
	const iters = 50
	var (
		dEls = make([]time.Duration, 0, iters)
		fEls = make([]time.Duration, 0, iters)
		pEls = make([]time.Duration, 0, iters)
		sEls = make([]time.Duration, 0, iters)
		tEls = make([]time.Duration, 0, iters)
	)
	for i := 0; i < iters; i++ {
		t0 := time.Now()
		msg2, err := topomap.Decode(wrapped)
		if err != nil {
			die("warm decode: %v", err)
		}
		dEls = append(dEls, time.Since(t0))

		t1 := time.Now()
		pt2 := topomap.BuildParentTypeIndex(msg2)
		rows2 := topomap.Flatten(msg2, pt2, infraNames, vlu, passthroughAAA{})
		fEls = append(fEls, time.Since(t1))

		t2 := time.Now()
		online2 := topomap.Project(rows2, int64(msg2.SiteVenueID))
		pEls = append(pEls, time.Since(t2))
		_ = online2

		t3 := time.Now()
		_ = topomap.ProjectSwitchEdges(rows2)
		sEls = append(sEls, time.Since(t3))

		// Full Service.Process — includes the no-op store calls so
		// this is the closest in-memory analogue to per-message
		// pipeline latency once the DB ops are stubbed out.
		t4 := time.Now()
		if err := svc.Process(context.Background(), wrapped); err != nil {
			die("warm process: %v", err)
		}
		tEls = append(tEls, time.Since(t4))
	}

	med := func(ds []time.Duration) time.Duration {
		cp := make([]time.Duration, len(ds))
		copy(cp, ds)
		sortDurations(cp)
		return cp[len(cp)/2]
	}
	pNN := func(ds []time.Duration, p float64) time.Duration {
		cp := make([]time.Duration, len(ds))
		copy(cp, ds)
		sortDurations(cp)
		idx := int(float64(len(cp)-1) * p)
		return cp[idx]
	}

	fmt.Println()
	fmt.Printf("=== Per-stage timing (warm: %d iterations, in-process) ===\n", iters)
	fmt.Printf("  stage                              p50         p95\n")
	fmt.Printf("  Decode:                          %7.3fms  %7.3fms\n", ms(med(dEls)), ms(pNN(dEls, 0.95)))
	fmt.Printf("  Flatten (incl. ParentType):      %7.3fms  %7.3fms\n", ms(med(fEls)), ms(pNN(fEls, 0.95)))
	fmt.Printf("  Project:                         %7.3fms  %7.3fms\n", ms(med(pEls)), ms(pNN(pEls, 0.95)))
	fmt.Printf("  ProjectSwitchEdges:              %7.3fms  %7.3fms\n", ms(med(sEls)), ms(pNN(sEls, 0.95)))
	fmt.Printf("  Service.Process (full, no-op):   %7.3fms  %7.3fms\n", ms(med(tEls)), ms(pNN(tEls, 0.95)))
}

// sortDurations sorts a slice of durations ascending — tiny inline
// implementation to avoid pulling sort just for this.
func sortDurations(ds []time.Duration) {
	for i := 1; i < len(ds); i++ {
		for j := i; j > 0 && ds[j-1] > ds[j]; j-- {
			ds[j-1], ds[j] = ds[j], ds[j-1]
		}
	}
}

// wrapAsCNCResponse wraps the captured inner graph in the cnc_res
// envelope shape Decode expects. We pull the outer cloud-header out of
// the inner payload (which carries it as a nested object) and re-emit
// it as a JSON-encoded string — that's the on-wire form for the cnc_res
// topic.
func wrapAsCNCResponse(inner []byte) []byte {
	// Peek at the inner cloud-header so we can replay it on the outer.
	var peek struct {
		CloudHeader map[string]any `json:"cloud-header"`
	}
	if err := gojson.Unmarshal(inner, &peek); err != nil {
		die("peek inner cloud-header: %v", err)
	}
	hdrStr, err := gojson.Marshal(peek.CloudHeader)
	if err != nil {
		die("marshal outer cloud-header: %v", err)
	}

	out := map[string]any{
		"type":                                "infrastructure_group_topomap_generate_response",
		"cloud-header":                        string(hdrStr),
		"infrastructure_group_topomap_graph":  gojson.RawMessage(inner),
	}
	body, err := gojson.Marshal(out)
	if err != nil {
		die("marshal wrapped: %v", err)
	}
	return body
}

func normalizeBare(s string) string {
	out := make([]byte, 0, 12)
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == ':' || c == '-' || c == '.' {
			continue
		}
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		out = append(out, c)
	}
	return string(out)
}

// repoRootFromHarness assumes this binary is run from the repo root
// (the standard `go run ./scripts/e2e/test_topomap_sample` invocation).
// Returns the current working directory.
func repoRootFromHarness() string {
	cwd, err := os.Getwd()
	if err != nil {
		die("getwd: %v", err)
	}
	return cwd
}

func die(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "FATAL: "+format+"\n", args...)
	os.Exit(1)
}

// Compile-time guard.
var _ = vendor.Default
