// Command test_connection_e2e drives the connection topic with a
// matrix of malformed/edge-case payloads to verify the pipeline
// handles them robustly.
//
// Run alongside `./bin/stream`. Watch the pipeline logs while this
// produces. After completion, query the DB to see the final state.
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
	topic       = "connection"
	deviceMAC   = "903cb3b1710d" // formatted as dashed below where needed
	dashedMAC   = "90-3c-b3-b1-71-0d"
	infraID     = 321
	orgID       = 139
	venueID     = 183
	siteVenueID = 183
)

// testCase describes one payload to send + a label for the report.
type testCase struct {
	num   int
	name  string
	json  string
}

// nowMicros returns a payload_epoch suitable for the message.
func nowMicros() int64 { return time.Now().UnixMicro() }

// cases builds the 30-test matrix. Each case has a unique timestamp
// (nowMicros + offset) so we can identify rows in the DB.
func cases() []testCase {
	base := nowMicros()
	ts := func(off int64) int64 { return base + off*1_000_000 } // 1s spacing

	cloudHdr := fmt.Sprintf(`"cloud-header":"{\"shasta-venue\":%d,\"shasta-infra\":%d,\"shasta-org\":%d,\"shasta-site-venue\":%d,\"shasta-infra-category\":1}"`, venueID, infraID, orgID, siteVenueID)
	cloudHdrObj := fmt.Sprintf(`"cloud-header":{"shasta-venue":%d,"shasta-infra":%d,"shasta-org":%d,"shasta-site-venue":%d,"shasta-infra-category":1}`, venueID, infraID, orgID, siteVenueID)

	innerHappy := `"connect_message_payload":{"jsonrpc":"2.0","method":"connect","params":{"serial":"` + deviceMAC + `","firmware":"OpenWrt 23.05 / Shasta-AP-NOS Rel 3.5 build 8","reason":"socket","capabilities":{"compatible":"sonicfi_rap630w-311g","poe-capabilities":{"power-budget":60}},"dhcp-vsi":{"up0v0":{"value":"0xdeadbeef","vendor":"acme"}},"wifi-macaddresses":{"wifi-macaddresses":[{"band":[["2G"]],"bssids":["90:3c:b3:b1:71:0e"]},{"band":[["5G"]],"bssids":["90:3c:b3:b1:71:0f"]}]}}}`

	out := []testCase{
		// ─── 1. happy path infra_join ──────────────────────────────────────────
		{1, "happy_infra_join", fmt.Sprintf(`{"type":"infra_join","infra_group_id":%d,"infra_group_infra":"%s","infra_public_ip":"14.97.152.78:40110","reporter_shard_id":0,%s,%s,"timestamp":%d}`, venueID, dashedMAC, innerHappy, cloudHdr, ts(1))},

		// ─── 2. happy path infra_leave ─────────────────────────────────────────
		{2, "happy_infra_leave", fmt.Sprintf(`{"type":"infra_leave","infra_group_id":%d,"infra_group_infra":"%s","reporter_shard_id":0,%s,"timestamp":%d}`, venueID, dashedMAC, cloudHdr, ts(2))},

		// ─── 3. empty payload (DLQ) ────────────────────────────────────────────
		{3, "empty_payload", ``},

		// ─── 4. invalid JSON (DLQ) ─────────────────────────────────────────────
		{4, "invalid_json", `{not json`},

		// ─── 5. missing type (DLQ) ─────────────────────────────────────────────
		{5, "missing_type", fmt.Sprintf(`{"infra_group_infra":"%s","timestamp":%d}`, dashedMAC, ts(5))},

		// ─── 6. unknown type (DLQ) ─────────────────────────────────────────────
		{6, "unknown_type", fmt.Sprintf(`{"type":"foo","infra_group_infra":"%s","timestamp":%d}`, dashedMAC, ts(6))},

		// ─── 7. missing infra_group_infra (DLQ) ────────────────────────────────
		{7, "missing_mac", fmt.Sprintf(`{"type":"infra_leave","timestamp":%d}`, ts(7))},

		// ─── 8. bad MAC (DLQ) ──────────────────────────────────────────────────
		{8, "bad_mac", fmt.Sprintf(`{"type":"infra_leave","infra_group_infra":"garbage","timestamp":%d}`, ts(8))},

		// ─── 9. missing timestamp (DLQ) ────────────────────────────────────────
		{9, "missing_ts", fmt.Sprintf(`{"type":"infra_leave","infra_group_infra":"%s"}`, dashedMAC)},

		// ─── 10. timestamp as string ──────────────────────────────────────────
		{10, "ts_as_string", fmt.Sprintf(`{"type":"infra_leave","infra_group_infra":"%s","timestamp":"%d"}`, dashedMAC, ts(10))},

		// ─── 11. timestamp float-like (likely DLQ — readEpoch only handles int/string) ─
		{11, "ts_as_float", fmt.Sprintf(`{"type":"infra_leave","infra_group_infra":"%s","timestamp":1.777e15}`, dashedMAC)},

		// ─── 12. cloud-header as nested object ─────────────────────────────────
		{12, "ch_nested_obj", fmt.Sprintf(`{"type":"infra_leave","infra_group_infra":"%s","reporter_shard_id":0,%s,"timestamp":%d}`, dashedMAC, cloudHdrObj, ts(12))},

		// ─── 13. cloud-header as JSON string (already covered by happy path; redundant for clarity) ─
		{13, "ch_json_string", fmt.Sprintf(`{"type":"infra_leave","infra_group_infra":"%s","reporter_shard_id":0,%s,"timestamp":%d}`, dashedMAC, cloudHdr, ts(13))},

		// ─── 14. cloud-header missing entirely ─────────────────────────────────
		{14, "ch_missing", fmt.Sprintf(`{"type":"infra_leave","infra_group_infra":"%s","timestamp":%d}`, dashedMAC, ts(14))},

		// ─── 15. cloud-header malformed JSON string (DLQ) ──────────────────────
		{15, "ch_malformed", fmt.Sprintf(`{"type":"infra_leave","infra_group_infra":"%s","cloud-header":"{not json","timestamp":%d}`, dashedMAC, ts(15))},

		// ─── 16. cloud-header empty string ─────────────────────────────────────
		{16, "ch_empty_string", fmt.Sprintf(`{"type":"infra_leave","infra_group_infra":"%s","cloud-header":"","timestamp":%d}`, dashedMAC, ts(16))},

		// ─── 17. infra_join missing connect_message_payload ────────────────────
		{17, "join_no_inner", fmt.Sprintf(`{"type":"infra_join","infra_group_infra":"%s","infra_public_ip":"14.97.152.78:40110",%s,"timestamp":%d}`, dashedMAC, cloudHdr, ts(17))},

		// ─── 18. infra_join with empty connect_message_payload ─────────────────
		{18, "join_inner_empty", fmt.Sprintf(`{"type":"infra_join","infra_group_infra":"%s","connect_message_payload":"",%s,"timestamp":%d}`, dashedMAC, cloudHdr, ts(18))},

		// ─── 19. infra_join with malformed inner JSON (DLQ) ────────────────────
		{19, "join_inner_malformed", fmt.Sprintf(`{"type":"infra_join","infra_group_infra":"%s","connect_message_payload":"{not json",%s,"timestamp":%d}`, dashedMAC, cloudHdr, ts(19))},

		// ─── 20. infra_join missing params (DLQ) ───────────────────────────────
		{20, "join_no_params", fmt.Sprintf(`{"type":"infra_join","infra_group_infra":"%s","connect_message_payload":{"jsonrpc":"2.0","method":"connect"},%s,"timestamp":%d}`, dashedMAC, cloudHdr, ts(20))},

		// ─── 21. infra_join with empty params ──────────────────────────────────
		{21, "join_empty_params", fmt.Sprintf(`{"type":"infra_join","infra_group_infra":"%s","connect_message_payload":{"params":{}},%s,"timestamp":%d}`, dashedMAC, cloudHdr, ts(21))},

		// ─── 22. infra_join wifi-macaddresses null ─────────────────────────────
		{22, "join_wifi_null", fmt.Sprintf(`{"type":"infra_join","infra_group_infra":"%s","connect_message_payload":{"params":{"serial":"%s","wifi-macaddresses":null}},%s,"timestamp":%d}`, dashedMAC, deviceMAC, cloudHdr, ts(22))},

		// ─── 23. infra_join with empty bssids array ────────────────────────────
		{23, "join_bssids_empty", fmt.Sprintf(`{"type":"infra_join","infra_group_infra":"%s","connect_message_payload":{"params":{"serial":"%s","wifi-macaddresses":{"wifi-macaddresses":[{"band":[["2G"]],"bssids":[]}]}}},%s,"timestamp":%d}`, dashedMAC, deviceMAC, cloudHdr, ts(23))},

		// ─── 24. infra_join with weird band shape (string instead of nested array) ─
		{24, "join_band_string", fmt.Sprintf(`{"type":"infra_join","infra_group_infra":"%s","connect_message_payload":{"params":{"serial":"%s","wifi-macaddresses":{"wifi-macaddresses":[{"band":"5G","bssids":["90:3c:b3:b1:71:0f"]}]}}},%s,"timestamp":%d}`, dashedMAC, deviceMAC, cloudHdr, ts(24))},

		// ─── 25. dhcp_vsi with 0x prefix (verify normalization) ────────────────
		{25, "join_dhcp_0x_prefix", fmt.Sprintf(`{"type":"infra_join","infra_group_infra":"%s","connect_message_payload":{"params":{"serial":"%s","dhcp-vsi":{"up0v0":{"value":"0xCAFEBABE","vendor":"test"}}}},%s,"timestamp":%d}`, dashedMAC, deviceMAC, cloudHdr, ts(25))},

		// ─── 26. infra_join with cert metadata ─────────────────────────────────
		{26, "join_with_cert", fmt.Sprintf(`{"type":"infra_join","infra_group_infra":"%s","connect_message_payload":{"params":{"serial":"%s","firmware":"x"}},"certificate_metadata":{"common_name":"903CB3B1710D","creation_date":"2026-01-16T16:47:10Z"},%s,"timestamp":%d}`, dashedMAC, deviceMAC, cloudHdr, ts(26))},

		// ─── 27. cloud-header empty object after string-decode ─────────────────
		{27, "ch_empty_object", fmt.Sprintf(`{"type":"infra_leave","infra_group_infra":"%s","cloud-header":"{}","timestamp":%d}`, dashedMAC, ts(27))},

		// ─── 28. cloud-header non-numeric ID (DLQ) ─────────────────────────────
		{28, "ch_non_numeric", fmt.Sprintf(`{"type":"infra_leave","infra_group_infra":"%s","cloud-header":"{\"shasta-org\":\"abc\"}","timestamp":%d}`, dashedMAC, ts(28))},

		// ─── 29. Pythonic single-quoted JSON (DLQ) ─────────────────────────────
		{29, "py_single_quotes", `{'type':'infra_leave','infra_group_infra':'` + dashedMAC + `','timestamp':99999}`},

		// ─── 30. final cleanup: leave device disconnected ──────────────────────
		{30, "final_clean_leave", fmt.Sprintf(`{"type":"infra_leave","infra_group_id":%d,"infra_group_infra":"%s","reporter_shard_id":0,%s,"timestamp":%d}`, venueID, dashedMAC, cloudHdr, ts(99))},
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
			fmt.Printf("[%2d] %-25s | %s\n", c.num, c.name, summarize(c.json))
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

	// Drain delivery reports in a goroutine.
	go func() {
		for e := range p.Events() {
			if m, ok := e.(*ck.Message); ok && m.TopicPartition.Error != nil {
				log.Printf("DELIVERY FAIL: %v", m.TopicPartition.Error)
			}
		}
	}()

	startEpoch := time.Now().UTC().Format(time.RFC3339Nano)
	fmt.Printf("test run started at %s\n\n", startEpoch)

	t := topic
	for _, c := range tcs {
		err := p.Produce(&ck.Message{
			TopicPartition: ck.TopicPartition{Topic: &t, Partition: ck.PartitionAny},
			Key:            []byte(deviceMAC),
			Value:          []byte(c.json),
		}, nil)
		if err != nil {
			fmt.Printf("[%2d] %-25s | PRODUCE ERROR: %v\n", c.num, c.name, err)
		} else {
			fmt.Printf("[%2d] %-25s | sent (%d bytes)\n", c.num, c.name, len(c.json))
		}
		time.Sleep(*delay)
	}

	// Flush before exit.
	remaining := p.Flush(5000)
	fmt.Printf("\nflush done; %d messages still in queue\n", remaining)
	fmt.Fprintf(os.Stdout, "\ntest_start_epoch: %s\n", startEpoch)
}

// summarize trims long JSON for the dry-run table.
func summarize(s string) string {
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) > 80 {
		return s[:77] + "..."
	}
	return s
}
