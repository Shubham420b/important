// Command test_panic_inject sends three messages to the connection
// topic to validate panic-recovery behavior:
//
//  1. A normal infra_join — must succeed.
//  2. An infra_join with reason="_test_panic_DO_NOT_USE" — triggers
//     the panic injection in connection.Service.Process.
//  3. Another normal infra_join — proves the pod survived (#2) and
//     can still process subsequent messages.
//
// Run after `./bin/stream` is up and partitions are assigned.
//
// Dev-only utility; do not ship.
package main

import (
	"flag"
	"fmt"
	"log"
	"time"

	ck "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

const (
	topic     = "connection"
	deviceMAC = "903cb3b1710d"
	dashedMAC = "90-3c-b3-b1-71-0d"
	venueID   = 183
	infraID   = 321
	orgID     = 139
	siteID    = 183
)

func payload(label, reason string, ts int64) string {
	cloudHdr := fmt.Sprintf(`"cloud-header":"{\"shasta-venue\":%d,\"shasta-infra\":%d,\"shasta-org\":%d,\"shasta-site-venue\":%d,\"shasta-infra-category\":1}"`, venueID, infraID, orgID, siteID)
	return fmt.Sprintf(`{"type":"infra_join","infra_group_id":%d,"infra_group_infra":"%s","infra_public_ip":"14.97.152.78:40110","reporter_shard_id":0,"connect_message_payload":{"jsonrpc":"2.0","method":"connect","params":{"serial":"%s","firmware":"OpenWrt 23.05 / panic-test %s","reason":"%s","capabilities":{"compatible":"sonicfi_rap630w-311g","poe-capabilities":{"power-budget":60}}}},%s,"timestamp":%d}`,
		venueID, dashedMAC, deviceMAC, label, reason, cloudHdr, ts)
}

func main() {
	broker := flag.String("broker", "localhost:9092", "kafka bootstrap server")
	delay := flag.Duration("delay", 10*time.Second, "delay between messages (long enough to clear cross-region DB writes)")
	flag.Parse()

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

	base := time.Now().UnixMicro()
	t := topic
	cases := []struct {
		num    int
		label  string
		reason string
	}{
		{1, "before_panic", "socket"},
		{2, "panic_inject", "_test_panic_DO_NOT_USE"},
		{3, "after_panic", "socket"},
	}
	for _, c := range cases {
		body := payload(c.label, c.reason, base+int64(c.num)*1_000_000)
		if err := p.Produce(&ck.Message{
			TopicPartition: ck.TopicPartition{Topic: &t, Partition: ck.PartitionAny},
			Key:            []byte(deviceMAC),
			Value:          []byte(body),
		}, nil); err != nil {
			fmt.Printf("[%d] %-15s | PRODUCE ERROR: %v\n", c.num, c.label, err)
		} else {
			fmt.Printf("[%d] %-15s | sent (%d bytes, reason=%s)\n", c.num, c.label, len(body), c.reason)
		}
		time.Sleep(*delay)
	}
	remaining := p.Flush(5000)
	fmt.Printf("\nflush done; %d messages still in queue\n", remaining)
	fmt.Println("\nverification:")
	fmt.Println("  - if pod is alive AND log shows '[3] after_panic' processed → panic recovery works")
	fmt.Println("  - if pod crashed before #3 → recovery missing or broken")
}
