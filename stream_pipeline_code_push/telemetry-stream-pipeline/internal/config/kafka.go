package config

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// Kafka holds all Kafka-related configuration. Topic names match the
// CGW topic set used in production.
type Kafka struct {
	// Type is "msk" or "plaintext". When "msk", brokers are looked up
	// from the MSK cluster ARN at startup (see infra/aws/msk.go).
	Type string

	// Brokers is the comma-separated bootstrap server list. Either set
	// directly via KAFKA_CLUSTER_URL or resolved from MSK_CLUSTER_ARN.
	Brokers string

	// MSKClusterARN and Region are only used when Type == "msk".
	MSKClusterARN string
	Region        string

	// GroupID is the consumer group identifier.
	GroupID string

	// ClientID for both consumer and producer.
	ClientID string

	// Inbound topics — consumed by this service.
	StateTopic        string // KAFKA_STATE_TOPIC
	ConnectionTopic   string // KAFKA_CONNECTION_TOPIC
	APEventsTopic     string // KAFKA_AP_EVENTS_TOPIC (CGW: "infra_realtime")
	CloudEventsTopic  string // KAFKA_CLOUD_EVENTS_TOPIC
	ClientEventsTopic string // KAFKA_CLIENT_EVENTS_TOPIC ("topology")
	CNCResTopic       string // KAFKA_CNC_RES_TOPIC ("cnc_res") — full topomap snapshots from CGW

	// Outbound topics — produced to by this service.
	InfraPayloadTopic    string // INFRA_PAYLOAD_TOPIC
	InfraPayloadCategory string // INFRA_PAYLOAD_CATEGORY
	WebhookTopic         string // WEBHOOK_TOPIC (default: cloud_webhooks_queue)
	CGWConnectionTopic   string // CGW_CONNECTION_TOPIC (default: connection)
	CGWTopologyTopic     string // CGW_TOPOLOGY_TOPIC (default: topology)
	CGWCNCTopic          string // CGW_CNC_TOPIC (default: cnc)
	DLQTopic             string // DLQ_TOPIC (default: <group>.dlq)

	// Consumer tuning.
	MaxPollInterval        time.Duration
	SessionTimeout         time.Duration
	HeartbeatInterval      time.Duration
	FetchMinBytes          int
	MaxPartitionFetchBytes int
	AutoOffsetReset        string

	// Producer tuning.
	ProducerLingerMs   int
	ProducerAcks       string
	ProducerCompression string
}

// loadKafka reads KAFKA_* env vars. Missing required vars produce errors
// aggregated by the caller; we fail fast on bad parses.
func loadKafka() (Kafka, error) {
	var k Kafka
	var errs []error

	t, err := requireString("KAFKA_TYPE")
	if err != nil {
		errs = append(errs, err)
	} else {
		k.Type = strings.ToLower(t)
	}

	groupID, err := requireString("KAFKA_GROUP_ID")
	if err != nil {
		errs = append(errs, err)
	}
	k.GroupID = groupID
	k.ClientID = optionalString("KAFKA_CLIENT_ID", "telemetry-pipeline")

	switch k.Type {
	case "msk":
		arn, err := requireString("MSK_CLUSTER_ARN")
		if err != nil {
			errs = append(errs, err)
		}
		region, err := requireString("REGION")
		if err != nil {
			errs = append(errs, err)
		}
		k.MSKClusterARN = arn
		k.Region = region
		// Brokers resolved at app start by infra/aws/msk.go.
	case "plaintext", "":
		brokers, err := requireString("KAFKA_CLUSTER_URL")
		if err != nil {
			errs = append(errs, err)
		}
		k.Brokers = brokers
		if k.Type == "" {
			k.Type = "plaintext"
		}
	default:
		errs = append(errs, fmt.Errorf("KAFKA_TYPE=%q: must be 'msk' or 'plaintext'", k.Type))
	}

	// Topic names (CGW set is authoritative — Controller mode is out of scope).
	k.StateTopic = optionalString("KAFKA_STATE_TOPIC", "state")
	k.ConnectionTopic = optionalString("KAFKA_CONNECTION_TOPIC", "connection")
	k.APEventsTopic = optionalString("KAFKA_AP_EVENTS_TOPIC", "infra_realtime")
	k.CloudEventsTopic = optionalString("KAFKA_CLOUD_EVENTS_TOPIC", "cloud_event_queue")
	k.ClientEventsTopic = optionalString("KAFKA_CLIENT_EVENTS_TOPIC", "topology")
	k.CNCResTopic = optionalString("KAFKA_CNC_RES_TOPIC", "cnc_res")

	k.InfraPayloadTopic = optionalString("INFRA_PAYLOAD_TOPIC", "")
	k.InfraPayloadCategory = optionalString("INFRA_PAYLOAD_CATEGORY", "")
	k.WebhookTopic = optionalString("WEBHOOK_TOPIC", "cloud_webhooks_queue")
	k.CGWConnectionTopic = optionalString("CGW_CONNECTION_TOPIC", "connection")
	k.CGWTopologyTopic = optionalString("CGW_TOPOLOGY_TOPIC", "topology")
	k.CGWCNCTopic = optionalString("CGW_CNC_TOPIC", "cnc")
	k.DLQTopic = optionalString("KAFKA_DLQ_TOPIC", k.GroupID+".dlq")

	// Tuning.
	if v, err := optionalDuration("KAFKA_MAX_POLL_INTERVAL", 300*time.Second); err != nil {
		errs = append(errs, err)
	} else {
		k.MaxPollInterval = v
	}
	if v, err := optionalDuration("KAFKA_SESSION_TIMEOUT", 45*time.Second); err != nil {
		errs = append(errs, err)
	} else {
		k.SessionTimeout = v
	}
	if v, err := optionalDuration("KAFKA_HEARTBEAT_INTERVAL", 3*time.Second); err != nil {
		errs = append(errs, err)
	} else {
		k.HeartbeatInterval = v
	}
	if v, err := optionalInt("KAFKA_FETCH_MIN_BYTES", 51200); err != nil {
		errs = append(errs, err)
	} else {
		k.FetchMinBytes = v
	}
	if v, err := optionalInt("KAFKA_MAX_PARTITION_FETCH_BYTES", 20971520); err != nil {
		errs = append(errs, err)
	} else {
		k.MaxPartitionFetchBytes = v
	}
	k.AutoOffsetReset = optionalString("KAFKA_AUTO_OFFSET_RESET", "latest")

	if v, err := optionalInt("KAFKA_PRODUCER_LINGER_MS", 5); err != nil {
		errs = append(errs, err)
	} else {
		k.ProducerLingerMs = v
	}
	k.ProducerAcks = optionalString("KAFKA_PRODUCER_ACKS", "all")
	k.ProducerCompression = optionalString("KAFKA_PRODUCER_COMPRESSION", "none")

	return k, errors.Join(errs...)
}

// Validate enforces invariants that loadKafka does not catch directly.
func (k Kafka) Validate() error {
	var errs []error
	if k.GroupID == "" {
		errs = append(errs, errors.New("kafka: GroupID is required"))
	}
	if k.Type == "plaintext" && k.Brokers == "" {
		errs = append(errs, errors.New("kafka: KAFKA_CLUSTER_URL required for plaintext mode"))
	}
	if k.Type == "msk" && (k.MSKClusterARN == "" || k.Region == "") {
		errs = append(errs, errors.New("kafka: MSK_CLUSTER_ARN and REGION required for msk mode"))
	}
	if k.MaxPollInterval <= k.SessionTimeout {
		errs = append(errs, fmt.Errorf("kafka: max.poll.interval (%s) must exceed session.timeout (%s)",
			k.MaxPollInterval, k.SessionTimeout))
	}
	return errors.Join(errs...)
}
