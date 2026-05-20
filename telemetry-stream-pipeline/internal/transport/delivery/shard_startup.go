package delivery

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	gojson "github.com/goccy/go-json"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shard_startup"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
)

// ShardStartupDelivery implements shard_startup.Publisher. It owns
// the three outbound topics the stale dispatcher uses:
//
//	- connection (CGW_CONNECTION_TOPIC) for stale infra_leaves
//	- topology   (CGW_TOPOLOGY_TOPIC)   for stale client_leaves
//	- cnc        (CGW_CNC_TOPIC)        for the follow-up topomap-generate
type ShardStartupDelivery struct {
	producer        *kafka.Producer
	connectionTopic string
	topologyTopic   string
	cncTopic        string
}

// NewShardStartupDelivery validates and constructs.
func NewShardStartupDelivery(producer *kafka.Producer, connectionTopic, topologyTopic, cncTopic string) (*ShardStartupDelivery, error) {
	if producer == nil {
		return nil, errors.New("delivery: producer required")
	}
	if connectionTopic == "" || topologyTopic == "" || cncTopic == "" {
		return nil, errors.New("delivery: all 3 topic names required for shard startup")
	}
	return &ShardStartupDelivery{
		producer:        producer,
		connectionTopic: connectionTopic,
		topologyTopic:   topologyTopic,
		cncTopic:        cncTopic,
	}, nil
}

// PublishStaleInfraLeave implements shard_startup.Publisher.
func (d *ShardStartupDelivery) PublishStaleInfraLeave(ctx context.Context, p shard_startup.StaleInfraLeave) error {
	// Cloud-header is JSON-encoded as a STRING.
	body, err := gojson.Marshal(map[string]any{
		"type":              "infra_leave",
		"infra_group_id":    p.InfraGroupID,
		"infra_group_infra": p.InfraGroupInfra,
		"reporter_shard_id": 0,
		"cloud-header":      string(p.CloudHeaderJSON),
		"timestamp":         p.Timestamp,
		"source":            p.Source,
	})
	if err != nil {
		return fmt.Errorf("delivery: encode stale infra leave: %w", err)
	}
	return d.producer.ProduceSync(ctx, &kafka.Message{
		Topic: d.connectionTopic,
		Key:   []byte(strconv.FormatInt(p.InfraGroupID, 10)),
		Value: body,
	})
}

// PublishStaleClientLeave implements shard_startup.Publisher.
func (d *ShardStartupDelivery) PublishStaleClientLeave(ctx context.Context, p shard_startup.StaleClientLeave) error {
	body, err := gojson.Marshal(map[string]any{
		"type":              "client_leave",
		"reporter_shard_id": 0,
		"infra_group_id":    p.InfraGroupID,
		"infra_group_infra": p.InfraGroupInfra,
		"client":            p.Client,
		"connection_type":   p.ConnectionType,
		"port_params":       p.PortParams,
		"aaa_data":          nil,
		"cloud-header":      string(p.CloudHeaderJSON),
		"sequence_number":   0,
		"timestamp":         p.Timestamp,
		"source":            p.Source,
	})
	if err != nil {
		return fmt.Errorf("delivery: encode stale client leave: %w", err)
	}
	return d.producer.ProduceSync(ctx, &kafka.Message{
		Topic: d.topologyTopic,
		Key:   []byte(strconv.FormatInt(p.InfraGroupID, 10)),
		Value: body,
	})
}

// PublishTopomapGenerate implements shard_startup.Publisher. Note
// this variant OMITS the consumer_metadata block — different from
// the topology gap-detection trigger which includes it.
func (d *ShardStartupDelivery) PublishTopomapGenerate(ctx context.Context, infraGroupID int64, uuid string) error {
	body, err := gojson.Marshal(map[string]any{
		"type":           "infrastructure_group_topomap_generate",
		"infra_group_id": infraGroupID,
		"uuid":           uuid,
	})
	if err != nil {
		return fmt.Errorf("delivery: encode topomap generate: %w", err)
	}
	return d.producer.ProduceSync(ctx, &kafka.Message{
		Topic: d.cncTopic,
		Key:   []byte(strconv.FormatInt(infraGroupID, 10)),
		Value: body,
	})
}
