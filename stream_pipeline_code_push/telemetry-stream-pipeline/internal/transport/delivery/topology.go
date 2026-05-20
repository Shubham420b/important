package delivery

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	gojson "github.com/goccy/go-json"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
)

// TopologyCNCDelivery publishes topomap_generate requests to the CGW
// CNC topic.
//
// The Kafka message key is the infra_group_id. The downstream CNC
// orchestrator uses this to fan the regenerate work back out to the
// correct CGW shard.
type TopologyCNCDelivery struct {
	producer *kafka.Producer
	topic    string
}

// NewTopologyCNCDelivery validates and constructs.
func NewTopologyCNCDelivery(producer *kafka.Producer, topic string) (*TopologyCNCDelivery, error) {
	if producer == nil {
		return nil, errors.New("delivery: producer required")
	}
	if topic == "" {
		return nil, errors.New("delivery: CGW_CNC_TOPIC required")
	}
	return &TopologyCNCDelivery{producer: producer, topic: topic}, nil
}

// TopomapGenerateRequest is the delivery-layer DTO for a CNC
// topomap-generate publish. The topology domain defines its own type
// and the topology delivery wires the two together via a small
// adapter at construction time (see app/wire.go). Defining the DTO
// here breaks an import cycle that would otherwise form between
// transport/delivery → domain/topology → domain/events → transport/delivery.
type TopomapGenerateRequest struct {
	InfraGroupID int64
	UUID         string

	// HasConsumerMetadata = true ONLY for the gap-detection trigger.
	// The shard-startup follow-up omits this block.
	HasConsumerMetadata bool
	SenderPartition     int32
	SenderID            string
}

// PublishTopomapGenerate implements topology.CNCPublisher.
func (d *TopologyCNCDelivery) PublishTopomapGenerate(ctx context.Context, p TopomapGenerateRequest) error {
	body, err := encodeTopomapGenerate(p)
	if err != nil {
		return fmt.Errorf("delivery: encode topomap-generate: %w", err)
	}
	return d.producer.ProduceSync(ctx, &kafka.Message{
		Topic: d.topic,
		Key:   []byte(strconv.FormatInt(p.InfraGroupID, 10)),
		Value: body,
	})
}

// encodeTopomapGenerate renders the CNC payload. The
// `consumer_metadata` block is present ONLY for the gap-detection
// trigger; the shard-startup follow-up omits it.
func encodeTopomapGenerate(p TopomapGenerateRequest) ([]byte, error) {
	out := map[string]any{
		"type":           "infrastructure_group_topomap_generate",
		"infra_group_id": p.InfraGroupID,
		"uuid":           p.UUID,
	}
	if p.HasConsumerMetadata {
		out["consumer_metadata"] = map[string]any{
			"sender_partition": p.SenderPartition,
			"sender_id":        p.SenderID,
		}
	}
	return gojson.Marshal(out)
}
