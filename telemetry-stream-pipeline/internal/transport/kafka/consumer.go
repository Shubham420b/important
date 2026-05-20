package kafka

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	ck "github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/logging"
)

// ConsumerConfig is the subset of internal/config.Kafka the consumer
// actually reads. Passed flat so the transport package doesn't import
// the config package.
type ConsumerConfig struct {
	Brokers                string
	GroupID                string
	ClientID               string
	Topics                 []string
	AutoOffsetReset        string
	SessionTimeout         time.Duration
	HeartbeatInterval      time.Duration
	MaxPollInterval        time.Duration
	FetchMinBytes          int
	MaxPartitionFetchBytes int
	// SecurityProtocol: "SSL" | "PLAINTEXT" | "SASL_SSL". Empty defaults
	// to PLAINTEXT.
	SecurityProtocol string
}

// Consumer wraps *ck.Consumer with cooperative-sticky assignment and
// manual offset commits. It does not run any goroutines on its own —
// the worker pool drives Poll. That keeps lifecycle simple and
// shutdown deterministic.
type Consumer struct {
	c        *ck.Consumer
	topics   []string
	clientID string

	closeOnce sync.Once
}

// NewConsumer builds and subscribes the consumer. The actual Poll
// loop is owned by the worker pool; this constructor only validates
// config and binds to the subscribed topics.
func NewConsumer(cfg ConsumerConfig) (*Consumer, error) {
	if cfg.Brokers == "" {
		return nil, errors.New("kafka: brokers required")
	}
	if cfg.GroupID == "" {
		return nil, errors.New("kafka: group id required")
	}
	if len(cfg.Topics) == 0 {
		return nil, errors.New("kafka: at least one topic required")
	}
	if cfg.AutoOffsetReset == "" {
		cfg.AutoOffsetReset = "latest"
	}
	if cfg.SecurityProtocol == "" {
		cfg.SecurityProtocol = "PLAINTEXT"
	}

	cm := &ck.ConfigMap{
		"bootstrap.servers":          cfg.Brokers,
		"group.id":                   cfg.GroupID,
		"client.id":                  cfg.ClientID,
		"enable.auto.commit":         false,
		"auto.offset.reset":          cfg.AutoOffsetReset,
		"partition.assignment.strategy": "cooperative-sticky",
		"session.timeout.ms":         int(cfg.SessionTimeout / time.Millisecond),
		"heartbeat.interval.ms":      int(cfg.HeartbeatInterval / time.Millisecond),
		"max.poll.interval.ms":       int(cfg.MaxPollInterval / time.Millisecond),
		"fetch.min.bytes":            cfg.FetchMinBytes,
		"max.partition.fetch.bytes":  cfg.MaxPartitionFetchBytes,
		"security.protocol":          cfg.SecurityProtocol,
		// Cooperative-sticky requires this to be off.
		"go.application.rebalance.enable": true,
	}

	c, err := ck.NewConsumer(cm)
	if err != nil {
		return nil, fmt.Errorf("kafka: build consumer: %w", err)
	}
	wrapped := &Consumer{
		c:        c,
		topics:   append([]string(nil), cfg.Topics...),
		clientID: cfg.ClientID,
	}
	// Register a rebalance callback so partition assignment /
	// revocation is logged reliably. Without a callback, librdkafka
	// auto-handles cooperative-sticky assignments internally and the
	// AssignedPartitions event never surfaces in Poll() — even with
	// go.application.rebalance.enable=true.
	if err := c.SubscribeTopics(cfg.Topics, wrapped.onRebalance); err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("kafka: subscribe %s: %w", strings.Join(cfg.Topics, ","), err)
	}
	return wrapped, nil
}

// onRebalance fires from librdkafka's rebalance protocol on every
// partition assignment / revocation. Logs the new ownership and
// performs the cooperative-incremental Assign/Unassign so the
// consumer's owned-partition set stays in sync with the broker.
func (c *Consumer) onRebalance(consumer *ck.Consumer, event ck.Event) error {
	switch e := event.(type) {
	case ck.AssignedPartitions:
		if err := consumer.IncrementalAssign(e.Partitions); err != nil {
			return fmt.Errorf("kafka: incremental assign: %w", err)
		}
		logging.Default().Info("kafka consumer partitions assigned",
			"client_id", c.clientID,
			"partitions", formatPartitions(e.Partitions),
			"count", len(e.Partitions),
		)
	case ck.RevokedPartitions:
		if err := consumer.IncrementalUnassign(e.Partitions); err != nil {
			return fmt.Errorf("kafka: incremental unassign: %w", err)
		}
		logging.Default().Info("kafka consumer partitions revoked",
			"client_id", c.clientID,
			"partitions", formatPartitions(e.Partitions),
			"count", len(e.Partitions),
		)
	}
	return nil
}

// Poll reads the next event with the given timeout. Returns nil when
// the timeout elapses, when a non-message event (rebalance, error)
// arrives, or when ctx is canceled. Errors that aren't fatal are
// surfaced via err so the caller can record metrics.
//
// Cooperative-sticky rebalance events (AssignedPartitions /
// RevokedPartitions) are handled by invoking Assign/Unassign on the
// underlying consumer here; the caller doesn't need to know.
func (c *Consumer) Poll(ctx context.Context, timeout time.Duration) (*Message, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ev := c.c.Poll(int(timeout / time.Millisecond))
	if ev == nil {
		return nil, nil
	}
	switch e := ev.(type) {
	case *ck.Message:
		return fromCK(e), nil
	case ck.Error:
		// Log Kafka errors so a connection / group-coordinator failure
		// is visible.
		logging.Default().Warn("kafka poll error",
			"client_id", c.clientID,
			"err", e.Error(),
			"code", e.Code(),
		)
		return nil, fmt.Errorf("kafka: %w", e)
	default:
		// Rebalance events (AssignedPartitions / RevokedPartitions)
		// are delivered via the rebalance callback registered with
		// SubscribeTopics, not through Poll's return value. Anything
		// else (PartitionEOF, etc.) is silently ignored.
		return nil, nil
	}
}

// Commit synchronously commits the offset for a single processed
// message. Returns nil on success. The pipeline calls this after a
// handler returns nil for a given message.
func (c *Consumer) Commit(m *Message) error {
	if m == nil {
		return errors.New("kafka: nil message")
	}
	tp := ck.TopicPartition{
		Topic:     &m.Topic,
		Partition: m.Partition,
		// Kafka semantics: commit offset = next-to-read = current+1.
		Offset: ck.Offset(m.Offset + 1),
	}
	_, err := c.c.CommitOffsets([]ck.TopicPartition{tp})
	return err
}

// CommitOffsets commits a batch of TopicPartition records. Used by
// the worker's per-partition committer when multiple messages have
// completed in order and we want to coalesce commit syscalls.
func (c *Consumer) CommitOffsets(offsets []OffsetCommit) error {
	if len(offsets) == 0 {
		return nil
	}
	tps := make([]ck.TopicPartition, 0, len(offsets))
	for i := range offsets {
		topic := offsets[i].Topic
		tps = append(tps, ck.TopicPartition{
			Topic:     &topic,
			Partition: offsets[i].Partition,
			Offset:    ck.Offset(offsets[i].Offset + 1),
		})
	}
	_, err := c.c.CommitOffsets(tps)
	return err
}

// OffsetCommit is the minimal record needed to commit an offset.
// Defined here (not in worker) so the worker package depends on
// transport, not the other way around.
type OffsetCommit struct {
	Topic     string
	Partition int32
	Offset    int64
}

// Topics returns the subscribed topic list (defensive copy).
func (c *Consumer) Topics() []string {
	out := make([]string, len(c.topics))
	copy(out, c.topics)
	return out
}

// Close stops the consumer and releases the assignment. Safe to call
// multiple times.
func (c *Consumer) Close() error {
	var err error
	c.closeOnce.Do(func() {
		err = c.c.Close()
	})
	return err
}

// Underlying exposes the librdkafka consumer for callers needing
// pause/resume/seek operations not yet wrapped here. Use sparingly.
func (c *Consumer) Underlying() *ck.Consumer { return c.c }

// formatPartitions renders a slice of TopicPartition as a comma-
// separated "topic:partition" list, sorted for deterministic log
// output across rebalances. Used by the assignment/revocation logger
// so each pod's log line shows the full set of partitions it owns.
func formatPartitions(parts []ck.TopicPartition) string {
	if len(parts) == 0 {
		return ""
	}
	pairs := make([]string, 0, len(parts))
	for _, p := range parts {
		topic := ""
		if p.Topic != nil {
			topic = *p.Topic
		}
		pairs = append(pairs, fmt.Sprintf("%s:%d", topic, p.Partition))
	}
	sort.Strings(pairs)
	return strings.Join(pairs, ",")
}
