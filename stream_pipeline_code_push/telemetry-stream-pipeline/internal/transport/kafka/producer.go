package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	ck "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// ProducerConfig configures the producer. Idempotence is on by default
// because every flow at scale will eventually retry a produce — we'd
// rather accept a small throughput hit than risk dupes downstream.
type ProducerConfig struct {
	Brokers          string
	ClientID         string
	Acks             string // "all" recommended.
	Compression      string // "lz4" | "zstd" | "snappy" | "gzip" | "none"
	LingerMs         int
	SecurityProtocol string
	// FlushTimeout bounds Close() drain.
	FlushTimeout time.Duration
}

// Producer is a thin wrapper around *ck.Producer. ProduceSync is the
// default API; ProduceAsync exists for hot paths that can tolerate a
// later delivery report.
type Producer struct {
	p            *ck.Producer
	flushTimeout time.Duration
	closeOnce    sync.Once
}

// NewProducer constructs and returns the producer. Delivery reports
// are processed via the Events channel so async produce gets feedback.
func NewProducer(cfg ProducerConfig) (*Producer, error) {
	if cfg.Brokers == "" {
		return nil, errors.New("kafka: brokers required")
	}
	if cfg.Acks == "" {
		cfg.Acks = "all"
	}
	if cfg.Compression == "" {
		cfg.Compression = "none"
	}
	if cfg.SecurityProtocol == "" {
		cfg.SecurityProtocol = "PLAINTEXT"
	}
	if cfg.FlushTimeout <= 0 {
		cfg.FlushTimeout = 10 * time.Second
	}

	cm := &ck.ConfigMap{
		"bootstrap.servers":  cfg.Brokers,
		"client.id":          cfg.ClientID,
		"acks":               cfg.Acks,
		"compression.type":   cfg.Compression,
		"linger.ms":          cfg.LingerMs,
		"enable.idempotence": true,
		"security.protocol":  cfg.SecurityProtocol,
	}
	p, err := ck.NewProducer(cm)
	if err != nil {
		return nil, fmt.Errorf("kafka: build producer: %w", err)
	}
	return &Producer{p: p, flushTimeout: cfg.FlushTimeout}, nil
}

// ProduceSync sends one message and blocks until the broker
// acknowledges (or ctx is canceled). The acknowledgment is delivered
// via a per-call channel attached to the message's Opaque field.
func (p *Producer) ProduceSync(ctx context.Context, m *Message) error {
	if m == nil {
		return errors.New("kafka: nil message")
	}
	report := make(chan ck.Event, 1)
	topic := m.Topic
	cm := &ck.Message{
		TopicPartition: ck.TopicPartition{Topic: &topic, Partition: ck.PartitionAny},
		Key:            m.Key,
		Value:          m.Value,
		Headers:        toCKHeaders(m.Headers),
	}
	if err := p.p.Produce(cm, report); err != nil {
		return fmt.Errorf("kafka: produce %s: %w", m.Topic, err)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case ev := <-report:
		dm, ok := ev.(*ck.Message)
		if !ok {
			return fmt.Errorf("kafka: unexpected delivery event %T", ev)
		}
		if dm.TopicPartition.Error != nil {
			return fmt.Errorf("kafka: deliver %s: %w", m.Topic, dm.TopicPartition.Error)
		}
		return nil
	}
}

// ProduceAsync enqueues the message and returns immediately. Delivery
// reports flow through the Events channel; the caller can drain them
// for accounting via Events().
func (p *Producer) ProduceAsync(m *Message) error {
	if m == nil {
		return errors.New("kafka: nil message")
	}
	topic := m.Topic
	cm := &ck.Message{
		TopicPartition: ck.TopicPartition{Topic: &topic, Partition: ck.PartitionAny},
		Key:            m.Key,
		Value:          m.Value,
		Headers:        toCKHeaders(m.Headers),
	}
	return p.p.Produce(cm, nil)
}

// Events returns the underlying delivery-report channel so callers
// can run a goroutine accounting failures into metrics.
func (p *Producer) Events() chan ck.Event { return p.p.Events() }

// Flush blocks until in-flight messages drain or the timeout elapses.
// Returns the number of messages still queued.
func (p *Producer) Flush(timeout time.Duration) int {
	if timeout <= 0 {
		timeout = p.flushTimeout
	}
	return p.p.Flush(int(timeout / time.Millisecond))
}

// Close drains and closes the producer. Safe to call multiple times.
func (p *Producer) Close() {
	p.closeOnce.Do(func() {
		_ = p.p.Flush(int(p.flushTimeout / time.Millisecond))
		p.p.Close()
	})
}
