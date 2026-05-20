package kafka

import (
	"context"
	"errors"
	"sync"
	"time"

	ck "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// PartitionLag captures the per-partition lag value at observation time.
type PartitionLag struct {
	Topic     string
	Partition int32
	Committed int64
	HighWater int64
	Lag       int64
}

// LagSampler periodically queries committed offsets and high-water
// marks for the consumer's currently-assigned partitions. The reported
// values are pushed into a callback so the metrics package can record
// them as gauges. Callers wire it into the worker pool's lifecycle.
type LagSampler struct {
	consumer *Consumer
	interval time.Duration
	emit     func([]PartitionLag)

	stopOnce sync.Once
	stopped  chan struct{}
}

// NewLagSampler constructs a sampler. interval must be > 0; emit may
// be nil (samples are computed but discarded — useful in tests).
func NewLagSampler(c *Consumer, interval time.Duration, emit func([]PartitionLag)) (*LagSampler, error) {
	if c == nil {
		return nil, errors.New("kafka: nil consumer")
	}
	if interval <= 0 {
		interval = 5 * time.Second
	}
	return &LagSampler{
		consumer: c,
		interval: interval,
		emit:     emit,
		stopped:  make(chan struct{}),
	}, nil
}

// Run blocks, sampling on the interval, until ctx is canceled or Stop
// is called. Errors during a single sample are swallowed (logged by
// caller via emit if desired) so a transient broker glitch doesn't
// take the sampler down.
func (s *LagSampler) Run(ctx context.Context) {
	t := time.NewTicker(s.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stopped:
			return
		case <-t.C:
			samples, _ := s.sample()
			if s.emit != nil {
				s.emit(samples)
			}
		}
	}
}

// Stop signals Run to exit. Safe to call multiple times.
func (s *LagSampler) Stop() {
	s.stopOnce.Do(func() { close(s.stopped) })
}

func (s *LagSampler) sample() ([]PartitionLag, error) {
	assignment, err := s.consumer.Underlying().Assignment()
	if err != nil {
		return nil, err
	}
	if len(assignment) == 0 {
		return nil, nil
	}
	committed, err := s.consumer.Underlying().Committed(assignment, 5000)
	if err != nil {
		return nil, err
	}
	out := make([]PartitionLag, 0, len(committed))
	for _, tp := range committed {
		topic := ""
		if tp.Topic != nil {
			topic = *tp.Topic
		}
		low, high, err := s.consumer.Underlying().QueryWatermarkOffsets(topic, tp.Partition, 5000)
		_ = low
		if err != nil {
			continue
		}
		c := int64(tp.Offset)
		// When no commits exist yet librdkafka returns OffsetInvalid (-1001).
		if tp.Offset == ck.OffsetInvalid {
			c = 0
		}
		lag := high - c
		if lag < 0 {
			lag = 0
		}
		out = append(out, PartitionLag{
			Topic:     topic,
			Partition: tp.Partition,
			Committed: c,
			HighWater: high,
			Lag:       lag,
		})
	}
	return out, nil
}
