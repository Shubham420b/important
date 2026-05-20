package kafka

import (
	"context"
	"errors"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/health"
)

// ProbeConsumer returns a probe that reports unready when the
// consumer has no broker connection.
func (c *Consumer) Probe() health.Probe {
	return health.ProbeFunc{
		N: "kafka.consumer",
		F: func(ctx context.Context) error {
			if c == nil || c.c == nil {
				return errors.New("kafka.consumer: not initialized")
			}
			// GetMetadata with a short timeout exercises the broker conn.
			_, err := c.c.GetMetadata(nil, false, 1500)
			return err
		},
	}
}

// ProbeProducer returns a probe that reports unready when the producer
// has no broker connection.
func (p *Producer) Probe() health.Probe {
	return health.ProbeFunc{
		N: "kafka.producer",
		F: func(ctx context.Context) error {
			if p == nil || p.p == nil {
				return errors.New("kafka.producer: not initialized")
			}
			_, err := p.p.GetMetadata(nil, false, 1500)
			return err
		},
	}
}
