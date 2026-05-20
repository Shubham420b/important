package redis

import (
	"context"
	"fmt"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/health"
)

// Probe returns a health.Probe for the client.
func (c *Client) Probe() health.Probe {
	return health.ProbeFunc{
		N: "redis",
		F: func(ctx context.Context) error {
			if c == nil || c.Client == nil {
				return fmt.Errorf("redis: client not initialized")
			}
			return c.Ping(ctx).Err()
		},
	}
}
