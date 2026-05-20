package db

import (
	"context"
	"fmt"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/health"
)

// Probe returns a health.Probe for the pool. Wired into the readiness
// registry by the app DI layer.
func (p *Pool) Probe() health.Probe {
	return health.ProbeFunc{
		N: "postgres",
		F: func(ctx context.Context) error {
			if p == nil || p.Pool == nil {
				return fmt.Errorf("postgres: pool not initialized")
			}
			return p.Ping(ctx)
		},
	}
}
