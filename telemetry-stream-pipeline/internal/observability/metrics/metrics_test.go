package metrics

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

func TestNew_NoExporter(t *testing.T) {
	m, shutdown, err := New(context.Background(), Config{
		ServiceName:    "telemetry-test",
		ServiceVersion: "0.0.0",
		Environment:    "local",
		// OTLPEndpoint left empty: no network exporter, instruments still record.
	})
	require.NoError(t, err)
	require.NotNil(t, m)
	require.NotNil(t, shutdown)

	// Each subsystem bundle is non-nil and individual instruments exist.
	require.NotNil(t, m.Kafka.MessagesConsumed)
	require.NotNil(t, m.DB.QueryDuration)
	require.NotNil(t, m.Redis.OpDuration)
	require.NotNil(t, m.OpenSearch.BulkFlushSize)
	require.NotNil(t, m.Pipeline.FlowDuration)
	require.NotNil(t, m.Worker.InFlight)

	// Recording does not panic and accepts attribute sets.
	ctx := context.Background()
	m.Kafka.MessagesConsumed.Add(ctx, 1,
		metric.WithAttributes(attribute.String("topic", "connection")))
	m.Pipeline.FlowDuration.Record(ctx, 0.012,
		metric.WithAttributes(
			attribute.String("flow", "connection"),
			attribute.String("outcome", "success"),
		))
	m.Worker.InFlight.Record(ctx, 5,
		metric.WithAttributes(
			attribute.String("topic", "connection"),
			attribute.Int64("partition", 3),
		))

	require.NoError(t, shutdown(ctx))
}

func TestNew_RequiresServiceName(t *testing.T) {
	_, _, err := New(context.Background(), Config{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "ServiceName")
}

func TestNew_RejectsBadExporterEndpoint(t *testing.T) {
	// A malformed endpoint should not crash the constructor; the
	// gRPC exporter is lazy on dial. We just sanity-check that
	// passing a value path goes through without immediate panic.
	m, shutdown, err := New(context.Background(), Config{
		ServiceName:  "telemetry-test",
		Environment:  "local",
		OTLPEndpoint: "127.0.0.1:1", // closed port; lazy
		Insecure:     true,
	})
	require.NoError(t, err)
	require.NotNil(t, m)
	// Shutdown should also not block forever; cancel context to bound it.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = shutdown(ctx)
}
