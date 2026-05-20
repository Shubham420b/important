package tracing

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

func TestNew_NoExporter(t *testing.T) {
	tr, shutdown, err := New(context.Background(), Config{
		ServiceName:    "telemetry-test",
		ServiceVersion: "0.0.0",
		Environment:    "local",
	})
	require.NoError(t, err)
	require.NotNil(t, tr)

	ctx, span := tr.Start(context.Background(), "unit.test")
	require.NotNil(t, span)
	assert.True(t, span.SpanContext().HasTraceID())
	assert.NotEqual(t, trace.SpanContext{}, span.SpanContext())
	span.End()
	require.NoError(t, shutdown(ctx))
}

func TestNew_RequiresServiceName(t *testing.T) {
	_, _, err := New(context.Background(), Config{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "ServiceName")
}

func TestPropagation_RoundTrip(t *testing.T) {
	tr, shutdown, err := New(context.Background(), Config{
		ServiceName: "telemetry-test", Environment: "local",
	})
	require.NoError(t, err)
	defer shutdown(context.Background())

	// Producer side: start a span, inject into headers.
	produceCtx, span := tr.Start(context.Background(), "produce")
	headers := []Header{}
	Inject(produceCtx, &headers)
	originalSC := span.SpanContext()
	span.End()

	require.NotEmpty(t, headers, "expected at least traceparent header")
	var hasTraceparent bool
	for _, h := range headers {
		if h.Key == "traceparent" {
			hasTraceparent = true
			break
		}
	}
	assert.True(t, hasTraceparent, "expected W3C traceparent header")

	// Consumer side: extract on a fresh context, verify trace ID matches.
	consumeCtx := Extract(context.Background(), headers)
	_, childSpan := tr.Start(consumeCtx, "consume")
	defer childSpan.End()

	assert.Equal(t, originalSC.TraceID(), childSpan.SpanContext().TraceID(),
		"child span should inherit trace ID")
	assert.NotEqual(t, originalSC.SpanID(), childSpan.SpanContext().SpanID(),
		"child span should have a fresh span ID")
}

func TestPropagation_NoHeadersIsHarmless(t *testing.T) {
	_, _, err := New(context.Background(), Config{
		ServiceName: "telemetry-test", Environment: "local",
	})
	require.NoError(t, err)

	ctx := Extract(context.Background(), nil)
	require.NotNil(t, ctx)
	// No span context should be present.
	sc := trace.SpanContextFromContext(ctx)
	assert.False(t, sc.IsValid())
}

func TestPropagation_NilHeadersInject(t *testing.T) {
	_, _, err := New(context.Background(), Config{
		ServiceName: "telemetry-test", Environment: "local",
	})
	require.NoError(t, err)

	tr, _, _ := New(context.Background(), Config{
		ServiceName: "telemetry-test", Environment: "local",
	})
	ctx, span := tr.Start(context.Background(), "x")
	defer span.End()

	// Passing a nil pointer is not a panic; Inject allocates.
	out := Inject(ctx, nil)
	require.NotNil(t, out)
	assert.NotEmpty(t, *out)
}
