// Package tracing wraps the OpenTelemetry tracer provider and exposes
// helpers for span creation and Kafka header propagation. The provider
// is registered globally so libraries that use otel.Tracer(...) pick
// it up automatically (e.g. pgx instrumentation if added later).
package tracing

import (
	"context"
	"errors"
	"fmt"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

// Config mirrors the metrics.Config shape; both packages take a small
// flat struct rather than importing internal/config (which would
// create a cycle).
type Config struct {
	OTLPEndpoint   string
	Insecure       bool
	ServiceName    string
	ServiceVersion string
	Environment    string

	// SampleRatio in [0,1]. Default 1.0 (always-on) when zero. Production
	// deployments may lower this for high-throughput topics, but per-flow
	// sampling decisions can also be made at span-creation time.
	SampleRatio float64
}

// Tracer is the package-level handle handed out to call sites.
type Tracer struct {
	tracer trace.Tracer
}

// Start wraps tracer.Start so callers don't need to depend on the
// trace package directly. The opts pass through unchanged.
func (t *Tracer) Start(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	return t.tracer.Start(ctx, name, opts...)
}

// New configures the global tracer provider and W3C TraceContext
// propagator. Returns the Tracer plus a shutdown closure that flushes
// pending spans during graceful stop.
func New(ctx context.Context, cfg Config) (*Tracer, func(context.Context) error, error) {
	if cfg.ServiceName == "" {
		return nil, nil, errors.New("tracing: ServiceName is required")
	}

	res, err := resource.Merge(resource.Default(), resource.NewWithAttributes(
		semconv.SchemaURL,
		semconv.ServiceName(cfg.ServiceName),
		semconv.ServiceVersion(cfg.ServiceVersion),
		semconv.DeploymentEnvironment(cfg.Environment),
	))
	if err != nil {
		return nil, nil, fmt.Errorf("tracing: build resource: %w", err)
	}

	sampler := sdktrace.AlwaysSample()
	if cfg.SampleRatio > 0 && cfg.SampleRatio < 1 {
		sampler = sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.SampleRatio))
	}

	tpOpts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sampler),
	}
	if cfg.OTLPEndpoint != "" {
		exp, err := newExporter(ctx, cfg)
		if err != nil {
			return nil, nil, fmt.Errorf("tracing: build exporter: %w", err)
		}
		tpOpts = append(tpOpts, sdktrace.WithBatcher(exp))
	}

	tp := sdktrace.NewTracerProvider(tpOpts...)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	t := &Tracer{tracer: tp.Tracer(cfg.ServiceName)}
	shutdown := func(ctx context.Context) error { return tp.Shutdown(ctx) }
	return t, shutdown, nil
}

func newExporter(ctx context.Context, cfg Config) (sdktrace.SpanExporter, error) {
	opts := []otlptracegrpc.Option{
		otlptracegrpc.WithEndpoint(cfg.OTLPEndpoint),
	}
	if cfg.Insecure {
		opts = append(opts, otlptracegrpc.WithInsecure())
	}
	return otlptracegrpc.New(ctx, opts...)
}
