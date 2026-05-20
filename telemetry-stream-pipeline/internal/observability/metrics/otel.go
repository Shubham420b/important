// Package metrics owns the OpenTelemetry meter provider lifecycle and
// the typed instrument registry. Subsystem files (kafka.go, db.go,
// redis.go, opensearch.go, pipeline.go, worker.go) declare the
// concrete counters/histograms/gauges; this file boots the SDK and
// hands out a *Meters bundle.
//
// Constructor: New(ctx, cfg). Returns *Meters and a Shutdown function
// that the shutdown package invokes during graceful stop. The meter
// provider exports via OTLP HTTP (port 4318) to the Alloy collector.
package metrics

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

// Config controls how the meter provider is initialized. Mirrors
// fields from internal/config.Tuning so callers can pass a flat struct
// without importing the config package (and creating a cycle).
type Config struct {
	OTLPEndpoint   string
	Insecure       bool
	ServiceName    string
	ServiceVersion string
	Environment    string
	// ExportInterval is the periodic reader interval. Default 30s when
	// zero. Lower values reduce dashboard staleness at the cost of
	// network and collector load.
	ExportInterval time.Duration
}

// Meters bundles every instrument set used by the application. It is
// intentionally a flat struct of pointers so call sites read like:
//
//	meters.Kafka.MessagesConsumed.Add(ctx, 1, ...)
//
// rather than going through getter methods.
type Meters struct {
	Kafka      *KafkaMeters
	DB         *DBMeters
	Redis      *RedisMeters
	OpenSearch *OpenSearchMeters
	Pipeline   *PipelineMeters
	Worker     *WorkerMeters
}

// New configures the global OTel meter provider and returns a *Meters
// plus a shutdown closure. When OTLPEndpoint is empty, no exporter is
// attached — instruments still record but nothing is shipped. This is
// useful for unit tests and for environments that scrape metrics via
// pull-based exporters layered separately.
func New(ctx context.Context, cfg Config) (*Meters, func(context.Context) error, error) {
	if cfg.ServiceName == "" {
		return nil, nil, errors.New("metrics: ServiceName is required")
	}
	if cfg.ExportInterval <= 0 {
		cfg.ExportInterval = 30 * time.Second
	}

	res, err := buildResource(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("metrics: build resource: %w", err)
	}

	var readers []metric.Option
	readers = append(readers, metric.WithResource(res))

	if cfg.OTLPEndpoint != "" {
		exp, err := newOTLPExporter(ctx, cfg)
		if err != nil {
			return nil, nil, fmt.Errorf("metrics: build exporter: %w", err)
		}
		readers = append(readers,
			metric.WithReader(metric.NewPeriodicReader(exp,
				metric.WithInterval(cfg.ExportInterval),
			)),
		)
	}

	mp := metric.NewMeterProvider(readers...)
	otel.SetMeterProvider(mp)

	meter := mp.Meter(cfg.ServiceName)

	kafkaM, err := newKafkaMeters(meter)
	if err != nil {
		return nil, nil, err
	}
	dbM, err := newDBMeters(meter)
	if err != nil {
		return nil, nil, err
	}
	redisM, err := newRedisMeters(meter)
	if err != nil {
		return nil, nil, err
	}
	osM, err := newOpenSearchMeters(meter)
	if err != nil {
		return nil, nil, err
	}
	pipeM, err := newPipelineMeters(meter)
	if err != nil {
		return nil, nil, err
	}
	workerM, err := newWorkerMeters(meter)
	if err != nil {
		return nil, nil, err
	}

	m := &Meters{
		Kafka:      kafkaM,
		DB:         dbM,
		Redis:      redisM,
		OpenSearch: osM,
		Pipeline:   pipeM,
		Worker:     workerM,
	}

	shutdown := func(ctx context.Context) error {
		return mp.Shutdown(ctx)
	}
	return m, shutdown, nil
}

func buildResource(cfg Config) (*resource.Resource, error) {
	return resource.Merge(resource.Default(), resource.NewWithAttributes(
		semconv.SchemaURL,
		semconv.ServiceName(cfg.ServiceName),
		semconv.ServiceVersion(cfg.ServiceVersion),
		semconv.DeploymentEnvironment(cfg.Environment),
	))
}

func newOTLPExporter(ctx context.Context, cfg Config) (metric.Exporter, error) {
	// The HTTP exporter accepts either a full URL (WithEndpointURL) or
	// host:port (WithEndpoint + optional WithInsecure). We prefer
	// WithEndpointURL when the operator passed a scheme so the auth
	// mode is unambiguous; fall back to WithEndpoint for bare host:port.
	var opts []otlpmetrichttp.Option
	endpoint := strings.TrimSpace(cfg.OTLPEndpoint)
	if strings.HasPrefix(endpoint, "http://") || strings.HasPrefix(endpoint, "https://") {
		opts = append(opts, otlpmetrichttp.WithEndpointURL(endpoint))
	} else {
		opts = append(opts, otlpmetrichttp.WithEndpoint(endpoint))
		if cfg.Insecure {
			opts = append(opts, otlpmetrichttp.WithInsecure())
		}
	}
	return otlpmetrichttp.New(ctx, opts...)
}
