// Package app wires the substrate dependencies into a single App
// struct and runs the lifecycle. cmd/stream/main.go calls Build to
// construct, Run to execute the consumer loop, and Shutdown to drain.
//
// Constructor invariants:
//   - Health server is built first so it can report "starting" until
//     SetLive is called by Run.
//   - Each dependency that has a Probe registers it with the health
//     server immediately after construction, so /readyz reflects
//     reality from t=0.
//   - Each dependency that needs cleanup registers a hook with the
//     shutdown registry. Higher priority runs first.
package app

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"


	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/config"
	infraaws "github.com/shasta-cloud/telemetry-stream-pipeline/internal/infra/aws"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/infra/db"
	infraredis "github.com/shasta-cloud/telemetry-stream-pipeline/internal/infra/redis"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/health"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/logging"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/metrics"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/tracing"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/pipeline"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/shutdown"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/worker"
)

// App is the assembled service. Build returns one ready to Run.
type App struct {
	cfg       *config.Config
	healthSrv *health.Server
	hooks     *shutdown.Registry

	// Held for direct access in tests / future operations.
	DB       *db.Pool
	Redis    *infraredis.Client
	Consumer *kafka.Consumer
	Producer *kafka.Producer
	DLQ      *kafka.DLQ
	Pipeline *pipeline.Pipeline
	Pool     *worker.Pool

	tracerShutdown func(context.Context) error
	meterShutdown  func(context.Context) error
}

// Build constructs every dependency in dependency order. The returned
// App's hooks registry is fully populated; Run does not register
// additional hooks.
//
// Pass disableSubstrate=true to skip Postgres/Redis/Kafka construction
// entirely — useful in unit tests that exercise wiring shape but
// don't have docker access. The resulting App is not Run-able.
type BuildOptions struct {
	// SkipSubstrate disables actual Postgres/Redis/Kafka client
	// construction. Tests use this to validate wiring without
	// requiring a docker daemon.
	SkipSubstrate bool
}

func Build(ctx context.Context, cfg *config.Config, opts BuildOptions) (*App, error) {
	if cfg == nil {
		return nil, errors.New("app: nil config")
	}

	logging.Init(cfg.Tuning.LogLevel, cfg.Tuning.LogFormat, nil)
	logger := logging.Default()

	// Startup banner. Mode is hard-coded to CGW because the service is
	// CGW-only by design; if a future variant adds Controller mode,
	// plumb it through cfg.
	logging.Banner("CGW", strings.ToUpper(cfg.Tuning.Environment), cfg.Tuning.ServiceVersion)

	logger.Info("starting telemetry stream",
		"service", cfg.Tuning.ServiceName,
		"version", cfg.Tuning.ServiceVersion,
		"env", cfg.Tuning.Environment,
	)

	hooks := shutdown.NewRegistry()
	app := &App{cfg: cfg, hooks: hooks}

	// 1. Health server (needed before anything else so /readyz works).
	app.healthSrv = health.NewServer(cfg.Tuning.HTTPHealthAddr)
	if err := app.healthSrv.Start(); err != nil {
		return nil, fmt.Errorf("app: health server start: %w", err)
	}
	hooks.Register(shutdown.Hook{
		Name:     "health-server",
		Priority: 0, // last
		Timeout:  5 * time.Second,
		Fn:       app.healthSrv.Shutdown,
	})

	// 2. OTel meter + tracer providers.
	meters, mShutdown, err := metrics.New(ctx, metrics.Config{
		OTLPEndpoint:   cfg.Tuning.OTLPEndpoint,
		Insecure:       cfg.Tuning.OTLPInsecure,
		ServiceName:    cfg.Tuning.ServiceName,
		ServiceVersion: cfg.Tuning.ServiceVersion,
		Environment:    cfg.Tuning.Environment,
	})
	if err != nil {
		return nil, fmt.Errorf("app: metrics: %w", err)
	}
	app.meterShutdown = mShutdown
	hooks.Register(shutdown.Hook{
		Name:     "otel-metrics",
		Priority: 1,
		Timeout:  5 * time.Second,
		Fn:       mShutdown,
	})

	_, tShutdown, err := tracing.New(ctx, tracing.Config{
		OTLPEndpoint:   cfg.Tuning.OTLPEndpoint,
		Insecure:       cfg.Tuning.OTLPInsecure,
		ServiceName:    cfg.Tuning.ServiceName,
		ServiceVersion: cfg.Tuning.ServiceVersion,
		Environment:    cfg.Tuning.Environment,
	})
	if err != nil {
		return nil, fmt.Errorf("app: tracing: %w", err)
	}
	app.tracerShutdown = tShutdown
	hooks.Register(shutdown.Hook{
		Name:     "otel-tracing",
		Priority: 1,
		Timeout:  5 * time.Second,
		Fn:       tShutdown,
	})

	if opts.SkipSubstrate {
		// Fully wired except for substrate clients. Useful for tests.
		return app, nil
	}

	// 3. Postgres pool.
	app.DB, err = db.New(ctx, db.Config{
		DSN:               cfg.DB.DSN,
		MinConns:          cfg.DB.PoolMinConns,
		MaxConns:          cfg.DB.PoolMaxConns,
		ConnectTimeout:    cfg.DB.ConnectTimeout,
		StatementTimeout:  cfg.DB.StatementTimeout,
		IdleInTxTimeout:   cfg.DB.IdleInTxTimeout,
		HealthCheckPeriod: cfg.DB.HealthCheckPeriod,
	})
	if err != nil {
		return nil, fmt.Errorf("app: db: %w", err)
	}
	logger.Info("Database connected",
		"min_conns", cfg.DB.PoolMinConns,
		"max_conns", cfg.DB.PoolMaxConns,
	)
	app.healthSrv.Registry().Register(app.DB.Probe())
	hooks.Register(shutdown.Hook{
		Name:     "postgres",
		Priority: 10,
		Timeout:  10 * time.Second,
		Fn: func(_ context.Context) error {
			app.DB.Close()
			return nil
		},
	})

	// 4. Redis client.
	app.Redis, err = infraredis.New(ctx, infraredis.Config{
		Host:         cfg.Redis.Host,
		Port:         cfg.Redis.Port,
		Password:     cfg.Redis.Password,
		UseTLS:       cfg.Redis.UseTLS(),
		DB:           cfg.Redis.DB,
		PoolSize:     cfg.Redis.PoolSize,
		MinIdleConns: cfg.Redis.MinIdleConns,
		DialTimeout:  cfg.Redis.DialTimeout,
		ReadTimeout:  cfg.Redis.ReadTimeout,
		WriteTimeout: cfg.Redis.WriteTimeout,
		PoolTimeout:  cfg.Redis.PoolTimeout,
		MaxRetries:   cfg.Redis.MaxRetries,
	})
	if err != nil {
		return nil, fmt.Errorf("app: redis: %w", err)
	}
	logger.Info("Redis connected",
		"mode", cfg.Redis.CacheType,
		"tls", cfg.Redis.UseTLS(),
	)
	app.healthSrv.Registry().Register(app.Redis.Probe())
	hooks.Register(shutdown.Hook{
		Name:     "redis",
		Priority: 10,
		Timeout:  5 * time.Second,
		Fn: func(_ context.Context) error {
			return app.Redis.Close()
		},
	})

	// 4.5 Resolve MSK bootstrap brokers when running in MSK mode.
	// Plaintext mode populates Brokers from KAFKA_CLUSTER_URL directly
	// in the config loader.
	if cfg.Kafka.Type == "msk" && cfg.Kafka.Brokers == "" {
		brokers, err := infraaws.ResolveMSKBrokers(ctx, cfg.Kafka.Region, cfg.Kafka.MSKClusterARN)
		if err != nil {
			return nil, fmt.Errorf("app: resolve MSK brokers: %w", err)
		}
		cfg.Kafka.Brokers = brokers
		logger.Info("MSK brokers resolved", "broker_count", strings.Count(brokers, ",")+1)
	}

	// 5. Kafka producer (used by DLQ + delivery topics).
	app.Producer, err = kafka.NewProducer(kafka.ProducerConfig{
		Brokers:          cfg.Kafka.Brokers,
		ClientID:         cfg.Kafka.ClientID + "-producer",
		Acks:             cfg.Kafka.ProducerAcks,
		Compression:      cfg.Kafka.ProducerCompression,
		LingerMs:         cfg.Kafka.ProducerLingerMs,
		SecurityProtocol: securityProtocolFromKafkaType(cfg.Kafka.Type),
		FlushTimeout:     10 * time.Second,
	})
	if err != nil {
		return nil, fmt.Errorf("app: kafka producer: %w", err)
	}
	logger.Info("Kafka producer connected", "type", strings.ToUpper(cfg.Kafka.Type))
	app.healthSrv.Registry().Register(app.Producer.Probe())
	hooks.Register(shutdown.Hook{
		Name:     "kafka-producer",
		Priority: 5,
		Timeout:  10 * time.Second,
		Fn: func(_ context.Context) error {
			app.Producer.Close()
			return nil
		},
	})

	// 6. DLQ on top of producer.
	app.DLQ = kafka.NewDLQ(app.Producer, cfg.Kafka.DLQTopic)

	// 7. Kafka consumer.
	topics := subscribedTopics(cfg)
	app.Consumer, err = kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers:                cfg.Kafka.Brokers,
		GroupID:                cfg.Kafka.GroupID,
		ClientID:               cfg.Kafka.ClientID,
		Topics:                 topics,
		AutoOffsetReset:        cfg.Kafka.AutoOffsetReset,
		SessionTimeout:         cfg.Kafka.SessionTimeout,
		HeartbeatInterval:      cfg.Kafka.HeartbeatInterval,
		MaxPollInterval:        cfg.Kafka.MaxPollInterval,
		FetchMinBytes:          cfg.Kafka.FetchMinBytes,
		MaxPartitionFetchBytes: cfg.Kafka.MaxPartitionFetchBytes,
		SecurityProtocol:       securityProtocolFromKafkaType(cfg.Kafka.Type),
	})
	if err != nil {
		return nil, fmt.Errorf("app: kafka consumer: %w", err)
	}
	logger.Info("Kafka consumer connected",
		"type", strings.ToUpper(cfg.Kafka.Type),
		"group_id", cfg.Kafka.GroupID,
		"topics", len(topics),
	)
	logger.Debug("Kafka consumer subscribed topics", "topics", topics)
	app.healthSrv.Registry().Register(app.Consumer.Probe())
	hooks.Register(shutdown.Hook{
		Name:     "kafka-consumer",
		Priority: 8, // close after worker pool drains (worker has higher priority)
		Timeout:  10 * time.Second,
		Fn: func(_ context.Context) error {
			return app.Consumer.Close()
		},
	})

	// 8. Pipeline (router + middleware) and worker pool.
	router := pipeline.NewRouter()
	specs := make(map[string]worker.TopicSpec, len(topics))
	handlers := make(map[string]worker.Handler, len(topics))

	pipe, err := pipeline.New(pipeline.Config{
		Router: router,
		DLQ:    app.DLQ,
		Meters: meters,
		RetryPolicy: pipeline.RetryPolicy{
			MaxAttempts:  cfg.Tuning.RetryAttempts,
			InitialDelay: cfg.Tuning.RetryInitialDelay,
			MaxDelay:     cfg.Tuning.RetryMaxDelay,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("app: pipeline: %w", err)
	}
	app.Pipeline = pipe

	// Build the real processors. Every CGW topic now has a real flow
	// (connection, state, notification × {APEvents, CloudEvents},
	// topology). Any topic the operator subscribes to that doesn't
	// have a registered processor falls back to the no-op so it
	// still consumes + commits.
	built, err := buildProcessors(cfg, app.DB, app.Redis, app.Producer)
	if err != nil {
		return nil, err
	}
	for _, topic := range topics {
		var p pipeline.Processor
		if existing, ok := built.processors[topic]; ok {
			p = existing
		} else {
			p = newNoopProcessor(topic)
		}
		if err := router.Register(topic, p); err != nil {
			return nil, fmt.Errorf("app: register %s: %w", topic, err)
		}
		specs[topic] = p.Ordering()
		handlers[topic] = pipe.Handler()
	}

	// The shard-startup service runs a background goroutine that
	// dispatches stale infra/client leaves on a 10-minute timer.
	// Register a shutdown hook so the goroutine drains cleanly when
	// the pod is told to stop.
	if built.shardSvc != nil {
		hooks.Register(shutdown.Hook{
			Name:     "shard-startup-dispatcher",
			Priority: 30, // shut down before Kafka so in-flight publishes still go out
			Fn: func(_ context.Context) error {
				built.shardSvc.Stop()
				return nil
			},
		})
	}

	app.Pool, err = worker.New(worker.PoolConfig{
		Consumer:       app.Consumer,
		Specs:          specs,
		Handlers:       handlers,
		Invariant:      worker.NewInvariant(cfg.Tuning.AssertOrderingInvariant, nil),
		InFlight:       cfg.Tuning.WorkerInFlight,
		PollTimeout:    200 * time.Millisecond,
		CommitInterval: 100 * time.Millisecond,
	})
	if err != nil {
		return nil, fmt.Errorf("app: worker pool: %w", err)
	}

	logger.Info("substrate ready", "topics", strings.Join(topics, ","))
	return app, nil
}

// Run blocks the calling goroutine on the worker pool. Returns once
// ctx is canceled; the caller should then invoke Shutdown.
func (a *App) Run(ctx context.Context) error {
	if a.Pool == nil {
		return errors.New("app: pool not constructed (substrate skipped?)")
	}
	a.healthSrv.SetLive(true)
	return a.Pool.Run(ctx)
}

// Shutdown invokes every registered hook with the supplied context.
// Returns the joined error from non-nil hook results.
func (a *App) Shutdown(ctx context.Context) error {
	results, err := a.hooks.Run(ctx, 10*time.Second)
	logger := logging.Default()
	for _, r := range results {
		if r.Err != nil {
			logger.Error("shutdown hook failed", "name", r.Name, "err", r.Err, "duration", r.Duration)
		} else {
			logger.Info("shutdown hook ok", "name", r.Name, "duration", r.Duration)
		}
	}
	return err
}

// HealthServer exposes the health server for tests that want to hit
// /healthz or /readyz directly.
func (a *App) HealthServer() *health.Server { return a.healthSrv }

// subscribedTopics returns the set of input topics the consumer
// subscribes to. The default set is the five CGW topics from
// config.Kafka. We deduplicate in case operators set duplicate names.
func subscribedTopics(cfg *config.Config) []string {
	candidates := []string{
		cfg.Kafka.ConnectionTopic,
		cfg.Kafka.StateTopic,
		cfg.Kafka.APEventsTopic,
		cfg.Kafka.CloudEventsTopic,
		cfg.Kafka.ClientEventsTopic,
	}
	seen := map[string]bool{}
	out := make([]string, 0, len(candidates))
	for _, t := range candidates {
		if t == "" || seen[t] {
			continue
		}
		seen[t] = true
		out = append(out, t)
	}
	return out
}

func securityProtocolFromKafkaType(t string) string {
	if t == "msk" {
		return "SSL"
	}
	return "PLAINTEXT"
}
