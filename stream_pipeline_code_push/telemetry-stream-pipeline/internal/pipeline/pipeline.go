package pipeline

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/logging"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/metrics"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/observability/tracing"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
)

func debugStack() string { return string(debug.Stack()) }

// Pipeline composes the router, retry policy, DLQ, and metrics into
// a worker.Handler. It is constructed once and shared across all
// partition workers — there's no per-partition state here.
type Pipeline struct {
	router       *Router
	dlq          *kafka.DLQ
	meters       *metrics.Meters
	retryPolicy  RetryPolicy
}

// RetryPolicy bounds Transient retries before escalation.
type RetryPolicy struct {
	MaxAttempts  int
	InitialDelay time.Duration
	MaxDelay     time.Duration
}

// Config is the constructor argument bundle. Pass nil for dlq or
// meters in tests; the pipeline degrades gracefully.
type Config struct {
	Router      *Router
	DLQ         *kafka.DLQ
	Meters      *metrics.Meters
	RetryPolicy RetryPolicy
}

// New constructs a Pipeline.
func New(cfg Config) (*Pipeline, error) {
	if cfg.Router == nil {
		return nil, errors.New("pipeline: router required")
	}
	rp := cfg.RetryPolicy
	if rp.MaxAttempts <= 0 {
		rp.MaxAttempts = 3
	}
	if rp.InitialDelay <= 0 {
		rp.InitialDelay = 100 * time.Millisecond
	}
	if rp.MaxDelay <= 0 {
		rp.MaxDelay = 5 * time.Second
	}
	return &Pipeline{router: cfg.Router, dlq: cfg.DLQ, meters: cfg.Meters, retryPolicy: rp}, nil
}

// Handler returns the worker.Handler closure to be registered with
// the worker pool. Every message that flows through the pool passes
// through this single function.
func (p *Pipeline) Handler() func(ctx context.Context, m *kafka.Message) error {
	return p.handle
}

func (p *Pipeline) handle(ctx context.Context, m *kafka.Message) error {
	start := time.Now()
	processor, ok := p.router.Get(m.Topic)
	if !ok {
		// No processor: skip-as-handled so the worker commits the
		// offset and we don't replay forever. Surfaces in metrics.
		p.recordOutcome(ctx, m.Topic, "no_processor", "missing", time.Since(start))
		return nil
	}

	flow := m.Topic
	ctx = withFlowFields(ctx, FlowFields{
		Flow:      flow,
		Topic:     m.Topic,
		Partition: m.Partition,
		Offset:    m.Offset,
		Key:       string(m.Key),
	})
	// Inherit producer's correlation ID if one was sent.
	if cid := kafka.CorrelationFromMessage(m); cid != "" {
		ctx = logging.WithExistingCorrelationID(ctx, cid)
	}
	ctx = tracing.Extract(ctx, m.Headers)

	logger := logging.FromContext(ctx)

	// Inbound message log. The routing fields (flow/topic/partition/
	// offset/key) are emitted ONLY here — they're not bound to the
	// flow context, so downstream logs stay clean. Anyone debugging
	// a specific message uses `correlation_id` (which IS bound) to
	// reconstruct the full trace, then comes back to this line for
	// the routing detail.
	entryAttrs := []any{
		"flow", flow,
		logging.KeyTopic, m.Topic,
		logging.KeyPartition, m.Partition,
		logging.KeyOffset, m.Offset,
		"size_bytes", len(m.Value),
		"headers", headerCount(m.Headers),
	}
	if k := string(m.Key); k != "" {
		entryAttrs = append(entryAttrs, logging.KeyKafkaKey, k)
	}
	logger.Info("message received", entryAttrs...)
	// Raw payload is DEBUG-only. We skip the `state` topic entirely
	// because state messages are large (often 100KB+) and dominate
	// log volume — they're recoverable from Kafka by offset when
	// debugging. Other topics still get the payload at DEBUG.
	if m.Topic != "state" {
		logger.Debug("message payload",
			"size_bytes", len(m.Value),
			"payload", string(m.Value),
		)
	}

	// Parse: errors here are always Permanent.
	event, err := processor.Parse(m.Value)
	if err != nil {
		p.recordParseError(ctx, flow, err)
		logger.Warn("parse error; routing to DLQ",
			"err", err,
			"size_bytes", len(m.Value),
			"payload_preview", preview(m.Value, 512),
		)
		_ = p.toDLQ(ctx, m, err, "parser", 0)
		p.recordOutcome(ctx, flow, "permanent_dlq", "parse", time.Since(start))
		return nil
	}

	// Process with retry on Transient errors. processSafe converts
	// panics into Permanent errors so a buggy handler doesn't crash
	// the pod.
	var lastErr error
	delay := p.retryPolicy.InitialDelay
	for attempt := 1; attempt <= p.retryPolicy.MaxAttempts; attempt++ {
		err := processSafe(ctx, logger, processor, event)
		if err == nil {
			elapsed := time.Since(start)
			// Single merged INFO summary line per message. If the
			// processor populated a summary via pipeline.SetSummary,
			// use its headline + attrs; otherwise fall back to a
			// generic "message processed" line so flows that haven't
			// yet been instrumented still emit one human-readable
			// completion log.
			emitSummary(logger, ctx, elapsed, attempt)
			p.recordOutcome(ctx, flow, "success", "", elapsed)
			return nil
		}
		lastErr = err
		class := Classify(err)
		switch class {
		case ClassPermanent:
			logger.Warn("permanent error; routing to DLQ",
				"err", err,
				"attempt", attempt,
				"duration_ms", time.Since(start).Milliseconds(),
			)
			_ = p.toDLQ(ctx, m, err, "permanent", attempt)
			p.recordOutcome(ctx, flow, "permanent_dlq", "permanent", time.Since(start))
			return nil
		case ClassSkip:
			logger.Info("skip",
				"reason", err.Error(),
				"duration_ms", time.Since(start).Milliseconds(),
			)
			p.recordOutcome(ctx, flow, "skip", "skip", time.Since(start))
			return nil
		case ClassTransient, ClassUnknown:
			if attempt == p.retryPolicy.MaxAttempts {
				break
			}
			jitter := time.Duration(rand.Int63n(int64(delay) + 1)) //nolint:gosec
			logger.Warn("transient error; retrying",
				"err", err,
				"attempt", attempt,
				"max_attempts", p.retryPolicy.MaxAttempts,
				"backoff", jitter,
			)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(jitter):
			}
			delay *= 2
			if delay > p.retryPolicy.MaxDelay {
				delay = p.retryPolicy.MaxDelay
			}
		}
	}

	// Exhausted retries — escalate.
	logger.Error("transient retries exhausted; routing to DLQ",
		"err", lastErr,
		"attempts", p.retryPolicy.MaxAttempts,
		"duration_ms", time.Since(start).Milliseconds(),
	)
	_ = p.toDLQ(ctx, m, lastErr, "max_retries", p.retryPolicy.MaxAttempts)
	p.recordOutcome(ctx, flow, "permanent_dlq", "max_retries", time.Since(start))
	// Returning nil so the worker commits — the DLQ is the durable
	// hand-off. Returning an error here would cause infinite replay
	// of poison messages.
	return nil
}

// headerCount is exposed as an attribute so log search like
// "headers:>0" can find traced messages quickly.
func headerCount(h []kafka.Header) int { return len(h) }

// emitSummary writes the single per-message INFO summary line. If the
// processor populated a Summary via SetSummary, its headline + attrs
// are used; otherwise we fall back to a generic "message processed"
// line so flows that aren't yet instrumented still produce a
// human-readable completion log.
//
// The framework always appends `duration_ms` (total wall-clock,
// including parse + retry overhead) and `attempts`, since those are
// values only the middleware knows.
func emitSummary(logger *slog.Logger, ctx context.Context, elapsed time.Duration, attempt int) {
	frameworkAttrs := []any{
		"duration_ms", elapsed.Milliseconds(),
		"attempts", attempt,
	}
	if summary, ok := getSummary(ctx); ok {
		attrs := append(summary.Attrs, frameworkAttrs...)
		logger.Info(summary.Headline, attrs...)
		return
	}
	logger.Info("message processed", frameworkAttrs...)
}

// preview returns the first n bytes of payload, or the full payload
// when shorter, so error logs include enough context for offline
// debugging without dumping multi-MB blobs into the log shipper.
func preview(p []byte, n int) string {
	if len(p) <= n {
		return string(p)
	}
	return string(p[:n]) + "...[truncated]"
}

func (p *Pipeline) toDLQ(ctx context.Context, m *kafka.Message, err error, class string, attempts int) error {
	if p.dlq == nil {
		return nil
	}
	sendErr := p.dlq.Send(ctx, m, kafka.SendOptions{
		Err:          err,
		ErrClass:     class,
		AttemptCount: attempts,
	})
	if sendErr != nil {
		// Surfaced separately; the caller already has the original err.
		logging.FromContext(ctx).Error("DLQ send failed", "err", sendErr)
		return fmt.Errorf("dlq send: %w", sendErr)
	}
	if p.meters != nil && p.meters.Kafka != nil {
		p.meters.Kafka.DLQTotal.Add(ctx, 1, metric.WithAttributes(
			attribute.String("topic", m.Topic),
			attribute.String("reason", class),
		))
	}
	return nil
}

func (p *Pipeline) recordOutcome(ctx context.Context, flow, outcome, errClass string, dur time.Duration) {
	if p.meters == nil || p.meters.Pipeline == nil {
		return
	}
	attrs := []attribute.KeyValue{
		attribute.String("flow", flow),
		attribute.String("outcome", outcome),
	}
	if errClass != "" {
		attrs = append(attrs, attribute.String("error", errClass))
	}
	p.meters.Pipeline.FlowOutcome.Add(ctx, 1, metric.WithAttributes(attrs...))
	p.meters.Pipeline.FlowDuration.Record(ctx, dur.Seconds(), metric.WithAttributes(
		attribute.String("flow", flow),
		attribute.String("outcome", outcome),
	))
}

func (p *Pipeline) recordParseError(ctx context.Context, flow string, _ error) {
	if p.meters == nil || p.meters.Pipeline == nil {
		return
	}
	p.meters.Pipeline.ParseErrors.Add(ctx, 1, metric.WithAttributes(
		attribute.String("flow", flow),
	))
}

// processSafe converts a panic in processor.Process into a Permanent
// error so the outer retry+DLQ path handles it instead of the pod
// crashing. Stack is logged at ERROR so the bug stays loud.
func processSafe(ctx context.Context, logger *slog.Logger, processor Processor, event Event) (err error) {
	defer func() {
		if r := recover(); r != nil {
			stack := debugStack()
			logger.Error("panic recovered in handler; routing message to DLQ",
				"panic", fmt.Sprintf("%v", r),
				"stack", stack,
			)
			err = Permanent(fmt.Errorf("handler panic: %v", r))
		}
	}()
	return processor.Process(ctx, event)
}
