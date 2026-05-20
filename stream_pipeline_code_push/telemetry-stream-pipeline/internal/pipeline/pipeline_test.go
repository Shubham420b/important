package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/transport/kafka"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/worker"
)

// fakeProcessor records Parse and Process invocations and returns
// scripted results.
type fakeProcessor struct {
	parseFn   func(raw []byte) (Event, error)
	processFn func(ctx context.Context, event Event) error
	parseN    atomic.Int64
	processN  atomic.Int64
}

func (f *fakeProcessor) Parse(raw []byte) (Event, error) {
	f.parseN.Add(1)
	if f.parseFn != nil {
		return f.parseFn(raw)
	}
	return string(raw), nil
}

func (f *fakeProcessor) Ordering() worker.TopicSpec {
	return worker.TopicSpec{Mode: worker.OrderStrict, Parallelism: 1}
}

func (f *fakeProcessor) Process(ctx context.Context, ev Event) error {
	f.processN.Add(1)
	if f.processFn != nil {
		return f.processFn(ctx, ev)
	}
	return nil
}

func TestRouter_RegisterAndGet(t *testing.T) {
	r := NewRouter()
	p := &fakeProcessor{}
	require.NoError(t, r.Register("connection", p))
	got, ok := r.Get("connection")
	require.True(t, ok)
	assert.Same(t, p, got)
}

func TestRouter_DuplicateRegistrationFails(t *testing.T) {
	r := NewRouter()
	require.NoError(t, r.Register("connection", &fakeProcessor{}))
	assert.Error(t, r.Register("connection", &fakeProcessor{}))
}

func TestRouter_NilArgsRejected(t *testing.T) {
	r := NewRouter()
	assert.Error(t, r.Register("", &fakeProcessor{}))
	assert.Error(t, r.Register("topic", nil))
}

func TestClassify_DefaultIsUnknown(t *testing.T) {
	assert.Equal(t, ClassUnknown, Classify(nil))
	assert.Equal(t, ClassUnknown, Classify(errors.New("bare")))
}

func TestClassify_WrappedClasses(t *testing.T) {
	assert.Equal(t, ClassTransient, Classify(Transient(errors.New("x"))))
	assert.Equal(t, ClassPermanent, Classify(Permanent(errors.New("x"))))
	assert.Equal(t, ClassSkip, Classify(Skip(errors.New("x"))))
}

func TestClassify_PostgresPermanentClasses(t *testing.T) {
	// SQLSTATE classes that retrying cannot fix.
	cases := map[string]string{
		"22P02": "invalid input syntax for type json",
		"22001": "string data right truncation",
		"22003": "numeric value out of range",
		"23505": "unique violation",
		"23503": "foreign key violation",
		"23502": "not-null violation",
		"23514": "check violation",
		"42601": "syntax error",
		"42703": "undefined column",
		"42804": "datatype mismatch",
		"42P01": "undefined table",
	}
	for code, msg := range cases {
		t.Run(code, func(t *testing.T) {
			err := &pgconn.PgError{Code: code, Message: msg}
			assert.Equal(t, ClassPermanent, Classify(err), "code %s should be permanent", code)
		})
	}
}

func TestClassify_PostgresTransientClassesStayUnknown(t *testing.T) {
	// SQLSTATE classes that should be retried — left as ClassUnknown
	// so the middleware retries them via the bare-error path. The
	// db.IsTransient helper is the source of truth at the db layer;
	// pipeline.Classify only short-circuits the obviously-permanent
	// codes.
	cases := []string{
		"40001", // serialization failure → retry
		"40P01", // deadlock → retry
		"08000", // connection exception → retry
		"08006", // connection failure → retry
		"57P01", // admin shutdown → retry
		"53300", // too many connections → retry (operator can fix)
	}
	for _, code := range cases {
		t.Run(code, func(t *testing.T) {
			err := &pgconn.PgError{Code: code}
			assert.Equal(t, ClassUnknown, Classify(err))
		})
	}
}

func TestClassify_PostgresPermanentSurvivesWrap(t *testing.T) {
	// errors.As must unwrap through fmt.Errorf("...: %w", ...) so
	// the service-layer error wrapping doesn't hide the pg code.
	pgErr := &pgconn.PgError{Code: "22P02", Message: "bad json"}
	wrapped := fmt.Errorf("connection: infra update: %w", pgErr)
	assert.Equal(t, ClassPermanent, Classify(wrapped))

	// Two layers deep — same expectation.
	doubleWrapped := fmt.Errorf("outer: %w", wrapped)
	assert.Equal(t, ClassPermanent, Classify(doubleWrapped))
}

func TestClassify_ExplicitWrapBeatsAutoDetection(t *testing.T) {
	// If a service explicitly classifies as Transient, the auto-
	// permanent detection must not override it. Useful for cases
	// where a "permanent" SQLSTATE is actually expected and the
	// caller wants to retry (rare, but the contract should respect
	// the explicit wrap).
	pgErr := &pgconn.PgError{Code: "23505", Message: "dup"}
	assert.Equal(t, ClassTransient, Classify(Transient(pgErr)))
	assert.Equal(t, ClassSkip, Classify(Skip(pgErr)))
}

func TestPipeline_HappyPath(t *testing.T) {
	r := NewRouter()
	p := &fakeProcessor{}
	require.NoError(t, r.Register("t", p))
	pipe, err := New(Config{Router: r})
	require.NoError(t, err)

	err = pipe.Handler()(context.Background(), &kafka.Message{
		Topic: "t", Partition: 0, Offset: 1, Key: []byte("k"), Value: []byte("v"),
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), p.parseN.Load())
	assert.Equal(t, int64(1), p.processN.Load())
}

func TestPipeline_NoProcessorIsSkip(t *testing.T) {
	pipe, err := New(Config{Router: NewRouter()})
	require.NoError(t, err)
	err = pipe.Handler()(context.Background(), &kafka.Message{Topic: "no-such-topic"})
	assert.NoError(t, err, "no processor → handled-as-skip; offset will commit")
}

func TestPipeline_ParseErrorIsPermanent(t *testing.T) {
	r := NewRouter()
	parseErr := errors.New("bad json")
	p := &fakeProcessor{parseFn: func([]byte) (Event, error) { return nil, parseErr }}
	require.NoError(t, r.Register("t", p))
	pipe, err := New(Config{Router: r})
	require.NoError(t, err)

	// No DLQ wired — handler still returns nil so the worker commits.
	err = pipe.Handler()(context.Background(), &kafka.Message{Topic: "t"})
	assert.NoError(t, err)
	assert.Equal(t, int64(1), p.parseN.Load())
	assert.Equal(t, int64(0), p.processN.Load())
}

func TestPipeline_TransientRetriesThenSucceeds(t *testing.T) {
	r := NewRouter()
	var calls atomic.Int64
	p := &fakeProcessor{processFn: func(ctx context.Context, ev Event) error {
		if calls.Add(1) < 3 {
			return Transient(errors.New("blip"))
		}
		return nil
	}}
	require.NoError(t, r.Register("t", p))
	pipe, err := New(Config{Router: r, RetryPolicy: RetryPolicy{
		MaxAttempts:  5,
		InitialDelay: time.Millisecond,
		MaxDelay:     2 * time.Millisecond,
	}})
	require.NoError(t, err)

	err = pipe.Handler()(context.Background(), &kafka.Message{Topic: "t"})
	require.NoError(t, err)
	assert.Equal(t, int64(3), calls.Load())
}

func TestPipeline_PermanentSkipsRetry(t *testing.T) {
	r := NewRouter()
	var calls atomic.Int64
	p := &fakeProcessor{processFn: func(ctx context.Context, ev Event) error {
		calls.Add(1)
		return Permanent(errors.New("nope"))
	}}
	require.NoError(t, r.Register("t", p))
	pipe, err := New(Config{Router: r, RetryPolicy: RetryPolicy{
		MaxAttempts: 5, InitialDelay: time.Millisecond,
	}})
	require.NoError(t, err)

	require.NoError(t, pipe.Handler()(context.Background(), &kafka.Message{Topic: "t"}))
	assert.Equal(t, int64(1), calls.Load(), "Permanent should not retry")
}

func TestPipeline_SkipDoesNotRetry(t *testing.T) {
	r := NewRouter()
	var calls atomic.Int64
	p := &fakeProcessor{processFn: func(ctx context.Context, ev Event) error {
		calls.Add(1)
		return Skip(errors.New("dup"))
	}}
	require.NoError(t, r.Register("t", p))
	pipe, err := New(Config{Router: r})
	require.NoError(t, err)
	require.NoError(t, pipe.Handler()(context.Background(), &kafka.Message{Topic: "t"}))
	assert.Equal(t, int64(1), calls.Load())
}

func TestPipeline_TransientExhaustionEscalates(t *testing.T) {
	r := NewRouter()
	var calls atomic.Int64
	p := &fakeProcessor{processFn: func(ctx context.Context, ev Event) error {
		calls.Add(1)
		return Transient(errors.New("never"))
	}}
	require.NoError(t, r.Register("t", p))
	pipe, err := New(Config{Router: r, RetryPolicy: RetryPolicy{
		MaxAttempts:  3,
		InitialDelay: time.Millisecond,
		MaxDelay:     2 * time.Millisecond,
	}})
	require.NoError(t, err)

	// No DLQ wired; handler returns nil after exhaustion (so worker commits).
	require.NoError(t, pipe.Handler()(context.Background(), &kafka.Message{Topic: "t"}))
	assert.Equal(t, int64(3), calls.Load())
}

func TestStaleDispatcher_FiresAfterDelay(t *testing.T) {
	var fired atomic.Int64
	d := NewStaleDispatcher(50*time.Millisecond, func(_ context.Context, _ string) {
		fired.Add(1)
	})
	defer d.Close()
	d.Enqueue(context.Background(), "k1")
	assert.Equal(t, 1, d.PendingCount())

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && fired.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	assert.Equal(t, int64(1), fired.Load())
}

func TestStaleDispatcher_DedupsOnRequeue(t *testing.T) {
	var fired atomic.Int64
	d := NewStaleDispatcher(80*time.Millisecond, func(_ context.Context, _ string) {
		fired.Add(1)
	})
	defer d.Close()
	for i := 0; i < 5; i++ {
		d.Enqueue(context.Background(), "k1")
		time.Sleep(20 * time.Millisecond)
	}
	// After 5 rapid enqueues every 20ms, the 80ms timer should keep
	// resetting — only one fire eventually.
	assert.Equal(t, 1, d.PendingCount())
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && fired.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	assert.Equal(t, int64(1), fired.Load(), "single fire after dedup window")
}

func TestStaleDispatcher_CloseStopsPending(t *testing.T) {
	var fired atomic.Int64
	d := NewStaleDispatcher(time.Hour, func(_ context.Context, _ string) {
		fired.Add(1)
	})
	d.Enqueue(context.Background(), "k1")
	d.Enqueue(context.Background(), "k2")
	assert.Equal(t, 2, d.PendingCount())

	d.Close()
	assert.Equal(t, 0, d.PendingCount())
	assert.Equal(t, int64(0), fired.Load())
}
