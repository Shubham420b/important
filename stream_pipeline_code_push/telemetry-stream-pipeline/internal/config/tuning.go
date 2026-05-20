package config

import (
	"errors"
	"strings"
	"time"
)

// Tuning collects performance and reliability knobs that are not
// specific to a single subsystem. All fields have sensible defaults;
// the operator overrides via env vars when load shape demands it.
type Tuning struct {
	// Batcher defaults applied to any infra/db batcher unless overridden
	// at the call site.
	BatchMaxRows  int
	BatchMaxAge   time.Duration

	// WorkerInFlight bounds in-flight messages per partition (channel size).
	WorkerInFlight int

	// RetryAttempts caps Transient retries in the pipeline middleware.
	RetryAttempts     int
	RetryInitialDelay time.Duration
	RetryMaxDelay     time.Duration

	// AssertOrderingInvariant enables runtime same-key concurrency check.
	// Cheap; default true. Set to false for hot prod paths after soak.
	AssertOrderingInvariant bool

	// HTTPHealthAddr is the listen address for /healthz, /readyz, /debug/pprof.
	HTTPHealthAddr string

	// OTel
	OTLPEndpoint   string
	OTLPInsecure   bool
	ServiceName    string
	ServiceVersion string
	Environment    string

	// LogLevel: debug | info | warn | error.
	LogLevel string

	// LogFormat: json (production default, machine-parseable) or
	// text (key=value lines, friendlier for local-tty inspection).
	LogFormat string
}

func loadTuning() (Tuning, error) {
	var t Tuning
	var errs []error

	if v, err := optionalInt("BATCH_MAX_ROWS", 500); err != nil {
		errs = append(errs, err)
	} else {
		t.BatchMaxRows = v
	}
	if v, err := optionalDuration("BATCH_MAX_AGE", 200*time.Millisecond); err != nil {
		errs = append(errs, err)
	} else {
		t.BatchMaxAge = v
	}
	if v, err := optionalInt("WORKER_INFLIGHT", 64); err != nil {
		errs = append(errs, err)
	} else {
		t.WorkerInFlight = v
	}
	if v, err := optionalInt("RETRY_ATTEMPTS", 3); err != nil {
		errs = append(errs, err)
	} else {
		t.RetryAttempts = v
	}
	if v, err := optionalDuration("RETRY_INITIAL_DELAY", 100*time.Millisecond); err != nil {
		errs = append(errs, err)
	} else {
		t.RetryInitialDelay = v
	}
	if v, err := optionalDuration("RETRY_MAX_DELAY", 5*time.Second); err != nil {
		errs = append(errs, err)
	} else {
		t.RetryMaxDelay = v
	}
	if v, err := optionalBool("ASSERT_ORDERING_INVARIANT", true); err != nil {
		errs = append(errs, err)
	} else {
		t.AssertOrderingInvariant = v
	}

	t.HTTPHealthAddr = optionalString("HTTP_HEALTH_ADDR", ":8080")
	t.OTLPEndpoint = optionalString("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	if v, err := optionalBool("OTEL_EXPORTER_OTLP_INSECURE", true); err != nil {
		errs = append(errs, err)
	} else {
		t.OTLPInsecure = v
	}
	t.ServiceName = optionalString("OTEL_SERVICE_NAME", "telemetry-stream-pipeline")
	t.ServiceVersion = optionalString("SERVICE_VERSION", "dev")
	t.Environment = strings.ToLower(optionalString("ENV", "local"))
	t.LogLevel = strings.ToLower(optionalString("LOG_LEVEL", "info"))
	t.LogFormat = strings.ToLower(optionalString("LOG_FORMAT", "json"))

	return t, errors.Join(errs...)
}

func (t Tuning) Validate() error {
	var errs []error
	if t.BatchMaxRows < 1 {
		errs = append(errs, errors.New("tuning: BATCH_MAX_ROWS must be >= 1"))
	}
	if t.BatchMaxAge <= 0 {
		errs = append(errs, errors.New("tuning: BATCH_MAX_AGE must be > 0"))
	}
	if t.WorkerInFlight < 1 {
		errs = append(errs, errors.New("tuning: WORKER_INFLIGHT must be >= 1"))
	}
	if t.RetryAttempts < 0 {
		errs = append(errs, errors.New("tuning: RETRY_ATTEMPTS must be >= 0"))
	}
	switch t.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		errs = append(errs, errors.New("tuning: LOG_LEVEL must be debug|info|warn|error"))
	}
	switch t.LogFormat {
	case "json", "text":
	default:
		errs = append(errs, errors.New("tuning: LOG_FORMAT must be json|text"))
	}
	return errors.Join(errs...)
}

// IsLocal reports whether the service is running in a local/dev profile.
// Used to gate AWS Secrets Manager fetching and TLS strictness.
func (t Tuning) IsLocal() bool {
	return t.Environment == "local" || t.Environment == "dev"
}
