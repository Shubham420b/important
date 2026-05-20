package config

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// allKnownEnvVars enumerates every env var the config package reads.
// Tests clear all of them before applying their own subset so that
// values leaked from the developer's shell never influence results.
var allKnownEnvVars = []string{
	// Tuning
	"BATCH_MAX_ROWS", "BATCH_MAX_AGE", "WORKER_INFLIGHT",
	"RETRY_ATTEMPTS", "RETRY_INITIAL_DELAY", "RETRY_MAX_DELAY",
	"ASSERT_ORDERING_INVARIANT", "HTTP_HEALTH_ADDR",
	"OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_INSECURE",
	"OTEL_SERVICE_NAME", "SERVICE_VERSION", "ENV", "LOG_LEVEL", "LOG_FORMAT",
	// Kafka
	"KAFKA_TYPE", "KAFKA_CLUSTER_URL", "MSK_CLUSTER_ARN", "REGION",
	"AWS_REGION", "KAFKA_GROUP_ID", "KAFKA_CLIENT_ID",
	"KAFKA_STATE_TOPIC", "KAFKA_CONNECTION_TOPIC", "KAFKA_AP_EVENTS_TOPIC",
	"KAFKA_CLOUD_EVENTS_TOPIC", "KAFKA_CLIENT_EVENTS_TOPIC",
	"INFRA_PAYLOAD_TOPIC", "INFRA_PAYLOAD_CATEGORY", "WEBHOOK_TOPIC",
	"CGW_CONNECTION_TOPIC", "CGW_TOPOLOGY_TOPIC", "CGW_CNC_TOPIC",
	"KAFKA_DLQ_TOPIC", "KAFKA_MAX_POLL_INTERVAL", "KAFKA_SESSION_TIMEOUT",
	"KAFKA_HEARTBEAT_INTERVAL", "KAFKA_FETCH_MIN_BYTES",
	"KAFKA_MAX_PARTITION_FETCH_BYTES", "KAFKA_AUTO_OFFSET_RESET",
	"KAFKA_PRODUCER_LINGER_MS", "KAFKA_PRODUCER_ACKS",
	"KAFKA_PRODUCER_COMPRESSION",
	// DB
	"DATABASE_URL", "TELEMETRY_DB_URL", "TELEMETRY_DB_NAME",
	"TELEMETRY_DB_USERNAME", "TELEMETRY_DB_PASSWORD", "TELEMETRY_DB_SSLMODE",
	"DB_POOL_MIN_CONNS", "DB_POOL_MAX_CONNS", "DB_CONNECT_TIMEOUT",
	"DB_STATEMENT_TIMEOUT", "DB_IDLE_IN_TX_TIMEOUT", "DB_HEALTHCHECK_PERIOD",
	// Redis
	"REDIS_HOST", "REDIS_PORT", "REDIS_PASSWORD", "CACHE_TYPE",
	"REDIS_DB", "REDIS_POOL_SIZE", "REDIS_MIN_IDLE_CONNS",
	"REDIS_DIAL_TIMEOUT", "REDIS_READ_TIMEOUT", "REDIS_WRITE_TIMEOUT",
	"REDIS_POOL_TIMEOUT", "REDIS_MAX_RETRIES",
	// OpenSearch
	"OPENSEARCH_ENABLED", "OPENSEARCH_HOSTS", "OPENSEARCH_USERNAME",
	"OPENSEARCH_PASSWORD", "OPENSEARCH_INDEX_REALTIME",
	"OPENSEARCH_INDEX_ORG", "OPENSEARCH_INDEX_VENUE",
	"OPENSEARCH_INDEX_COMBINED", "OPENSEARCH_BULK_SIZE",
	"OPENSEARCH_BULK_TIMEOUT", "OPENSEARCH_WORKERS",
	// Secrets
	"AWS_SECRETS_NAME",
}

// minimalEnv returns the env vars required for Load to succeed.
func minimalEnv() map[string]string {
	return map[string]string{
		"ENV":               "local",
		"KAFKA_TYPE":        "plaintext",
		"KAFKA_CLUSTER_URL": "localhost:9094",
		"KAFKA_GROUP_ID":    "telemetry-pipeline",
		"TELEMETRY_DB_URL":      "localhost:5432",
		"TELEMETRY_DB_NAME":     "telemetry",
		"TELEMETRY_DB_USERNAME": "shasta",
		"TELEMETRY_DB_PASSWORD": "shasta",
		"REDIS_HOST":     "localhost",
		"REDIS_PASSWORD": "",
		"CACHE_TYPE":     "redis",
	}
}

// setEnv clears all known env vars and applies the given overrides.
// Cleanup is automatic via t.Setenv (which also handles the unset case
// for keys absent from kv).
func setEnv(t *testing.T, kv map[string]string) {
	t.Helper()
	for _, k := range allKnownEnvVars {
		t.Setenv(k, "")
	}
	for k, v := range kv {
		t.Setenv(k, v)
	}
}

func TestLoad_MinimalLocal(t *testing.T) {
	setEnv(t, minimalEnv())

	cfg, err := Load(context.Background())
	require.NoError(t, err)
	require.NotNil(t, cfg)

	assert.Equal(t, "local", cfg.Tuning.Environment)
	assert.True(t, cfg.Tuning.IsLocal())
	assert.Equal(t, "plaintext", cfg.Kafka.Type)
	assert.Equal(t, "localhost:9094", cfg.Kafka.Brokers)
	assert.Equal(t, "connection", cfg.Kafka.ConnectionTopic)
	assert.Equal(t, "infra_realtime", cfg.Kafka.APEventsTopic)
	assert.Equal(t, "cloud_webhooks_queue", cfg.Kafka.WebhookTopic)
	assert.Contains(t, cfg.DB.DSN, "localhost:5432")
	assert.Contains(t, cfg.DB.DSN, "telemetry")
	assert.Contains(t, cfg.DB.DSN, "sslmode=require")
	assert.Equal(t, "localhost", cfg.Redis.Host)
	assert.Equal(t, 6379, cfg.Redis.Port)
	assert.False(t, cfg.Redis.UseTLS())
}

func TestLoad_AggregatesMissingRequired(t *testing.T) {
	// Only set ENV; everything else is missing.
	setEnv(t, map[string]string{"ENV": "local"})

	_, err := Load(context.Background())
	require.Error(t, err)

	msg := err.Error()
	for _, want := range []string{
		"KAFKA_TYPE",
		"KAFKA_GROUP_ID",
		"TELEMETRY_DB_URL",
		"REDIS_HOST",
	} {
		assert.Contains(t, msg, want, "expected aggregated error to mention %q", want)
	}
}

func TestKafka_MSKRequiresARNAndRegion(t *testing.T) {
	env := minimalEnv()
	env["KAFKA_TYPE"] = "msk"
	delete(env, "KAFKA_CLUSTER_URL")
	setEnv(t, env)

	_, err := Load(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "MSK_CLUSTER_ARN")
	assert.Contains(t, err.Error(), "REGION")
}

func TestKafka_RejectsUnknownType(t *testing.T) {
	env := minimalEnv()
	env["KAFKA_TYPE"] = "bogus"
	setEnv(t, env)

	_, err := Load(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "KAFKA_TYPE")
}

func TestKafka_DefaultDLQTopicDerivedFromGroup(t *testing.T) {
	setEnv(t, minimalEnv())
	cfg, err := Load(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "telemetry-pipeline.dlq", cfg.Kafka.DLQTopic)
}

func TestKafka_PollIntervalMustExceedSession(t *testing.T) {
	env := minimalEnv()
	env["KAFKA_MAX_POLL_INTERVAL"] = "10s"
	env["KAFKA_SESSION_TIMEOUT"] = "30s"
	setEnv(t, env)

	_, err := Load(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "max.poll.interval")
}

func TestRedis_TLSWhenElastiCache(t *testing.T) {
	env := minimalEnv()
	env["CACHE_TYPE"] = "aws_elasticache"
	setEnv(t, env)

	cfg, err := Load(context.Background())
	require.NoError(t, err)
	assert.True(t, cfg.Redis.UseTLS())
}

func TestDB_DirectDSNOverridesParts(t *testing.T) {
	env := minimalEnv()
	env["DATABASE_URL"] = "postgres://u:p@db:5432/x?sslmode=disable"
	delete(env, "TELEMETRY_DB_URL")
	delete(env, "TELEMETRY_DB_NAME")
	delete(env, "TELEMETRY_DB_USERNAME")
	delete(env, "TELEMETRY_DB_PASSWORD")
	setEnv(t, env)

	cfg, err := Load(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "postgres://u:p@db:5432/x?sslmode=disable", cfg.DB.DSN)
}

func TestDB_PoolBoundsValidated(t *testing.T) {
	env := minimalEnv()
	env["DB_POOL_MIN_CONNS"] = "10"
	env["DB_POOL_MAX_CONNS"] = "5"
	setEnv(t, env)

	_, err := Load(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "pool max")
}

func TestTuning_LogLevelValidated(t *testing.T) {
	env := minimalEnv()
	env["LOG_LEVEL"] = "trace"
	setEnv(t, env)

	_, err := Load(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "LOG_LEVEL")
}

func TestTuning_LogFormatValidated(t *testing.T) {
	env := minimalEnv()
	env["LOG_FORMAT"] = "yaml"
	setEnv(t, env)

	_, err := Load(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "LOG_FORMAT")
}

func TestTuning_LogFormatDefaultsToJSON(t *testing.T) {
	setEnv(t, minimalEnv())
	cfg, err := Load(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "json", cfg.Tuning.LogFormat)
}

func TestTuning_LogFormatTextAccepted(t *testing.T) {
	env := minimalEnv()
	env["LOG_FORMAT"] = "text"
	setEnv(t, env)
	cfg, err := Load(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "text", cfg.Tuning.LogFormat)
}

func TestTuning_DefaultsApplied(t *testing.T) {
	setEnv(t, minimalEnv())
	cfg, err := Load(context.Background())
	require.NoError(t, err)

	assert.Equal(t, 500, cfg.Tuning.BatchMaxRows)
	assert.Equal(t, 64, cfg.Tuning.WorkerInFlight)
	assert.Equal(t, 3, cfg.Tuning.RetryAttempts)
	assert.True(t, cfg.Tuning.AssertOrderingInvariant)
	assert.Equal(t, ":8080", cfg.Tuning.HTTPHealthAddr)
}

func TestOpenSearch_DisabledByDefault(t *testing.T) {
	setEnv(t, minimalEnv())
	cfg, err := Load(context.Background())
	require.NoError(t, err)
	assert.False(t, cfg.OpenSearch.Enabled)
}

func TestOpenSearch_RequiresHostsWhenEnabled(t *testing.T) {
	env := minimalEnv()
	env["OPENSEARCH_ENABLED"] = "true"
	setEnv(t, env)

	_, err := Load(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "OPENSEARCH_HOSTS")
}

func TestOpenSearch_HostsParsed(t *testing.T) {
	env := minimalEnv()
	env["OPENSEARCH_ENABLED"] = "true"
	env["OPENSEARCH_HOSTS"] = "https://es-1:9200, https://es-2:9200 ,"
	setEnv(t, env)

	cfg, err := Load(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []string{"https://es-1:9200", "https://es-2:9200"}, cfg.OpenSearch.Hosts)
}

func TestEnv_OptionalDurationInvalidProducesError(t *testing.T) {
	env := minimalEnv()
	env["BATCH_MAX_AGE"] = "five-seconds"
	setEnv(t, env)

	_, err := Load(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "BATCH_MAX_AGE")
}

func TestEnv_OptionalBoolAccepts(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  bool
	}{
		{"true", true}, {"True", true}, {"1", true}, {"yes", true}, {"on", true},
		{"false", false}, {"FALSE", false}, {"0", false}, {"no", false}, {"off", false},
	} {
		t.Run(tc.input, func(t *testing.T) {
			env := minimalEnv()
			env["ASSERT_ORDERING_INVARIANT"] = tc.input
			setEnv(t, env)
			cfg, err := Load(context.Background())
			require.NoError(t, err)
			assert.Equal(t, tc.want, cfg.Tuning.AssertOrderingInvariant)
		})
	}
}

func TestEnv_OptionalBoolRejectsBogus(t *testing.T) {
	env := minimalEnv()
	env["ASSERT_ORDERING_INVARIANT"] = "maybe"
	setEnv(t, env)

	_, err := Load(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "ASSERT_ORDERING_INVARIANT")
}

func TestSecrets_NoOpWhenLocal(t *testing.T) {
	t.Setenv("ENV", "local")
	// AWS_SECRETS_NAME not set; should not error.
	err := LoadSecretsIntoEnv(context.Background())
	assert.NoError(t, err)
}

func TestSecrets_RequiresNameWhenNotLocal(t *testing.T) {
	t.Setenv("ENV", "qa")
	t.Setenv("AWS_SECRETS_NAME", "")
	err := LoadSecretsIntoEnv(context.Background())
	require.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "AWS_SECRETS_NAME"))
}
