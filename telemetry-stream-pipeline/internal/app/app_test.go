package app

import (
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/config"
)

// minimalConfig fabricates a Config that passes Validate but does not
// require any external service. Used only with SkipSubstrate=true.
func minimalConfig(t *testing.T) *config.Config {
	t.Helper()
	for _, k := range []string{
		"ENV", "KAFKA_TYPE", "KAFKA_CLUSTER_URL", "KAFKA_GROUP_ID",
		"TELEMETRY_DB_URL", "TELEMETRY_DB_NAME", "TELEMETRY_DB_USERNAME", "TELEMETRY_DB_PASSWORD",
		"REDIS_HOST", "REDIS_PASSWORD", "CACHE_TYPE",
		"DATABASE_URL", "MSK_CLUSTER_ARN", "REGION", "AWS_SECRETS_NAME",
		"OPENSEARCH_ENABLED", "OPENSEARCH_HOSTS",
		"HTTP_HEALTH_ADDR", "OTEL_EXPORTER_OTLP_ENDPOINT",
	} {
		t.Setenv(k, "")
	}
	t.Setenv("ENV", "local")
	t.Setenv("KAFKA_TYPE", "plaintext")
	t.Setenv("KAFKA_CLUSTER_URL", "localhost:9094")
	t.Setenv("KAFKA_GROUP_ID", "smoke-test")
	t.Setenv("TELEMETRY_DB_URL", "localhost:5432")
	t.Setenv("TELEMETRY_DB_NAME", "x")
	t.Setenv("TELEMETRY_DB_USERNAME", "y")
	t.Setenv("TELEMETRY_DB_PASSWORD", "z")
	t.Setenv("REDIS_HOST", "localhost")
	t.Setenv("CACHE_TYPE", "redis")
	t.Setenv("HTTP_HEALTH_ADDR", ":0")
	cfg, err := config.Load(context.Background())
	require.NoError(t, err)
	return cfg
}

func TestBuild_SkipSubstrate(t *testing.T) {
	cfg := minimalConfig(t)
	a, err := Build(context.Background(), cfg, BuildOptions{SkipSubstrate: true})
	require.NoError(t, err)
	require.NotNil(t, a)

	// Health server is reachable at /healthz, returning 503 until
	// SetLive(true). With SkipSubstrate the consumer never starts so
	// the server stays "starting".
	hs := a.HealthServer()
	require.NotNil(t, hs)
	url := "http://" + hs.Addr() + "/healthz"
	resp, err := http.Get(url) //nolint:gosec
	require.NoError(t, err)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	assert.Contains(t, string(body), "starting")

	// Shutdown should succeed and tear down the substrate-less app.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, a.Shutdown(ctx))
}

func TestBuild_RejectsNilConfig(t *testing.T) {
	_, err := Build(context.Background(), nil, BuildOptions{SkipSubstrate: true})
	assert.Error(t, err)
}

func TestSubscribedTopics_Dedups(t *testing.T) {
	cfg := minimalConfig(t)
	cfg.Kafka.ConnectionTopic = "shared"
	cfg.Kafka.StateTopic = "shared"
	cfg.Kafka.APEventsTopic = "infra_realtime"
	cfg.Kafka.CloudEventsTopic = ""
	cfg.Kafka.ClientEventsTopic = "topology"

	got := subscribedTopics(cfg)
	assert.ElementsMatch(t, []string{"shared", "infra_realtime", "topology"}, got)
}

func TestSecurityProtocolFromKafkaType(t *testing.T) {
	assert.Equal(t, "SSL", securityProtocolFromKafkaType("msk"))
	assert.Equal(t, "PLAINTEXT", securityProtocolFromKafkaType("plaintext"))
	assert.Equal(t, "PLAINTEXT", securityProtocolFromKafkaType(""))
}
