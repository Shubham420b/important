//go:build integration

package redis

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/testcontainers/testcontainers-go/wait"
)

func startRedis(t *testing.T) (string, int) {
	t.Helper()
	ctx := context.Background()
	c, err := tcredis.Run(ctx, "redis:7-alpine",
		testcontainers.WithWaitStrategy(
			wait.ForLog("Ready to accept connections").
				WithStartupTimeout(60*time.Second),
		),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Terminate(ctx) })
	host, err := c.Host(ctx)
	require.NoError(t, err)
	port, err := c.MappedPort(ctx, "6379/tcp")
	require.NoError(t, err)
	return host, port.Int()
}

func newTestClient(t *testing.T, host string, port int) *Client {
	t.Helper()
	cli, err := New(context.Background(), Config{
		Host:         host,
		Port:         port,
		DB:           0,
		PoolSize:     5,
		DialTimeout:  10 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
		PoolTimeout:  3 * time.Second,
		MaxRetries:   2,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

func TestClient_PingAndHealth(t *testing.T) {
	host, port := startRedis(t)
	c := newTestClient(t, host, port)
	pr := c.Probe()
	assert.Equal(t, "redis", pr.Name())
	assert.NoError(t, pr.Check(context.Background()))
}

func TestHashRoundTrip(t *testing.T) {
	host, port := startRedis(t)
	c := newTestClient(t, host, port)
	ctx := context.Background()

	mac := "aabbccddeeff"
	require.NoError(t, c.HSetMap(ctx, InfraMetadataKey(mac), map[string]string{
		"org_id":   "100",
		"venue_id": "200",
		"is_stale": "false",
	}))

	got, ok, err := c.HGetAll(ctx, InfraMetadataKey(mac))
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, "100", got["org_id"])
	assert.Equal(t, "200", got["venue_id"])
	assert.Equal(t, "false", got["is_stale"])

	require.NoError(t, c.HSetField(ctx, InfraMetadataKey(mac), "is_stale", "true"))
	v, ok, err := c.HGetField(ctx, InfraMetadataKey(mac), "is_stale")
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, "true", v)
}

func TestHash_MissReturnsFalse(t *testing.T) {
	host, port := startRedis(t)
	c := newTestClient(t, host, port)
	ctx := context.Background()

	got, ok, err := c.HGetAll(ctx, "does-not-exist")
	require.NoError(t, err)
	assert.False(t, ok)
	assert.Empty(t, got)

	v, ok, err := c.HGetField(ctx, "does-not-exist", "field")
	require.NoError(t, err)
	assert.False(t, ok)
	assert.Empty(t, v)
}

func TestIncrBy_WebhookQueue(t *testing.T) {
	host, port := startRedis(t)
	c := newTestClient(t, host, port)
	ctx := context.Background()

	key := WebhookQueueKey(42)
	v, err := c.IncrBy(ctx, key, 1)
	require.NoError(t, err)
	assert.Equal(t, int64(1), v)
	v, err = c.IncrBy(ctx, key, 5)
	require.NoError(t, err)
	assert.Equal(t, int64(6), v)
}

func TestStatsKey_ExternalCompat(t *testing.T) {
	host, port := startRedis(t)
	c := newTestClient(t, host, port)
	ctx := context.Background()

	mac := "aabbccddeeff"
	// Write under the canonical key directly.
	require.NoError(t, c.Client.HSet(ctx, mac+"_stats", "infra_status", "connected").Err())

	// Verify our helper resolves the same key.
	got, ok, err := c.HGetField(ctx, InfraStatsKey(mac), "infra_status")
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, "connected", got)
}
