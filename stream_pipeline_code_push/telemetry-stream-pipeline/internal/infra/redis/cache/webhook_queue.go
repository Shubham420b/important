package cache

import (
	"context"
	"errors"
	"strconv"

	"github.com/redis/go-redis/v9"

	infraredis "github.com/shasta-cloud/telemetry-stream-pipeline/internal/infra/redis"
)

// WebhookQueueCounter is the per-MSP queue-depth counter that gates
// webhook publishes.
//
//	key   = "webhook_event_queue_<msp_id>"
//	value = STRING decimal counter
//
// On every webhook publish attempt:
//
//	1. Read the counter; if >= cap (1000), drop and insert an error
//	   row into webhook_events instead of publishing to Kafka.
//	2. Otherwise INCRBY 1 (atomic; safe across pods) and publish.
//
// The downstream webhook-dispatcher service decrements the counter
// when it actually delivers the HTTP webhook — that side is NOT in
// this codebase. We only do the cap check + increment here.
//
// The cap (1000) is hard-coded; lifting it to config is a possible
// future change.
const webhookQueueCap int64 = 1000

// WebhookQueueCounter wraps the Redis ops. Stateless; safe for
// concurrent use.
type WebhookQueueCounter struct {
	client *infraredis.Client
}

// NewWebhookQueueCounter constructs the helper.
func NewWebhookQueueCounter(client *infraredis.Client) *WebhookQueueCounter {
	return &WebhookQueueCounter{client: client}
}

// Cap reports the configured maximum queue depth. Exposed so the
// caller can include it in the error-row payload written when a
// publish is suppressed.
func (c *WebhookQueueCounter) Cap() int64 { return webhookQueueCap }

// Reserve atomically increments the counter and returns the new
// depth. When the depth exceeds the cap, returns (depth, false, nil)
// AND rolls back the increment so subsequent reads see a stable
// value.
//
// Returns (depth, true, nil) on success; the caller should publish
// to Kafka after this returns.
//
// On Redis error returns (0, false, err) — caller decides whether
// to fail the message or fall back to the error-row insert.
func (c *WebhookQueueCounter) Reserve(ctx context.Context, mspID int64) (int64, bool, error) {
	if c == nil || c.client == nil || mspID == 0 {
		// No counter wired (tests) or msp unknown — don't gate.
		return 0, true, nil
	}
	key := infraredis.WebhookQueueKey(mspID)

	// Read first to short-circuit before incrementing (saves an
	// INCRBY round-trip when the cap is already exceeded).
	cur, err := c.client.Client.Get(ctx, key).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return 0, false, err
	}
	depth, _ := strconv.ParseInt(cur, 10, 64) // empty/Nil → 0

	if depth >= webhookQueueCap {
		return depth, false, nil
	}

	// INCR is atomic; even if multiple pods race past the read above
	// the actual increment serializes through Redis. Revert on
	// over-cap to avoid leaving a stuck +1 from a losing race.
	newDepth, err := c.client.Client.Incr(ctx, key).Result()
	if err != nil {
		return 0, false, err
	}
	if newDepth > webhookQueueCap {
		// Race: another pod pushed us past the cap. Roll back.
		_, _ = c.client.Client.Decr(ctx, key).Result()
		return newDepth, false, nil
	}
	return newDepth, true, nil
}
