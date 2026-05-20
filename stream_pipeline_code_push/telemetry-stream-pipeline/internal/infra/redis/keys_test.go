package redis

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestKeySchema_Parity(t *testing.T) {
	// These exact strings are the production schema; writes and
	// reads from external producers depend on them.
	assert.Equal(t, "abc123def456", InfraMetadataKey("abc123def456"))
	assert.Equal(t, "abc123def456_stats", InfraStatsKey("abc123def456"))
	assert.Equal(t, "webhook_event_queue_42", WebhookQueueKey(42))
}
