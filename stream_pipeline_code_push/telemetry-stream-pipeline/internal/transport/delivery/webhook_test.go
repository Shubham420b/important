package delivery

import (
	"testing"

	gojson "github.com/goccy/go-json"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/webhook"
)

// The webhook envelope has a strict shape that the downstream
// send-webhook router parses. The fields in `data` MUST be: org_id,
// msp_id, webhook_json, event_type — and webhook_json must be
// embedded as a nested object (not re-encoded as a string).
func TestEncodeWebhookEnvelope_Shape(t *testing.T) {
	inner := []byte(`{"type":"alarm","timestamp":"2026-05-03 12:00:00","payload":{"k":1}}`)
	env := webhook.Envelope{
		OrgID:       1309,
		MspID:       137,
		EventType:   "alarm",
		WebhookJSON: inner,
	}
	body, err := encodeWebhookEnvelope(env)
	require.NoError(t, err)

	var out map[string]any
	require.NoError(t, gojson.Unmarshal(body, &out))

	assert.Equal(t, "unknown", out["id"])
	msg := out["message"].(map[string]any)
	assert.Equal(t, "send-webhook", msg["category"])

	data := msg["data"].(map[string]any)
	assert.EqualValues(t, 1309, data["org_id"])
	assert.EqualValues(t, 137, data["msp_id"])
	assert.Equal(t, "alarm", data["event_type"])

	// webhook_json should be a nested object, not a string.
	wj, ok := data["webhook_json"].(map[string]any)
	require.True(t, ok, "webhook_json must be a nested object, got %T", data["webhook_json"])
	assert.Equal(t, "alarm", wj["type"])
	assert.Equal(t, "2026-05-03 12:00:00", wj["timestamp"])
	payload, ok := wj["payload"].(map[string]any)
	require.True(t, ok)
	assert.EqualValues(t, 1, payload["k"])
}

func TestEncodeWebhookEnvelope_RejectsInvalidJSON(t *testing.T) {
	_, err := encodeWebhookEnvelope(webhook.Envelope{
		WebhookJSON: []byte(`{"unclosed":`),
	})
	assert.Error(t, err)
}
