package delivery

import (
	"testing"
	"time"

	gojson "github.com/goccy/go-json"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEncodeWebsocketEvent_ClientJoin(t *testing.T) {
	body, ok, err := encodeWebsocketEvent(
		WebsocketEventDetails{
			EventType:    "client.join",
			OrgID:        1309,
			VenueID:      2796,
			DeviceSerial: "aabbccddeeff",
			MAC:          "11:22:33:44:55:66",
			SSID:         "guest",
			Band:         "5g",
			Channel:      "36",
			RSSI:         -42,
			Vendor:       "Acme",
			Timestamp:    "2026-05-03 12:00:00",
		},
		WebsocketInfraMeta{InfraID: 60, InfraName: "AP-eeff", VenueName: "Lobby"},
	)
	require.NoError(t, err)
	require.True(t, ok)

	var m map[string]any
	require.NoError(t, gojson.Unmarshal(body, &m))
	assert.Equal(t, "rtp", m["id"])

	msg := m["message"].(map[string]any)
	assert.Equal(t, "UE_REALTIME_EVENT", msg["category"])

	outer := msg["data"].(map[string]any)
	assert.Equal(t, "DEVICE_CONNECT", outer["category"])

	d := outer["data"].(map[string]any)
	assert.Equal(t, "guest", d["ssid"])
	assert.Equal(t, "5g", d["band"])
	assert.Equal(t, "11:22:33:44:55:66", d["clientMac"])
	assert.Equal(t, "wireless", d["clientType"])
	assert.EqualValues(t, 60, d["infraId"])
	assert.Equal(t, "AP-eeff", d["infraName"])
	assert.Equal(t, "Lobby", d["venueName"])
}

func TestEncodeWebsocketEvent_UnsupportedTypeNoOp(t *testing.T) {
	body, ok, err := encodeWebsocketEvent(
		WebsocketEventDetails{EventType: "shasta.something_unknown"},
		WebsocketInfraMeta{},
	)
	require.NoError(t, err)
	assert.False(t, ok)
	assert.Nil(t, body)
}

func TestEncodeWebsocketEvent_StpStateChange_ReadsPayload(t *testing.T) {
	body, ok, err := encodeWebsocketEvent(
		WebsocketEventDetails{
			EventType:    "stp.state-change",
			DeviceSerial: "aa",
			PayloadJSON:  []byte(`{"port":"Ethernet1","old_state":"learning","new_state":"forwarding"}`),
		},
		WebsocketInfraMeta{},
	)
	require.NoError(t, err)
	require.True(t, ok)

	var m map[string]any
	require.NoError(t, gojson.Unmarshal(body, &m))
	d := m["message"].(map[string]any)["data"].(map[string]any)["data"].(map[string]any)
	assert.Equal(t, "Ethernet1", d["port"])
	assert.Equal(t, "learning", d["old_state"])
	assert.Equal(t, "forwarding", d["new_state"])
	assert.Equal(t, "stp", d["protocol"])
}

func TestEncodePushPayload_Critical(t *testing.T) {
	body, err := encodePushPayload(PushPayload{
		DeviceSerial: "aabbccddeeff",
		OrgID:        1309,
		OrgName:      "Acme",
		VenueID:      2796,
		VenueName:    "Lobby",
		InfraID:      60,
		InfraName:    "AP-eeff",
		Title:        "DNS Unreachable",
		Description:  "DNS server 1.1.1.1 not responding",
		Impact:       2,
		Timestamp:    time.Date(2026, 4, 30, 22, 25, 41, 188788000, time.UTC),
	})
	require.NoError(t, err)

	var m map[string]any
	require.NoError(t, gojson.Unmarshal(body, &m))
	assert.Equal(t, "DNS Unreachable", m["title"])
	assert.Equal(t, "DNS server 1.1.1.1 not responding", m["body"])

	data := m["data"].(map[string]any)
	assert.Equal(t, "infra_overview", data["category"])
	p := data["payload"].(map[string]any)
	assert.Equal(t, "Critical", p["severity"])
	assert.EqualValues(t, 60, p["infra_id"])
	assert.Equal(t, "AP-eeff", p["infra_name"])
	// Timestamp uses the tz-aware datetime form.
	assert.Equal(t, "2026-04-30 22:25:41.188788+00:00", p["timestamp"])
}

func TestEncodePushPayload_UnknownImpactReturnsNullSeverity(t *testing.T) {
	body, err := encodePushPayload(PushPayload{Impact: 99})
	require.NoError(t, err)
	var m map[string]any
	require.NoError(t, gojson.Unmarshal(body, &m))
	p := m["data"].(map[string]any)["payload"].(map[string]any)
	assert.Nil(t, p["severity"])
}
