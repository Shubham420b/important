package delivery

import (
	"testing"
	"time"

	gojson "github.com/goccy/go-json"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/connection"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// Encoders are pure functions — we test them directly without
// spinning a kafka.Producer. The shape assertions encode the
// downstream contract; if the JSON layout drifts, downstreams break.

func TestEncodeInfraPayload_Shape(t *testing.T) {
	p := connection.InfraPayload{
		DeviceSerial:     shared.MustParseMAC("aabbccddeeff"),
		OldStatus:        connection.StatusDisconnected,
		NewStatus:        connection.StatusConnected,
		InfraID:          77,
		OrgID:            1,
		VenueID:          2,
		InfraName:        "lobby-ap-01",
		InfraType:        "AP",
		PayloadTimestamp: time.Date(2026, 4, 26, 10, 30, 0, 123456000, time.UTC),
		PayloadEpoch:     1745666400123456,
		IsStatusChanged:  true,
		ReportedFirmware: "OpenWrt 23.05",
		TipInfraModel:    "cig_wf188n",
		RebootReason:     "reboot",
	}
	body, err := encodeInfraPayload(p, "status-infrastructure")
	require.NoError(t, err)

	var got map[string]any
	require.NoError(t, gojson.Unmarshal(body, &got))

	msg, ok := got["message"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "status-infrastructure", msg["category"])
	assert.Equal(t, true, msg["isStatusChanged"])
	assert.Equal(t, "OpenWrt 23.05", msg["reported_firmware"])
	assert.Equal(t, "cig_wf188n", msg["tip_infra_model"])
	assert.Equal(t, "reboot", msg["reboot_reason"])

	data, ok := msg["data"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "aabbccddeeff", data["serialNumber"])
	assert.Equal(t, "disconnected", data["oldStatus"])
	assert.Equal(t, "connected", data["newStatus"])
	assert.EqualValues(t, 77, data["infraItemId"])
	assert.EqualValues(t, 1, data["orgId"])
	assert.EqualValues(t, 2, data["venueId"])
	assert.Equal(t, "lobby-ap-01", data["infraName"])
	assert.Equal(t, "AP", data["infraType"])
	// Tz-aware datetime form: "<...>+00:00".
	assert.Equal(t, "2026-04-26 10:30:00.123456+00:00", data["payloadTimestamp"])
	assert.EqualValues(t, 1745666400123456, data["payload_epoch"])
}

func TestEncodeAPEvent_ConnectShape(t *testing.T) {
	p := connection.APEvent{
		DeviceSerial:   shared.MustParseMAC("aabbccddeeff"),
		Timestamp:      1700000000,
		NewStatus:      connection.StatusConnected,
		InfraID:        77,
		OrgID:          1,
		VenueID:        2,
		InfraName:      "lobby-ap-01",
		InfraTypeLower: "ap",
		InfraTypeTitle: "AP",
		Description:    "The AP has established a connection to the Shasta Cloud",
		DisplayName:    "Cloud has lost connection to the AP",
		Impact:         "low",
		Category:       "alert_ack",
		AlertCode:      "alr_1",
		AlertID:        77,
	}
	body, err := encodeAPEvent(p)
	require.NoError(t, err)

	var got map[string]any
	require.NoError(t, gojson.Unmarshal(body, &got))
	// cloud_event_queue envelope shape: {id, message:{category,
	// alert_code, data:{system, payload:{...}}}}
	assert.Equal(t, "", got["id"])
	msg := got["message"].(map[string]any)
	assert.Equal(t, "alert_ack", msg["category"])
	assert.Equal(t, "alr_1", msg["alert_code"])

	data := msg["data"].(map[string]any)
	pl, ok := data["payload"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "pipeline.ap.up", pl["type"])
	assert.Equal(t, "low", pl["impact"])
	assert.Equal(t, "ap", pl["infra_category"])
	assert.Equal(t, "aabbccddeeff", pl["serial"])
	assert.Equal(t, "N0", pl["alert_type"])
}

func TestEncodeAPEvent_DisconnectFlavor(t *testing.T) {
	p := connection.APEvent{
		DeviceSerial:   shared.MustParseMAC("aabbccddeeff"),
		NewStatus:      connection.StatusDisconnected,
		InfraTypeLower: "switch",
		InfraTypeTitle: "Switch",
		Category:       "alert",
		Impact:         "medium",
		AlertCode:      "alr_1",
	}
	body, err := encodeAPEvent(p)
	require.NoError(t, err)
	var got map[string]any
	require.NoError(t, gojson.Unmarshal(body, &got))

	msg := got["message"].(map[string]any)
	data := msg["data"].(map[string]any)
	pl, _ := data["payload"].(map[string]any)
	assert.Equal(t, "pipeline.switch.down", pl["type"])
	assert.Equal(t, "medium", pl["impact"])
	assert.Equal(t, "alert", msg["category"])
}

func TestNewConnectionDelivery_Validates(t *testing.T) {
	cases := []struct {
		name string
		cfg  ConnectionDeliveryConfig
		want string
	}{
		{"missing producer", ConnectionDeliveryConfig{InfraTopic: "x", CloudEventsTopic: "y"}, "producer required"},
		{"missing infra topic", ConnectionDeliveryConfig{Producer: nil, CloudEventsTopic: "y"}, "producer required"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewConnectionDelivery(tc.cfg)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}
