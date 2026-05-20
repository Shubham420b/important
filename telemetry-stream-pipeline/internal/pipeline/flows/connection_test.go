package flows

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/connection"
)

// Fixture helpers — keep payloads inline so a reader can reason
// about the parser's behavior without jumping files. The values
// match the CGW simulator fixtures.

const infraJoinFixture = `{
  "type": "infra_join",
  "infra_group_id": 200,
  "infra_group_infra": "aa-aa-aa-aa-aa-aa",
  "infra_public_ip": "203.0.113.60:55555",
  "reporter_shard_id": 1,
  "connect_message_payload": "{\"jsonrpc\":\"2.0\",\"method\":\"connect\",\"params\":{\"serial\":\"d4baba a13cc0\",\"firmware\":\"OpenWrt 23.05\",\"reason\":\"reboot\",\"capabilities\":{\"compatible\":\"cig_wf188n\",\"poe-capabilities\":{\"power-budget\":60}},\"dhcp-vsi\":{\"up0v0\":{\"value\":\"0xdeadbeef\",\"vendor\":\"acme\"}},\"wifi-macaddresses\":{\"wifi-macaddresses\":[{\"band\":[[\"5G\"]],\"bssids\":[\"d6:ba:ba:a1:3c:c2\"]},{\"band\":[[\"2G\"]],\"bssids\":[\"d6:ba:ba:a1:3c:c3\"]}]}}}",
  "cloud-header": "{\"shasta-org\":1,\"shasta-venue\":2,\"shasta-infra\":3,\"shasta-infra-category\":1,\"shasta-site-venue\":2}",
  "timestamp": 1700000000123456
}`

const infraLeaveFixture = `{
  "type": "infra_leave",
  "infra_group_id": 200,
  "infra_group_infra": "d4-ba-ba-a1-3c-c0",
  "reporter_shard_id": 0,
  "cloud-header": "{\"shasta-org\":1,\"shasta-venue\":2,\"shasta-infra\":3,\"shasta-infra-category\":1}",
  "timestamp": 1700000000999999
}`

const cloudConnectMarkFixture = `{
  "type": "cloud_connect_mark",
  "infra_group_infra": "d4-ba-ba-a1-3c-c0",
  "orgId": 100,
  "venueId": 200,
  "timestamp": 1700000000000000
}`

const cloudDisconnectMarkFixture = `{
  "type": "cloud_disconnect_mark",
  "infra_group_infra": "d4-ba-ba-a1-3c-c0",
  "orgId": 100,
  "venueId": 200,
  "timestamp": 1700000000000000
}`

func TestParseCGW_InfraJoin(t *testing.T) {
	ev, err := parseCGWConnection([]byte(infraJoinFixture))
	require.NoError(t, err)
	assert.Equal(t, connection.KindInfraJoin, ev.Kind)
	assert.Equal(t, connection.StatusConnected, ev.Status)
	assert.Equal(t, "aaaaaaaaaaaa", ev.DeviceSerial.String())
	assert.Equal(t, "OpenWrt 23.05", ev.ReportedFirmware)
	assert.Equal(t, "reboot", ev.RebootReason)
	assert.Equal(t, "cig_wf188n", ev.TipCompatModel)
	require.NotNil(t, ev.PowerBudget)
	assert.Equal(t, int64(60), *ev.PowerBudget)
	assert.Equal(t, "203.0.113.60", ev.PublicIP)

	// dhcp-vsi normalized: 0xdeadbeef → deadbeef.
	assert.Contains(t, ev.DhcpVSIJSON, "deadbeef")
	assert.NotContains(t, ev.DhcpVSIJSON, "0xdeadbeef")

	require.Len(t, ev.WifiMACs, 2)
	bands := []string{ev.WifiMACs[0].Band, ev.WifiMACs[1].Band}
	assert.ElementsMatch(t, []string{"2G", "5G"}, bands)

	require.NotNil(t, ev.CloudHeader)
	require.NotNil(t, ev.CloudHeader.OrgID)
	assert.EqualValues(t, 1, *ev.CloudHeader.OrgID)
}

func TestParseCGW_InfraLeave(t *testing.T) {
	ev, err := parseCGWConnection([]byte(infraLeaveFixture))
	require.NoError(t, err)
	assert.Equal(t, connection.KindInfraLeave, ev.Kind)
	assert.Equal(t, connection.StatusDisconnected, ev.Status)
	assert.Empty(t, ev.WifiMACs)
	assert.Empty(t, ev.PublicIP)
}

func TestParseCGW_CloudConnectMark(t *testing.T) {
	ev, err := parseCGWConnection([]byte(cloudConnectMarkFixture))
	require.NoError(t, err)
	assert.Equal(t, connection.KindCloudConnectMark, ev.Kind)
	assert.True(t, ev.IsCloudMark())
	require.NotNil(t, ev.MarkOrg)
	require.NotNil(t, ev.MarkVenue)
	assert.EqualValues(t, 100, *ev.MarkOrg)
	assert.EqualValues(t, 200, *ev.MarkVenue)
}

func TestParseCGW_CloudDisconnectMark(t *testing.T) {
	ev, err := parseCGWConnection([]byte(cloudDisconnectMarkFixture))
	require.NoError(t, err)
	assert.Equal(t, connection.KindCloudDisconnectMark, ev.Kind)
	assert.True(t, ev.IsCloudMark())
	assert.Equal(t, connection.StatusDisconnected, ev.Status)
}

func TestParseCGW_TopomapAlias(t *testing.T) {
	const fix = `{"type":"topomap_infra_join","infra_group_infra":"aabbcc112233","timestamp":1700000000,"connect_message_payload":"{\"params\":{}}"}`
	ev, err := parseCGWConnection([]byte(fix))
	require.NoError(t, err)
	assert.Equal(t, connection.KindInfraJoin, ev.Kind)
}

func TestParseCGW_RejectsMalformed(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"empty", ``},
		{"not json", `not-json`},
		{"missing type", `{"infra_group_infra":"aa","timestamp":1}`},
		{"missing mac", `{"type":"infra_leave","timestamp":1}`},
		{"missing timestamp", `{"type":"infra_leave","infra_group_infra":"aabbccddeeff"}`},
		{"bad mac", `{"type":"infra_leave","infra_group_infra":"zzzz","timestamp":1}`},
		{"bad inner json", `{"type":"infra_join","infra_group_infra":"aabbccddeeff","timestamp":1,"connect_message_payload":"not json"}`},
		{"unknown type", `{"type":"meow","infra_group_infra":"aabbccddeeff","timestamp":1}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseCGWConnection([]byte(tc.body))
			assert.Error(t, err)
		})
	}
}

func TestParsePublicIP(t *testing.T) {
	cases := map[string]string{
		"":                            "",
		"abc@1.2.3.4:5678":            "1.2.3.4",
		"1.2.3.4:5678":                "1.2.3.4",
		"1.2.3.4":                     "1.2.3.4",
		"abc@1.2.3.4":                 "1.2.3.4",
		"abc@2401:4900:7c2b::1:443":   "2401",
	}
	for in, want := range cases {
		assert.Equal(t, want, parsePublicIP(in), "input=%q", in)
	}
}

func TestParseCloudHeader_StringForm(t *testing.T) {
	body := []byte(`{"cloud-header":"{\"shasta-org\":42,\"shasta-venue\":7}"}`)
	h, err := parseCloudHeader(body)
	require.NoError(t, err)
	require.NotNil(t, h)
	require.NotNil(t, h.OrgID)
	require.NotNil(t, h.VenueID)
	assert.EqualValues(t, 42, *h.OrgID)
	assert.EqualValues(t, 7, *h.VenueID)
}

func TestParseCloudHeader_ObjectForm(t *testing.T) {
	body := []byte(`{"cloud-header":{"shasta-org":3}}`)
	h, err := parseCloudHeader(body)
	require.NoError(t, err)
	require.NotNil(t, h)
	require.NotNil(t, h.OrgID)
	assert.EqualValues(t, 3, *h.OrgID)
}

func TestParseCloudHeader_AbsentReturnsNil(t *testing.T) {
	h, err := parseCloudHeader([]byte(`{}`))
	require.NoError(t, err)
	assert.Nil(t, h)
}

func TestNormalizeDhcpVSIStripsHexPrefix(t *testing.T) {
	const fix = `{"type":"infra_join","infra_group_infra":"aabbccddeeff","timestamp":1,"connect_message_payload":"{\"params\":{\"dhcp-vsi\":{\"up0v0\":{\"value\":\"0xCAFEBABE\",\"v\":\"x\"}}}}"}`
	ev, err := parseCGWConnection([]byte(fix))
	require.NoError(t, err)
	assert.Contains(t, ev.DhcpVSIJSON, "CAFEBABE")
	assert.NotContains(t, ev.DhcpVSIJSON, "0xCAFEBABE")
}

// Newer simulator/producer revisions emit connect_message_payload as
// a nested JSON OBJECT instead of a JSON-encoded string. The parser
// must accept both — the legacy string form is still in use upstream.
const infraJoinObjectFormFixture = `{
  "type": "infra_join",
  "infra_group_id": 200,
  "infra_group_infra": "d4-ba-ba-a1-3c-c0",
  "infra_public_ip": "122.176.39.60:55555",
  "reporter_shard_id": 1,
  "connect_message_payload": {
    "jsonrpc": "2.0",
    "method": "connect",
    "params": {
      "serial": "d4baba a13cc0",
      "firmware": "OpenWrt 23.05",
      "reason": "reboot",
      "capabilities": {
        "compatible": "cig_wf188n",
        "poe-capabilities": {"power-budget": 60}
      },
      "dhcp-vsi": {"up0v0": {"value": "0xdeadbeef", "vendor": "acme"}},
      "wifi-macaddresses": {
        "wifi-macaddresses": [
          {"band": [["5G"]], "bssids": ["d6:ba:ba:a1:3c:c2"]},
          {"band": [["2G"]], "bssids": ["d6:ba:ba:a1:3c:c3"]}
        ]
      }
    }
  },
  "cloud-header": "{\"shasta-org\":1,\"shasta-venue\":2,\"shasta-infra\":3,\"shasta-infra-category\":1,\"shasta-site-venue\":2}",
  "timestamp": 1700000000123456
}`

func TestParseCGW_InfraJoin_ObjectFormConnectPayload(t *testing.T) {
	ev, err := parseCGWConnection([]byte(infraJoinObjectFormFixture))
	require.NoError(t, err)
	// Same assertions as the string-form test — the only thing that
	// changed upstream is the envelope shape, not the inner content.
	assert.Equal(t, connection.KindInfraJoin, ev.Kind)
	assert.Equal(t, connection.StatusConnected, ev.Status)
	assert.Equal(t, "d4babaa13cc0", ev.DeviceSerial.String())
	assert.Equal(t, "OpenWrt 23.05", ev.ReportedFirmware)
	assert.Equal(t, "reboot", ev.RebootReason)
	assert.Equal(t, "cig_wf188n", ev.TipCompatModel)
	require.NotNil(t, ev.PowerBudget)
	assert.Equal(t, int64(60), *ev.PowerBudget)
	assert.Contains(t, ev.DhcpVSIJSON, "deadbeef")
	require.Len(t, ev.WifiMACs, 2)
}
