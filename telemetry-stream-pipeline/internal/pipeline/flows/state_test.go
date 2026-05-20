package flows

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const stateAPFixture = `{
  "type": "infrastructure_state_event_message",
  "event_type": "state",
  "payload": "{\"jsonrpc\":\"2.0\",\"method\":\"state\",\"params\":{\"serial\":\"903cb3bb1da0\",\"state\":{\"unit\":{\"localtime\":1700000000,\"memory\":{\"total\":256000,\"free\":80000},\"load\":[1.5,1.2,1.0],\"cpu_load\":[42,38,30,25],\"temperature\":[55.2,54.0],\"uptime\":3600},\"radios\":[{\"band\":[[\"5g\"]],\"channel\":36,\"channel_width\":80,\"tx_power\":20},{\"band\":[[\"2g\"]],\"channel\":6,\"channel_width\":20,\"tx_power\":17}],\"interfaces\":[{\"ipv4\":{\"addresses\":[\"10.0.1.234/24\"]},\"ssids\":[{\"ssid\":\"Guest\",\"bssid\":\"aa:bb:cc:dd:ee:01\",\"band\":\"5g\",\"cloud-id\":\"abc\",\"delta_counters\":{\"tx_bytes\":100,\"rx_bytes\":200,\"tx_packets\":5,\"rx_packets\":10}}]}],\"link-state\":{\"upstream\":{\"WAN\":{\"speed\":1000}}},\"lldp-peers\":{\"upstream\":{\"WAN\":[{\"mac\":\"e4:5f:01:bb:e5:78\"}]}},\"aaa-stats\":[{\"aaa_server\":\"10.0.1.5\",\"aaa_port\":1812,\"aaa_no_response\":0,\"aaa_rtt_avg\":50}],\"healthcheck\":{\"data\":{\"interfaces\":{\"up0v0\":{\"dns\":true}}}},\"cloud-header\":{\"shasta-org\":36,\"shasta-venue\":35,\"shasta-infra\":59,\"shasta-infra-category\":1}}}}"
}`

func TestParseCGWState_Happy(t *testing.T) {
	ev, err := parseCGWState([]byte(stateAPFixture))
	require.NoError(t, err)
	require.NotNil(t, ev)

	assert.Equal(t, "903cb3bb1da0", ev.DeviceSerial.String())
	assert.Equal(t, int64(3600), ev.Uptime)
	assert.Equal(t, int64(256000), ev.Memory.Total)
	assert.Equal(t, int64(80000), ev.Memory.Free)
	assert.Equal(t, []float64{1.5, 1.2, 1.0}, ev.Load)
	assert.Equal(t, []float64{55.2, 54.0}, ev.Temperature)
	assert.Equal(t, 2, ev.NumRadios)
	assert.Equal(t, 1, ev.NumInterfaces)
	assert.Equal(t, 1, ev.NumSSIDs)
	assert.Equal(t, "10.0.1.234", ev.PrivateIP)
	assert.Equal(t, int64(1000), ev.Speed)

	assert.Contains(t, ev.Radio2GJSON, `"channel":6`)
	assert.Contains(t, ev.Radio5GJSON, `"channel":36`)

	require.Len(t, ev.SSIDStats, 1)
	s := ev.SSIDStats[0]
	assert.Equal(t, "guest", s.SSID) // SSID is lowercased
	assert.Equal(t, int64(100), s.DeltaTX)
	assert.Equal(t, int64(200), s.DeltaRX)

	require.Len(t, ev.AAA, 1)
	assert.Equal(t, "10.0.1.5", ev.AAA[0].Server)

	require.Len(t, ev.DeviceMappings, 1)
	// Python parity: device_mac=peer, connected_to_mac=local infra.
	assert.Equal(t, "e45f01bbe578", ev.DeviceMappings[0].DeviceMAC.String())
	assert.Equal(t, "903cb3bb1da0", ev.DeviceMappings[0].ConnectedToMAC.String())
	assert.Equal(t, "wan", ev.DeviceMappings[0].Port)
	// IsUplinkPort is set by the service layer, not the parser.
	assert.False(t, ev.DeviceMappings[0].IsUplinkPort)

	require.NotNil(t, ev.CloudHeader)
	require.NotNil(t, ev.CloudHeader.OrgID)
	assert.EqualValues(t, 36, *ev.CloudHeader.OrgID)
	require.NotNil(t, ev.CloudHeader.InfraCategory)
	assert.Equal(t, 1, *ev.CloudHeader.InfraCategory)
}

func TestParseCGWState_RejectsMalformed(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"empty", ``},
		{"not json", `not-json`},
		{"wrong event_type", `{"event_type":"connection","payload":"{}"}`},
		{"missing payload", `{"event_type":"state"}`},
		{"inner not json", `{"event_type":"state","payload":"not-json"}`},
		{"missing serial", `{"event_type":"state","payload":"{\"params\":{\"state\":{\"unit\":{\"localtime\":1}}}}"}`},
		{"missing localtime", `{"event_type":"state","payload":"{\"params\":{\"serial\":\"aabbccddeeff\",\"state\":{\"unit\":{}}}}"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseCGWState([]byte(tc.body))
			assert.Error(t, err)
		})
	}
}

func TestStripCIDRTrim(t *testing.T) {
	assert.Equal(t, "10.0.0.1", stripCIDR("10.0.0.1/24"))
	assert.Equal(t, "10.0.0.1", stripCIDR("10.0.0.1"))
	assert.Equal(t, "", stripCIDR(""))
}

// Newer producer revisions emit `payload` as a nested JSON OBJECT
// instead of a JSON-encoded string. The parser must accept both.
const stateObjectFormFixture = `{
  "type": "infrastructure_state_event_message",
  "event_type": "state",
  "payload": {
    "jsonrpc": "2.0",
    "method": "state",
    "params": {
      "serial": "903cb3bb1da0",
      "state": {
        "unit": {"localtime": 1700000000, "uptime": 3600, "memory": {"total": 1, "free": 1}},
        "radios": [],
        "interfaces": [],
        "cloud-header": {"shasta-org": 36, "shasta-venue": 35, "shasta-infra": 59, "shasta-infra-category": 1}
      }
    }
  }
}`

func TestParseCGWState_ObjectFormPayload(t *testing.T) {
	ev, err := parseCGWState([]byte(stateObjectFormFixture))
	require.NoError(t, err)
	require.NotNil(t, ev)
	assert.Equal(t, "903cb3bb1da0", ev.DeviceSerial.String())
	assert.Equal(t, int64(3600), ev.Uptime)
	require.NotNil(t, ev.CloudHeader)
	require.NotNil(t, ev.CloudHeader.OrgID)
	assert.EqualValues(t, 36, *ev.CloudHeader.OrgID)
}

// TestParseCGWState_SwitchPortRealtimeOriginalCaseLookup is a regression
// test for a case-mismatch bug: fillSwitchPorts lowercased the port name
// before looking it up in link-state.upstream, so speed/poe were always 0.
func TestParseCGWState_SwitchPortRealtimeOriginalCaseLookup(t *testing.T) {
	body := []byte(`{
      "type":"infrastructure_state_event_message","event_type":"state",
      "payload":"{\"jsonrpc\":\"2.0\",\"method\":\"state\",\"params\":{\"serial\":\"0ce0fc81f710\",\"state\":{\"unit\":{\"localtime\":1700000000,\"uptime\":1000},\"link-state\":{\"upstream\":{\"Ethernet4\":{\"speed\":1000,\"poe\":{\"output-power\":6183,\"output-current\":42}}}},\"lldp-peers\":{\"upstream\":{\"Ethernet4\":[{\"mac\":\"24:fe:9a:10:5f:a1\"}]}},\"cloud-header\":{\"shasta-infra-category\":2}}}}"
    }`)
	ev, err := parseCGWState(body)
	require.NoError(t, err)
	require.Len(t, ev.SwitchPortRealtime, 1)
	rt := ev.SwitchPortRealtime[0]
	assert.Equal(t, "ethernet4", rt.Port, "Port should be lowercased")
	assert.Equal(t, int64(1000), rt.Speed, "speed must be picked up via case-sensitive link-state.upstream key")
	assert.Equal(t, 6183.0, rt.OutPower)
	assert.Equal(t, 42.0, rt.OutCurrent)
}

// TestParseCGWState_LLDPParityWithPython covers the three Python-parity
// fixes in fillLinkAndLLDP:
//   - device_mac is the peer; connected_to_mac is the local infra
//   - both upstream and downstream directions are walked
//   - port name is lowercased
func TestParseCGWState_LLDPParityWithPython(t *testing.T) {
	body := []byte(`{
      "type":"infrastructure_state_event_message","event_type":"state",
      "payload":"{\"jsonrpc\":\"2.0\",\"method\":\"state\",\"params\":{\"serial\":\"0ce0fc81f710\",\"state\":{\"unit\":{\"localtime\":1700000000,\"uptime\":1000},\"link-state\":{\"upstream\":{\"Ethernet0\":{\"speed\":1000}}},\"lldp-peers\":{\"upstream\":{\"Ethernet4\":[{\"mac\":\"24:fe:9a:10:5f:a1\"}]},\"downstream\":{\"Ethernet8\":[{\"mac\":\"d4:ba:ba:a1:75:b0\"}]}},\"cloud-header\":{\"shasta-infra-category\":2}}}}"
    }`)
	ev, err := parseCGWState(body)
	require.NoError(t, err)
	require.Len(t, ev.DeviceMappings, 2, "must walk both upstream + downstream")

	// Index by peer MAC (parser order isn't guaranteed across map iteration).
	byPeer := map[string]int{}
	for i, dm := range ev.DeviceMappings {
		byPeer[dm.DeviceMAC.String()] = i
	}
	upIdx, ok := byPeer["24fe9a105fa1"]
	require.True(t, ok, "upstream peer present")
	downIdx, ok := byPeer["d4babaa175b0"]
	require.True(t, ok, "downstream peer present")

	// device_mac=peer, connected_to_mac=local infra (Python contract).
	assert.Equal(t, "0ce0fc81f710", ev.DeviceMappings[upIdx].ConnectedToMAC.String())
	assert.Equal(t, "0ce0fc81f710", ev.DeviceMappings[downIdx].ConnectedToMAC.String())

	// Port names lowercased.
	assert.Equal(t, "ethernet4", ev.DeviceMappings[upIdx].Port)
	assert.Equal(t, "ethernet8", ev.DeviceMappings[downIdx].Port)

	// Parser does not set IsUplinkPort (service does).
	assert.False(t, ev.DeviceMappings[upIdx].IsUplinkPort)
	assert.False(t, ev.DeviceMappings[downIdx].IsUplinkPort)
}
