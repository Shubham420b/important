package topomap

import (
	"testing"
	"time"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/client"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// stubVendor returns "ACME Inc" for the AP prefix and "" otherwise so
// tests can assert vendor enrichment without loading the OUI table.
type stubVendor struct{}

func (stubVendor) LookupByPrefix(prefix string) string {
	// "112233" is the OUI of our wireless test client (11:22:33:...).
	// The flatten path looks up vendor by the client's own MAC prefix.
	if prefix == "112233" {
		return "ACME Inc"
	}
	return ""
}

// stubAAA passes inner.AAAServer through unchanged + reports a fixed
// vlan_id so the project step can assert the side-channel fields land
// on OnlineRow.
type stubAAA struct{}

func (stubAAA) BuildAAADetails(inner client.AAAInnerPayload, _ client.EventType) client.AAADetails {
	return client.AAADetails{
		AAAServer:     "10.0.0.99",
		AAAPort:       int64Ptr(1812),
		AAARTT:        int64Ptr(15),
		AAAUsername:   "alice",
		AAAReplyMsg:   "ok",
		AAAAttributes: []byte(`[{"attr":81,"desc":"Tunnel-Private-Group-Id","val":"100"}]`),
		AAAVlanID:     "100",
	}
}

func int64Ptr(v int64) *int64 { return &v }

// buildSampleMessage returns a Message with one AP, one client wired
// directly to the AP, and one switch with a client attached. Mirrors
// the production shape: nodes keyed by bare-hex lower MAC.
func buildSampleMessage() Message {
	ts := time.Unix(1700000000, 0).UTC()
	return Message{
		Type:           "infrastructure_group_topomap_generate_response",
		InfraGroupID:   1234,
		OrgID:          shared.OrgID(42),
		SiteVenueID:    shared.SiteVenueID(7),
		SequenceNumber: 1,
		Timestamp:      ts,
		Nodes: map[string]Node{
			"aabbccddee01": {
				Type:      "AP",
				Connected: 3600,
				CloudHeader: &CloudHeader{
					Infra: int64Ptr(1001),
					Venue: int64Ptr(50),
				},
			},
			"112233445566": {
				Type: "client",
				ParentNodes: []ParentNode{{
					NodeMAC:       "aabbccddee01",
					Type:          "wireless",
					Port:          "wlan0",
					Band:          "5G",
					Channel:       int64Ptr(36),
					ChannelWidth:  int64Ptr(80),
					SSID:          "shasta-test",
					RSSI:          int64Ptr(-55),
					VlanID:        int64Ptr(100),
					IPv4Addresses: []string{"10.0.0.5"},
					NetworkID:     "6235",
					CloudHeader: &CloudHeader{
						Infra: int64Ptr(1001),
						Venue: int64Ptr(50),
					},
				}},
				AAAStats: &AAAStats{
					AAARadiusAttributes: []RadiusAttribute{
						{Attr: 81, Desc: "Tunnel-Private-Group-Id", Val: "100"},
					},
				},
			},
			"deadbeef0001": {
				Type:      "Switch",
				Connected: 7200,
				CloudHeader: &CloudHeader{
					Infra: int64Ptr(2001),
					Venue: int64Ptr(60),
				},
			},
			"cafebabe0001": {
				Type: "client",
				ParentNodes: []ParentNode{{
					NodeMAC: "deadbeef0001",
					Type:    "wired",
					Port:    "GigabitEthernet0/1",
					VlanID:  int64Ptr(200),
					CloudHeader: &CloudHeader{
						Infra: int64Ptr(2001),
						Venue: int64Ptr(60),
					},
				}},
			},
		},
	}
}

func TestBuildParentTypeIndex(t *testing.T) {
	idx := BuildParentTypeIndex(buildSampleMessage())
	if got := idx["aabbccddee01"]; got != "AP" {
		t.Errorf("AP entry = %q, want AP", got)
	}
	if got := idx["deadbeef0001"]; got != "Switch" {
		t.Errorf("Switch entry = %q, want Switch", got)
	}
}

func TestFlatten_EnrichesAndFilters(t *testing.T) {
	msg := buildSampleMessage()
	parentType := BuildParentTypeIndex(msg)
	infraNames := map[string]string{
		"aabbccddee01": "AP-1",
		"deadbeef0001": "Switch-1",
	}
	rows := Flatten(msg, parentType, infraNames, stubVendor{}, stubAAA{})
	// Only the 2 client rows survive: AP/Switch nodes (empty
	// parent_nodes) produce base rows with empty DeviceSerial which
	// get dropped at the infra-snapshot inner join.
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2", len(rows))
	}

	var clientWireless, clientWired *FlatRow
	for i := range rows {
		r := &rows[i]
		switch r.MAC {
		case "11:22:33:44:55:66":
			clientWireless = r
		case "ca:fe:ba:be:00:01":
			clientWired = r
		}
	}
	if clientWireless == nil {
		t.Fatal("wireless client row missing")
	}
	if clientWired == nil {
		t.Fatal("wired client row missing")
	}

	// Wireless client should have parent_type=AP, vendor enriched,
	// infra_name set, AAA side-channel populated.
	if clientWireless.ParentType != "AP" {
		t.Errorf("wireless parent_type = %q", clientWireless.ParentType)
	}
	if clientWireless.InfraName != "AP-1" {
		t.Errorf("wireless infra_name = %q", clientWireless.InfraName)
	}
	if clientWireless.DeviceSerial != "aabbccddee01" {
		t.Errorf("wireless device_serial = %q", clientWireless.DeviceSerial)
	}
	if clientWireless.Vendor != "ACME Inc" {
		t.Errorf("wireless vendor = %q, want ACME Inc (from MAC prefix)", clientWireless.Vendor)
	}
	if string(clientWireless.attrsDecoded) == "" {
		t.Errorf("wireless attrs decoded is empty")
	}
	if clientWireless.aaaVlanID != "100" {
		t.Errorf("wireless aaa_vlan_id = %q, want 100", clientWireless.aaaVlanID)
	}

	// Wired client should have parent_type=Switch.
	if clientWired.ParentType != "Switch" {
		t.Errorf("wired parent_type = %q", clientWired.ParentType)
	}
	if clientWired.InfraName != "Switch-1" {
		t.Errorf("wired infra_name = %q", clientWired.InfraName)
	}
}

func TestFlatten_DropsUnknownInfra(t *testing.T) {
	msg := buildSampleMessage()
	// Remove the AP from the infra snapshot — the wireless client
	// should drop out because its parent isn't registered.
	infraNames := map[string]string{
		"deadbeef0001": "Switch-1",
	}
	rows := Flatten(msg, BuildParentTypeIndex(msg), infraNames, stubVendor{}, stubAAA{})
	for _, r := range rows {
		if r.DeviceSerial == "aabbccddee01" {
			t.Errorf("row with unregistered parent_serial leaked through: %+v", r)
		}
	}
}

func TestProject_FiltersToAPClients(t *testing.T) {
	msg := buildSampleMessage()
	infraNames := map[string]string{
		"aabbccddee01": "AP-1",
		"deadbeef0001": "Switch-1",
	}
	rows := Flatten(msg, BuildParentTypeIndex(msg), infraNames, stubVendor{}, stubAAA{})
	online := Project(rows, int64(msg.SiteVenueID))
	if len(online) != 1 {
		t.Fatalf("online rows = %d, want 1 (only the wireless client)", len(online))
	}
	got := online[0]
	if got.MAC != "11:22:33:44:55:66" {
		t.Errorf("online mac = %q", got.MAC)
	}
	if got.EventType != "client.join.pipeline" {
		t.Errorf("event_type = %q, want client.join.pipeline", got.EventType)
	}
	if got.UserDeviceStatus != "connected" {
		t.Errorf("userdevice_status = %q, want connected", got.UserDeviceStatus)
	}
	if got.ClientType != "wireless" {
		t.Errorf("client_type = %q, want wireless", got.ClientType)
	}
	if got.SiteVenueID != 7 {
		t.Errorf("site_venue_id = %d, want 7", got.SiteVenueID)
	}
	if got.AAAVlanID != "100" {
		t.Errorf("aaa_vlan_id = %q, want 100", got.AAAVlanID)
	}
	if got.MACAddress != "aabbccddee01" {
		t.Errorf("mac_address = %q, want aabbccddee01 (parent serial)", got.MACAddress)
	}
}

func TestProject_DedupesByMacKeepsLatest(t *testing.T) {
	older := FlatRow{
		Timestamp:    time.Unix(1000, 0),
		MAC:          "aa:bb:cc:dd:ee:ff",
		Type:         "client",
		ParentType:   "AP",
		InfraID:      1,
		DeviceSerial: "p1",
		Medium:       "wireless",
		Band:         "2.4G",
	}
	newer := older
	newer.Timestamp = time.Unix(2000, 0)
	newer.InfraID = 2
	newer.DeviceSerial = "p2"
	newer.Band = "5G"
	rows := []FlatRow{older, newer}
	out := Project(rows, 0)
	if len(out) != 1 {
		t.Fatalf("out = %d, want 1 (dedupe by mac)", len(out))
	}
	if out[0].InfraID != 2 || out[0].Band != "5G" {
		t.Errorf("dedupe kept stale row: %+v", out[0])
	}
}

func TestProjectSwitchEdges(t *testing.T) {
	msg := buildSampleMessage()
	infraNames := map[string]string{
		"aabbccddee01": "AP-1",
		"deadbeef0001": "Switch-1",
	}
	rows := Flatten(msg, BuildParentTypeIndex(msg), infraNames, stubVendor{}, stubAAA{})
	edges := ProjectSwitchEdges(rows)
	if len(edges) != 1 {
		t.Fatalf("edges = %d, want 1 (only the wired client)", len(edges))
	}
	if edges[0].MAC != "ca:fe:ba:be:00:01" {
		t.Errorf("edge mac = %q", edges[0].MAC)
	}
	if edges[0].DeviceSerial != "deadbeef0001" {
		t.Errorf("edge device_serial = %q", edges[0].DeviceSerial)
	}
	if edges[0].Port != "GigabitEthernet0/1" {
		t.Errorf("edge port = %q", edges[0].Port)
	}
	if edges[0].Vlan == nil || *edges[0].Vlan != 200 {
		t.Errorf("edge vlan = %v, want 200", edges[0].Vlan)
	}
}
