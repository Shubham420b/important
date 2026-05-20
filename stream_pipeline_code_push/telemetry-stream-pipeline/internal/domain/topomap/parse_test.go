package topomap

import (
	"errors"
	"testing"
	"time"
)

// sampleMessageJSON is a minimal but representative cnc_res payload
// covering an AP node, a client attached to it, and the outer
// cloud-header carrying org + site-venue.
const sampleMessageJSON = `{
  "type": "infrastructure_group_topomap_generate_response",
  "cloud-header": "{\"shasta-org\":42,\"shasta-site-venue\":7}",
  "infrastructure_group_topomap_graph": {
    "type": "infrastructure_group_topomap_graph",
    "infra_group_id": 1234,
    "sequence_number": 99,
    "timestamp": 1778691600000000,
    "cloud-header": {"shasta-org": 42, "shasta-site-venue": 7},
    "nodes": {
      "aabbccddee01": {
        "type": "AP",
        "connected": 3600,
        "cloud-header": {"shasta-infra": 1001, "shasta-venue": 50},
        "parent_nodes": [],
        "child_nodes": []
      },
      "112233445566": {
        "type": "client",
        "connected": 120,
        "parent_nodes": [
          {
            "node_mac": "aabbccddee01",
            "type": "wireless",
            "port": "wlan0",
            "band": "5G",
            "channel": 36,
            "channel_width": 80,
            "rssi": -55,
            "ssid": "shasta-test",
            "rx_rate": {"bitrate": 866000},
            "tx_rate": {"bitrate": 866000},
            "vlan_id": 100,
            "network_id": "6235",
            "ipv4_addresses": ["10.0.0.5"],
            "ipv6_addresses": [],
            "connected": 120,
            "cloud-header": {
              "shasta-infra": 1001,
              "shasta-venue": 50,
              "shasta-network-id": 6235
            }
          }
        ]
      }
    }
  }
}`

func TestDecode_Happy(t *testing.T) {
	msg, err := Decode([]byte(sampleMessageJSON))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if msg.Type != expectedType {
		t.Errorf("type = %q, want %q", msg.Type, expectedType)
	}
	if msg.InfraGroupID != 1234 {
		t.Errorf("infra_group_id = %d, want 1234", msg.InfraGroupID)
	}
	if msg.SequenceNumber != 99 {
		t.Errorf("sequence_number = %d, want 99", msg.SequenceNumber)
	}
	if int64(msg.OrgID) != 42 {
		t.Errorf("org_id = %d, want 42", msg.OrgID)
	}
	if int64(msg.SiteVenueID) != 7 {
		t.Errorf("site_venue_id = %d, want 7", msg.SiteVenueID)
	}
	if got, want := msg.Timestamp.UTC(), time.UnixMicro(1778691600000000).UTC(); !got.Equal(want) {
		t.Errorf("timestamp = %v, want %v", got, want)
	}
	if len(msg.Nodes) != 2 {
		t.Fatalf("nodes = %d, want 2", len(msg.Nodes))
	}
	client, ok := msg.Nodes["112233445566"]
	if !ok {
		t.Fatal("client node missing")
	}
	if len(client.ParentNodes) != 1 {
		t.Fatalf("client parent_nodes = %d, want 1", len(client.ParentNodes))
	}
	p := client.ParentNodes[0]
	if p.NodeMAC != "aabbccddee01" {
		t.Errorf("parent.node_mac = %q", p.NodeMAC)
	}
	if p.Band != "5G" {
		t.Errorf("parent.band = %q", p.Band)
	}
	if p.NetworkID != "6235" {
		t.Errorf("parent.network_id = %q, want \"6235\"", p.NetworkID)
	}
	if p.RxBitrate == nil || *p.RxBitrate != 866000 {
		t.Errorf("rx_bitrate = %v, want 866000", p.RxBitrate)
	}
	if p.CloudHeader == nil || p.CloudHeader.Infra == nil || *p.CloudHeader.Infra != 1001 {
		t.Errorf("parent cloud-header.shasta-infra = %v, want 1001", p.CloudHeader)
	}
}

func TestDecode_IgnoredType(t *testing.T) {
	raw := []byte(`{"type": "some_other_type"}`)
	_, err := Decode(raw)
	if !errors.Is(err, ErrIgnoredType) {
		t.Fatalf("err = %v, want ErrIgnoredType", err)
	}
}

func TestDecode_Empty(t *testing.T) {
	_, err := Decode(nil)
	if err == nil {
		t.Fatal("decode(nil) = nil, want error")
	}
}

func TestDecode_NetworkID_NumericForm(t *testing.T) {
	const j = `{
		"type": "infrastructure_group_topomap_generate_response",
		"cloud-header": "{\"shasta-org\":1}",
		"infrastructure_group_topomap_graph": {
			"type":"infrastructure_group_topomap_graph",
			"infra_group_id":1,
			"sequence_number":1,
			"timestamp":1,
			"nodes": {
				"aa": {"type":"client","parent_nodes":[{"node_mac":"bb","network_id":42}]}
			}
		}
	}`
	msg, err := Decode([]byte(j))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	p := msg.Nodes["aa"].ParentNodes[0]
	if p.NetworkID != "42" {
		t.Errorf("network_id = %q, want \"42\"", p.NetworkID)
	}
}

func TestDecode_BOMTolerance(t *testing.T) {
	// Outer cloud-header prefixed with UTF-8 BOM (U+FEFF). The BOM is
	// constructed via escape so this source file itself stays BOM-free
	// (Go rejects literal BOM at column 10 of a string).
	bom := "\ufeff"
	j := `{
		"type": "infrastructure_group_topomap_generate_response",
		"cloud-header": "` + bom + `{\"shasta-org\":99,\"shasta-site-venue\":3}",
		"infrastructure_group_topomap_graph": {
			"type":"infrastructure_group_topomap_graph",
			"infra_group_id":1,"sequence_number":1,"timestamp":1,
			"nodes":{}
		}
	}`
	msg, err := Decode([]byte(j))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if int64(msg.OrgID) != 99 {
		t.Errorf("org_id = %d, want 99", msg.OrgID)
	}
}

func TestNormalizeMAC(t *testing.T) {
	cases := []struct {
		in, want string
	}{
		{"AA:BB:CC:DD:EE:FF", "aabbccddeeff"},
		{"aa-bb-cc-dd-ee-ff", "aabbccddeeff"},
		{"AABB.CCDD.EEFF", "aabbccddeeff"},
		{"aabbccddeeff", "aabbccddeeff"},
		{"", ""},
	}
	for _, tc := range cases {
		got := normalizeMAC(tc.in)
		if got != tc.want {
			t.Errorf("normalizeMAC(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestMacToColonForm(t *testing.T) {
	if got := macToColonForm("aabbccddeeff"); got != "aa:bb:cc:dd:ee:ff" {
		t.Errorf("got %q", got)
	}
	if got := macToColonForm(""); got != "" {
		t.Errorf("empty → %q, want \"\"", got)
	}
	if got := macToColonForm("toolong-format"); got != "" {
		t.Errorf("invalid len → %q, want \"\"", got)
	}
}
