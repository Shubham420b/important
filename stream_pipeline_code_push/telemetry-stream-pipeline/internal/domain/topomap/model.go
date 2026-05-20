// Package topomap consumes cnc_res and reconciles
// device_realtime_clients_new against the full topomap snapshot.
// Go port of Spark Topology.scala's topomap path.
package topomap

import (
	"context"
	"time"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// Message is the parsed cnc_res payload.
type Message struct {
	Type           string
	InfraGroupID   int64
	SiteVenueID    shared.SiteVenueID
	OrgID          shared.OrgID
	SequenceNumber int64
	Timestamp      time.Time // microsecond epoch on the wire

	Nodes map[string]Node // keyed by node-MAC, colon-form lowercase
}

// Node is one entry in the topomap's `nodes` map. AP/Switch nodes
// carry CloudHeader; clients link via ParentNodes.
type Node struct {
	Type         string // "AP" | "Switch" | "client"
	Connected    int64  // uptime seconds (infra) / association duration (clients)
	ParentNodes  []ParentNode
	ChildNodes   []ParentNode
	AAAStats     *AAAStats
	CloudHeader  *CloudHeader
}

// ParentNode is one (child → parent) edge.
type ParentNode struct {
	NodeMAC       string
	Type          string
	Port          string
	Band          string
	Channel       *int64
	ChannelWidth  *int64
	RSSI          *int64
	SSID          string
	VlanID        *int64
	IPv4Addresses []string
	IPv6Addresses []string
	RxBitrate     *int64
	TxBitrate     *int64
	Connected     *int64
	NetworkID     string // string on wire; coerced to int at write time
	CloudHeader   *CloudHeader
}

// AAAStats mirrors `node.aaa-stats`.
type AAAStats struct {
	AAAServer            string
	AAAUsername          string
	AAAReplyMsg          string
	AAAPort              *int64
	AAARTTTotal          *int64
	AAANoResponse        *int64
	AAARejected          *int64
	AAARTTAvg            *int64
	AAARTTCount          *int64
	AAARadiusAttributes  []RadiusAttribute
}

// RadiusAttribute matches one entry in `aaa-stats.aaa_radius_attributes`.
type RadiusAttribute struct {
	Attr int    `json:"attr"`
	Desc string `json:"desc,omitempty"`
	Val  string `json:"val"`
}

// CloudHeader is the per-node tenancy envelope.
type CloudHeader struct {
	Org             *int64
	SiteVenue       *int64
	Venue           *int64
	Infra           *int64
	InfraCategory   *int64
	NetworkID       *int64
}

// FlatRow is one (node, parent) edge after exploding parent_nodes.
// MAC is colon-form lowercase; DeviceSerial is bare-hex lowercase.
type FlatRow struct {
	Timestamp     time.Time
	OrgID         int64 // from outer cloud-header
	VenueID       int64 // from parent.cloud-header.shasta-venue (NOT outer)
	InfraID       int64 // from parent.cloud-header.shasta-infra (parent AP's infra_id)
	NetworkID     string
	MAC           string // node's own MAC, colon-form lowercase
	Type          string // node.type: "AP" | "Switch" | "client"
	Medium        string // parent.type: "wireless" | "wired"
	Band          string
	Channel       *int64
	ChannelWidth  *int64
	SSID          string
	RSSI          *int64
	IPv4Address   string // element_at(parent.ipv4_addresses, 1)
	IPv6Address   string // element_at(parent.ipv6_addresses, 1)
	DeviceSerial  string // lowercase bare-hex form of parent.node_mac
	RxPhyRate     *int64
	TxPhyRate     *int64
	Port          string
	VlanID        *int64
	ConnectedTime *int64 // node.connected
	AAAServer     string
	AAAUsername   string
	AAAReplyMsg   string
	AAAPort       *int64
	AAARTT        *int64
	AAARadiusAttributes []RadiusAttribute // raw; decoded later by client.Service.BuildAAADetails

	InfraName  string // filled after infra-snapshot join
	ParentType string // filled after parent_type lookup
	Vendor     string // filled by vendor OUI lookup

	// Side-channel: decoded AAA bytes + extracted vlan_id. Consumed
	// by Project → OnlineRow.AAAAttributes / AAAVlanID.
	attrsDecoded []byte
	aaaVlanID    string
}

// OnlineRow is the per-client row after filtering to type='client' AND
// parent_type='AP'. Maps 1:1 to drcn_helper_topology.
type OnlineRow struct {
	Timestamp       time.Time
	OrgID           int64
	VenueID         int64
	SiteVenueID     int64
	InfraID         int64
	NetworkID       string // coerced to int (or NULL) at SQL bind time
	MAC             string
	Type            string // "client"
	ClientType      string // "wireless" | "wired"
	Band            string
	Channel         *int64
	ChannelWidth    *int64
	SSID            string
	RSSI            *int64
	IPv4Address     string
	IPv6Address     string
	DeviceSerial    string
	RxPhyRate       *int64
	TxPhyRate       *int64
	Port            string
	VlanID          *int64
	ConnectedTime   *int64
	AAAServer       string
	AAAUsername    string
	AAAReplyMsg     string
	AAAPort         *int64
	AAARTT          *int64
	AAAAttributes   []byte
	AAAVlanID       string // cast to int at SQL bind
	MACAddress      string // mirrors DeviceSerial
	InfraName       string
	ParentType      string // "AP"
	Vendor          string
	EventType       string // "client.join.pipeline"
	UserDeviceStatus string // "connected"
}

// SwitchEdge is one (X attached to a Switch) edge before per-mac
// aggregation.
type SwitchEdge struct {
	Timestamp    time.Time
	DeviceSerial string // parent Switch MAC, bare hex
	MAC          string // node MAC, colon form
	Port         string
	OrgID        int64
	VenueID      int64
	InfraID      int64
	Vlan         *int64
	Vendor       string
}

// DRCSnapshotRow is a row from device_realtime_clients_new for diff.
type DRCSnapshotRow struct {
	MAC          string
	DeviceSerial string
	ClientName   string
	OrgID        int64
	VenueID      int64
	InfraID      int64
	SSID         string
	Band         string
	Channel      string
	RSSI         *int64
	ClientType   string
	Vlan         *int64
	Port         string
}

// InfraSnapshotRow caches (mac_address → display_name).
type InfraSnapshotRow struct {
	MACAddress       string
	InfraDisplayName string
}

// Service is the public surface exposed to the pipeline processor.
type Service interface {
	Process(ctx context.Context, raw []byte) error
}
