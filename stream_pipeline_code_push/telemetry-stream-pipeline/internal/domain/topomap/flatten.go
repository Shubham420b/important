package topomap

import (
	"context"
	"sort"
	"strings"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/client"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/vendor"
)

// VendorLookup is the OUI lookup contract.
type VendorLookup interface {
	LookupByPrefix(prefix string) string
}

// InfraSnapshotStore loads (mac_address → infra_display_name).
type InfraSnapshotStore interface {
	GetInfraSnapshot(ctx context.Context) (map[string]string, error)
}

// AAADecoder is the subset of client.Service we need.
type AAADecoder interface {
	BuildAAADetails(inner client.AAAInnerPayload, eventType client.EventType) client.AAADetails
}

// Flatten explodes parent_nodes per node and enriches each (node,
// parent) edge with infra / parent_type / vendor / AAA. Nodes with
// no parents produce no rows.
func Flatten(
	msg Message,
	parentTypeByMac map[string]string,
	infraNames map[string]string,
	vendorLookup VendorLookup,
	aaa AAADecoder,
) []FlatRow {
	if len(msg.Nodes) == 0 {
		return nil
	}
	out := make([]FlatRow, 0, len(msg.Nodes))

	// Stable iteration order for deterministic output (tests).
	macs := make([]string, 0, len(msg.Nodes))
	for mac := range msg.Nodes {
		macs = append(macs, mac)
	}
	sort.Strings(macs)

	for _, macKey := range macs {
		node := msg.Nodes[macKey]
		// Node MAC keys are bare-hex on the wire; convert to colon-form.
		// Dash-formatted inputs fall through to the colon swap.
		lower := strings.ToLower(macKey)
		nodeMAC := macToColonForm(lower)
		if nodeMAC == "" {
			nodeMAC = strings.ReplaceAll(lower, "-", ":")
		}

		// AP/Switch with no parents: emit a base row so the parent_type
		// lookup can resolve it. Orphan clients are dropped.
		if len(node.ParentNodes) == 0 {
			if node.CloudHeader == nil {
				continue
			}
			row := baseRowFromNode(msg, nodeMAC, node)
			out = append(out, row)
			continue
		}

		for _, p := range node.ParentNodes {
			row := baseRowFromNode(msg, nodeMAC, node)
			row.Medium = p.Type
			row.Band = p.Band
			row.Channel = p.Channel
			row.ChannelWidth = p.ChannelWidth
			row.SSID = p.SSID
			row.RSSI = p.RSSI
			row.IPv4Address = firstNonEmpty(p.IPv4Addresses)
			row.IPv6Address = firstNonEmpty(p.IPv6Addresses)
			row.RxPhyRate = p.RxBitrate
			row.TxPhyRate = p.TxBitrate
			row.Port = p.Port
			row.VlanID = p.VlanID
			row.NetworkID = p.NetworkID
			// parent cloud-header overrides outer venue/infra.
			if p.CloudHeader != nil {
				if p.CloudHeader.Venue != nil {
					row.VenueID = *p.CloudHeader.Venue
				}
				if p.CloudHeader.Infra != nil {
					row.InfraID = *p.CloudHeader.Infra
				}
				if p.CloudHeader.NetworkID != nil && row.NetworkID == "" {
					row.NetworkID = intToString(*p.CloudHeader.NetworkID)
				}
			}
			// device_serial = parent.node_mac, lowercased, dashes+colons stripped.
			row.DeviceSerial = normalizeMAC(dashStripMAC(p.NodeMAC))
			out = append(out, row)
		}
	}

	// Inner-join on infra snapshot. Rows whose parent isn't registered
	// drop out.
	filtered := make([]FlatRow, 0, len(out))
	for _, r := range out {
		name, ok := infraNames[r.DeviceSerial]
		if !ok {
			continue
		}
		r.InfraName = name
		if pt, ok := parentTypeByMac[r.DeviceSerial]; ok {
			r.ParentType = pt
		}
		// Vendor OUI: first 6 hex chars of the row's MAC (colon-form).
		if vendorLookup != nil && len(r.MAC) >= 17 {
			prefix := strings.ToUpper(strings.ReplaceAll(r.MAC[:8], ":", ""))
			if v := vendorLookup.LookupByPrefix(prefix); v != "" {
				r.Vendor = v
			}
		}
		if aaa != nil {
			r = decorateAAA(r, aaa)
		}
		filtered = append(filtered, r)
	}
	return filtered
}

// baseRowFromNode populates node-derived fields only.
func baseRowFromNode(msg Message, nodeMAC string, node Node) FlatRow {
	row := FlatRow{
		Timestamp: msg.Timestamp,
		OrgID:     int64(msg.OrgID),
		MAC:       nodeMAC,
		Type:      node.Type,
	}
	if node.Connected > 0 {
		c := node.Connected
		row.ConnectedTime = &c
	}
	if node.AAAStats != nil {
		row.AAAServer = node.AAAStats.AAAServer
		row.AAAUsername = node.AAAStats.AAAUsername
		row.AAAReplyMsg = node.AAAStats.AAAReplyMsg
		row.AAAPort = node.AAAStats.AAAPort
		row.AAARTT = node.AAAStats.AAARTTTotal
		row.AAARadiusAttributes = node.AAAStats.AAARadiusAttributes
	}
	return row
}

// BuildParentTypeIndex maps (parent device_serial → node.type).
// Keys are bare-hex lowercase (== FlatRow.DeviceSerial form).
func BuildParentTypeIndex(msg Message) map[string]string {
	out := make(map[string]string, len(msg.Nodes))
	for macKey, node := range msg.Nodes {
		if node.Type == "" {
			continue
		}
		out[normalizeMAC(macKey)] = node.Type
	}
	return out
}

// decorateAAA invokes the existing client AAA decoder. We marshal
// the raw RadiusAttribute slice through the client package's
// AAARawAttribute shape — same on-wire form (`attr` is int, `val`
// is hex).
func decorateAAA(r FlatRow, dec AAADecoder) FlatRow {
	if len(r.AAARadiusAttributes) == 0 {
		return r
	}
	// Repackage attrs as JSON bytes and call BuildAAADetails.
	attrs := make([]map[string]any, 0, len(r.AAARadiusAttributes))
	for _, a := range r.AAARadiusAttributes {
		attrs = append(attrs, map[string]any{
			"attr": a.Attr,
			"desc": a.Desc,
			"val":  a.Val,
		})
	}
	rawJSON := encodeAttrs(attrs)
	details := dec.BuildAAADetails(client.AAAInnerPayload{
		AAARadiusAttributes: rawJSON,
	}, client.EventClientJoin)
	r.AAAServer = preferNonEmpty(r.AAAServer, details.AAAServer)
	r.AAAUsername = preferNonEmpty(r.AAAUsername, details.AAAUsername)
	r.AAAReplyMsg = preferNonEmpty(r.AAAReplyMsg, details.AAAReplyMsg)
	if details.AAAPort != nil {
		r.AAAPort = details.AAAPort
	}
	if details.AAARTT != nil {
		r.AAARTT = details.AAARTT
	}
	r.attrsDecoded = details.AAAAttributes
	r.aaaVlanID = details.AAAVlanID
	return r
}

func preferNonEmpty(existing, fallback string) string {
	if existing != "" {
		return existing
	}
	return fallback
}

// Project filters FlatRows to client-on-AP and converts each to an
// OnlineRow. Per-mac dedupe keeps the latest timestamp (ties broken
// by higher infra_id for determinism).
func Project(rows []FlatRow, siteVenueID int64) []OnlineRow {
	if len(rows) == 0 {
		return nil
	}
	byMac := make(map[string]FlatRow, len(rows))
	for _, r := range rows {
		if r.Type != "client" || r.ParentType != "AP" {
			continue
		}
		existing, ok := byMac[r.MAC]
		if !ok {
			byMac[r.MAC] = r
			continue
		}
		if r.Timestamp.After(existing.Timestamp) ||
			(r.Timestamp.Equal(existing.Timestamp) && r.InfraID > existing.InfraID) {
			byMac[r.MAC] = r
		}
	}
	out := make([]OnlineRow, 0, len(byMac))
	for _, r := range byMac {
		out = append(out, projectOne(r, siteVenueID))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].MAC < out[j].MAC })
	return out
}

func projectOne(r FlatRow, siteVenueID int64) OnlineRow {
	clientType := r.Medium
	row := OnlineRow{
		Timestamp:        r.Timestamp,
		OrgID:            r.OrgID,
		VenueID:          r.VenueID,
		SiteVenueID:      siteVenueID,
		InfraID:          r.InfraID,
		NetworkID:        r.NetworkID,
		MAC:              r.MAC,
		Type:             r.Type,
		ClientType:       clientType,
		Band:             r.Band,
		Channel:          r.Channel,
		ChannelWidth:     r.ChannelWidth,
		SSID:             r.SSID,
		RSSI:             r.RSSI,
		IPv4Address:      r.IPv4Address,
		IPv6Address:      r.IPv6Address,
		DeviceSerial:     r.DeviceSerial,
		RxPhyRate:        r.RxPhyRate,
		TxPhyRate:        r.TxPhyRate,
		Port:             r.Port,
		VlanID:           r.VlanID,
		ConnectedTime:    r.ConnectedTime,
		AAAServer:        r.AAAServer,
		AAAUsername:      r.AAAUsername,
		AAAReplyMsg:      r.AAAReplyMsg,
		AAAPort:          r.AAAPort,
		AAARTT:           r.AAARTT,
		AAAAttributes:    r.attrsDecoded,
		AAAVlanID:        r.aaaVlanID,
		MACAddress:       r.DeviceSerial,
		InfraName:        r.InfraName,
		ParentType:       r.ParentType,
		Vendor:           r.Vendor,
		EventType:        "client.join.pipeline",
		UserDeviceStatus: "connected",
	}
	return row
}

// ProjectSwitchEdges filters FlatRows to parent_type=Switch with
// type ∈ {client, AP, Switch}.
func ProjectSwitchEdges(rows []FlatRow) []SwitchEdge {
	out := make([]SwitchEdge, 0, len(rows))
	for _, r := range rows {
		if r.ParentType != "Switch" {
			continue
		}
		switch r.Type {
		case "client", "AP", "Switch":
		default:
			continue
		}
		vendor := r.Vendor
		out = append(out, SwitchEdge{
			Timestamp:    r.Timestamp,
			DeviceSerial: r.DeviceSerial,
			MAC:          r.MAC,
			Port:         r.Port,
			OrgID:        r.OrgID,
			VenueID:      r.VenueID,
			InfraID:      r.InfraID,
			Vlan:         r.VlanID,
			Vendor:       vendor,
		})
	}
	return out
}

// DefaultVendorLookup returns the package-level vendor lookup.
func DefaultVendorLookup() VendorLookup {
	return vendorAdapter{l: vendor.Default()}
}

type vendorAdapter struct {
	l *vendor.Lookup
}

func (a vendorAdapter) LookupByPrefix(prefix string) string {
	if a.l == nil {
		return ""
	}
	return a.l.LookupByPrefix(prefix)
}

var _ shared.OrgID = 0
