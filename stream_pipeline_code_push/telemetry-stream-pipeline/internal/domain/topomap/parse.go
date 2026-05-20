package topomap

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	gojson "github.com/goccy/go-json"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// expectedType filters cnc_res messages; everything else is dropped.
const expectedType = "infrastructure_group_topomap_generate_response"

// ErrIgnoredType is returned for messages that aren't the topomap
// response. Caller silently drops and commits.
var ErrIgnoredType = errors.New("topomap: ignored message type")

var (
	hyphenStripper = regexp.MustCompile(`-`)
	colonStripper  = regexp.MustCompile(`:`)
)

// rawEnvelope is the outer envelope. `cloud-header` is a JSON-encoded
// string, unmarshalled in a second pass.
type rawEnvelope struct {
	Type        string          `json:"type"`
	CloudHeader string          `json:"cloud-header"`
	Graph       *rawGraph       `json:"infrastructure_group_topomap_graph"`
}

type rawGraph struct {
	Type           string              `json:"type"`
	InfraGroupID   int64               `json:"infra_group_id"`
	SequenceNumber int64               `json:"sequence_number"`
	Timestamp      int64               `json:"timestamp"`
	Nodes          map[string]rawNode  `json:"nodes"`
	CloudHeader    *rawInnerCloudHdr   `json:"cloud-header"`
}

type rawInnerCloudHdr struct {
	Org       *int64 `json:"shasta-org"`
	SiteVenue *int64 `json:"shasta-site-venue"`
}

type rawNode struct {
	Type        string          `json:"type"`
	Connected   int64           `json:"connected"`
	Parents     []rawParent     `json:"parent_nodes"`
	Children    []rawParent     `json:"child_nodes"`
	AAAStats    *rawAAAStats    `json:"aaa-stats"`
	CloudHeader *rawNodeCloudHdr `json:"cloud-header"`
}

type rawNodeCloudHdr struct {
	Infra         *int64 `json:"shasta-infra"`
	InfraCategory *int64 `json:"shasta-infra-category"`
	Venue         *int64 `json:"shasta-venue"`
	NetworkID     *int64 `json:"shasta-network-id"`
}

type rawParent struct {
	NodeMAC       string       `json:"node_mac"`
	Type          string       `json:"type"`
	Port          string       `json:"port"`
	Band          string       `json:"band"`
	RSSI          *int64       `json:"rssi"`
	Channel       *int64       `json:"channel"`
	ChannelWidth  *int64       `json:"channel_width"`
	SSID          string       `json:"ssid"`
	RxRate        *rawRate     `json:"rx_rate"`
	TxRate        *rawRate     `json:"tx_rate"`
	VlanID        *int64       `json:"vlan_id"`
	IPv4Addresses []string     `json:"ipv4_addresses"`
	IPv6Addresses []string     `json:"ipv6_addresses"`
	Connected     *int64       `json:"connected"`
	NetworkID     rawNetworkID `json:"network_id"`
	CloudHeader   *rawNodeCloudHdr `json:"cloud-header"`
}

type rawRate struct {
	Bitrate *int64 `json:"bitrate"`
}

type rawAAAStats struct {
	AAAServer            string             `json:"aaa_server"`
	AAAUsername          string             `json:"aaa_username"`
	AAAReplyMsg          string             `json:"aaa_replymsg"`
	AAAPort              *int64             `json:"aaa_port"`
	AAANoResponse        *int64             `json:"aaa_no_response"`
	AAARejected          *int64             `json:"aaa_rejected"`
	AAARTTAvg            *int64             `json:"aaa_rtt_avg"`
	AAARTTCount          *int64             `json:"aaa_rtt_count"`
	AAARTTTotal          *int64             `json:"aaa_rtt_total"`
	AAARadiusAttributes  []RadiusAttribute  `json:"aaa_radius_attributes"`
}

// rawNetworkID accepts both string ("6235") and number forms.
type rawNetworkID string

func (n *rawNetworkID) UnmarshalJSON(b []byte) error {
	if len(b) == 0 || string(b) == "null" {
		*n = ""
		return nil
	}
	// String form
	if b[0] == '"' {
		var s string
		if err := gojson.Unmarshal(b, &s); err != nil {
			return err
		}
		*n = rawNetworkID(s)
		return nil
	}
	// Number form
	*n = rawNetworkID(strings.TrimSpace(string(b)))
	return nil
}

// Decode parses the cnc_res payload. Returns ErrIgnoredType for
// non-topomap-response messages.
//
// Timestamp is microsecond epoch (CGW convention; matches our other
// pipeline paths). Spark divided by 1e6 which produced wrong units;
// we use UnixMicro.
func Decode(raw []byte) (Message, error) {
	if len(raw) == 0 {
		return Message{}, errors.New("topomap: empty payload")
	}
	var env rawEnvelope
	if err := gojson.Unmarshal(raw, &env); err != nil {
		return Message{}, fmt.Errorf("topomap: outer envelope: %w", err)
	}
	if env.Type != expectedType {
		return Message{}, ErrIgnoredType
	}
	if env.Graph == nil {
		return Message{}, errors.New("topomap: missing infrastructure_group_topomap_graph")
	}

	// Outer cloud-header is a JSON-encoded string. Strip leading BOM
	// defensively — some producers prepend U+FEFF.
	outerHdr := rawInnerCloudHdr{}
	if env.CloudHeader != "" {
		s := strings.TrimLeft(env.CloudHeader, "\ufeff")
		if err := gojson.Unmarshal([]byte(s), &outerHdr); err != nil {
			return Message{}, fmt.Errorf("topomap: outer cloud-header: %w", err)
		}
	}

	// Prefer outer; fall back to graph.cloud-header.
	hdr := outerHdr
	if hdr.Org == nil && env.Graph.CloudHeader != nil {
		hdr = *env.Graph.CloudHeader
	}

	msg := Message{
		Type:           env.Type,
		InfraGroupID:   env.Graph.InfraGroupID,
		SequenceNumber: env.Graph.SequenceNumber,
		Timestamp:      time.UnixMicro(env.Graph.Timestamp),
		Nodes:          make(map[string]Node, len(env.Graph.Nodes)),
	}
	if hdr.Org != nil {
		msg.OrgID = shared.OrgID(*hdr.Org)
	}
	if hdr.SiteVenue != nil {
		msg.SiteVenueID = shared.SiteVenueID(*hdr.SiteVenue)
	}

	for mac, rn := range env.Graph.Nodes {
		n := Node{
			Type:      rn.Type,
			Connected: rn.Connected,
		}
		if rn.AAAStats != nil {
			n.AAAStats = &AAAStats{
				AAAServer:           rn.AAAStats.AAAServer,
				AAAUsername:         rn.AAAStats.AAAUsername,
				AAAReplyMsg:         rn.AAAStats.AAAReplyMsg,
				AAAPort:             rn.AAAStats.AAAPort,
				AAARTTTotal:         rn.AAAStats.AAARTTTotal,
				AAANoResponse:       rn.AAAStats.AAANoResponse,
				AAARejected:         rn.AAAStats.AAARejected,
				AAARTTAvg:           rn.AAAStats.AAARTTAvg,
				AAARTTCount:         rn.AAAStats.AAARTTCount,
				AAARadiusAttributes: rn.AAAStats.AAARadiusAttributes,
			}
		}
		if rn.CloudHeader != nil {
			n.CloudHeader = &CloudHeader{
				Infra:         rn.CloudHeader.Infra,
				InfraCategory: rn.CloudHeader.InfraCategory,
				Venue:         rn.CloudHeader.Venue,
				NetworkID:     rn.CloudHeader.NetworkID,
			}
		}
		n.ParentNodes = convertParents(rn.Parents)
		n.ChildNodes = convertParents(rn.Children)
		msg.Nodes[mac] = n
	}
	return msg, nil
}

func convertParents(in []rawParent) []ParentNode {
	if len(in) == 0 {
		return nil
	}
	out := make([]ParentNode, len(in))
	for i, p := range in {
		out[i] = ParentNode{
			NodeMAC:       p.NodeMAC,
			Type:          p.Type,
			Port:          p.Port,
			Band:          p.Band,
			RSSI:          p.RSSI,
			Channel:       p.Channel,
			ChannelWidth:  p.ChannelWidth,
			SSID:          p.SSID,
			VlanID:        p.VlanID,
			IPv4Addresses: p.IPv4Addresses,
			IPv6Addresses: p.IPv6Addresses,
			Connected:     p.Connected,
			NetworkID:     string(p.NetworkID),
		}
		if p.RxRate != nil {
			out[i].RxBitrate = p.RxRate.Bitrate
		}
		if p.TxRate != nil {
			out[i].TxBitrate = p.TxRate.Bitrate
		}
		if p.CloudHeader != nil {
			out[i].CloudHeader = &CloudHeader{
				Infra:         p.CloudHeader.Infra,
				InfraCategory: p.CloudHeader.InfraCategory,
				Venue:         p.CloudHeader.Venue,
				NetworkID:     p.CloudHeader.NetworkID,
			}
		}
	}
	return out
}

// normalizeMAC returns the lowercase bare-hex form. Tolerates dash,
// colon, dot, or no-separator inputs.
func normalizeMAC(s string) string {
	if s == "" {
		return ""
	}
	s = strings.ToLower(s)
	// Allocation-free when the input already has no separators.
	hasSep := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == ':' || c == '-' || c == '.' {
			hasSep = true
			break
		}
	}
	if !hasSep {
		return s
	}
	b := make([]byte, 0, 12)
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == ':' || c == '-' || c == '.' {
			continue
		}
		b = append(b, c)
	}
	return string(b)
}

// macToColonForm converts a bare-hex 12-char MAC to "aa:bb:cc:dd:ee:ff".
// Empty / invalid inputs return "".
func macToColonForm(bare string) string {
	if len(bare) != 12 {
		return ""
	}
	var b strings.Builder
	b.Grow(17)
	for i := 0; i < 12; i += 2 {
		if i > 0 {
			b.WriteByte(':')
		}
		b.WriteByte(bare[i])
		b.WriteByte(bare[i+1])
	}
	return b.String()
}

// dashStripMAC removes dashes, lowercases. Keeps colons.
func dashStripMAC(s string) string {
	return strings.ToLower(hyphenStripper.ReplaceAllString(s, ""))
}

// firstNonEmpty returns the first non-empty element or "".
func firstNonEmpty(arr []string) string {
	for _, v := range arr {
		if v != "" {
			return v
		}
	}
	return ""
}

// parseNetworkIDToInt coerces a string network_id to *int64. Returns
// nil for "" or unparseable input.
func parseNetworkIDToInt(s string) *int64 {
	if s == "" {
		return nil
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return nil
	}
	return &v
}

// intToString renders an int64 as decimal.
func intToString(v int64) string {
	return strconv.FormatInt(v, 10)
}

// encodeAttrs marshals v as JSON bytes.
func encodeAttrs(v any) []byte {
	b, _ := gojson.Marshal(v)
	return b
}

var _ = colonStripper
