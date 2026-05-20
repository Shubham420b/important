// Package connection owns the connection-flow domain logic. The
// flow handles four CGW payload kinds: infra_join, infra_leave,
// cloud_connect_mark, cloud_disconnect_mark. Side effects span six
// Aurora tables, two Redis hash namespaces, and two outbound Kafka
// topics — see [Service.Process] for the orchestration.
package connection

import (
	"time"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/infrastructure"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// Kind discriminates the inbound payload variants we accept on the
// CGW connection topic. The string values mirror the wire format so
// they can be used as metric labels and log fields without further
// translation.
type Kind string

const (
	KindInfraJoin           Kind = "infra_join"
	KindInfraLeave          Kind = "infra_leave"
	KindCloudConnectMark    Kind = "cloud_connect_mark"
	KindCloudDisconnectMark Kind = "cloud_disconnect_mark"
	// KindCloudDisconnection is the legacy controller-mode payload
	// type. Functionally an infra_leave, but the published
	// InfraPayload carries an extra `details.cause` field that
	// downstream consumers parse.
	KindCloudDisconnection Kind = "cloud_disconnection"
)

// Status mirrors the values written to Infrastructure.status and
// {mac}_stats.infra_status.
type Status string

const (
	StatusConnected    Status = "connected"
	StatusDisconnected Status = "disconnected"
)

// Event is the typed in-memory representation produced by the parser.
// Only fields meaningful for the given Kind are populated; readers
// must check Kind before inspecting variant-specific fields.
type Event struct {
	Kind         Kind
	DeviceSerial shared.MAC
	Timestamp    time.Time
	PayloadEpoch int64 // raw epoch, in whatever unit the payload used
	Status       Status

	// CloudHeader applies to every Kind. Used to override the cached
	// Infrastructure metadata.
	CloudHeader *infrastructure.CloudHeader

	// MarkOrg/MarkVenue are populated for cloud_*_mark payloads, where
	// the broker-provided cloud-header may be absent. We store both so
	// the orchestrator can fall back from CloudHeader → mark fields.
	MarkOrg   *shared.OrgID
	MarkVenue *shared.VenueID

	// infra_join / infra_leave fields below.
	ReportedFirmware string
	PublicIP         string
	DhcpVSIJSON      string // json-encoded dict
	WifiMACs         []WifiMACEntry
	RebootReason     string
	CertMetadata     []byte // raw JSON; nil when absent
	TipCompatModel   string
	PowerBudget      *int64
}

// WifiMACEntry mirrors the inner shape of params.wifi-macaddresses
// from the connect_message_payload. Each entry carries a band tag
// (e.g. "2G", "5G", "6G") and the list of BSSIDs broadcast on that
// band.
type WifiMACEntry struct {
	Band   string
	BSSIDs []string
}

// IsCloudMark reports whether the payload is one of the lightweight
// "cloud has decided this device is up/down" markers. Cloud-mark
// events skip every step except the infra_connection_history insert.
func (e *Event) IsCloudMark() bool {
	return e.Kind == KindCloudConnectMark || e.Kind == KindCloudDisconnectMark
}

// IsConnected helps the orchestrator pick the connected/disconnected
// branch without re-comparing the Status string in three places.
func (e *Event) IsConnected() bool { return e.Status == StatusConnected }
