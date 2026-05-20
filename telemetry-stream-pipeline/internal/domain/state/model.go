// Package state owns the state-flow domain logic. The flow handles
// the "state" CGW topic: a periodic device telemetry blob containing
// CPU/memory/temperature, radio channels, network interfaces, SSIDs,
// link-state per port, LLDP peers, and AAA stats. Side effects span
// 9 Aurora tables, the device {mac}_stats Redis hash, and the
// alarm-history Redis sets used by the alerts state machine.
package state

import (
	"time"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/infrastructure"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// InfraCategory is the small int written to infrastructure metadata:
//
//	1 → AP
//	2 → Switch
//
// We keep it as an int for fidelity with the wire format; helpers
// IsAP / IsSwitch read more naturally at call sites.
type InfraCategory int

const (
	CategoryAP     InfraCategory = 1
	CategorySwitch InfraCategory = 2
)

// Event is the typed in-memory representation of one state message
// after parsing. The parser produces a fully-resolved Event; the
// service operates only on these fields and never re-reads the
// original JSON.
type Event struct {
	DeviceSerial shared.MAC
	Timestamp    time.Time
	PayloadEpoch int64
	CloudHeader  *infrastructure.CloudHeader

	// Unit metrics (state.unit.*).
	Memory       Memory
	Load         []float64 // typically 3 entries (1m, 5m, 15m loadavg)
	CPULoad      []float64 // per-core
	Temperature  []float64 // celsius, per-sensor
	Uptime       int64

	// Counts derived from the inbound message.
	NumRadios            int
	NumInterfaces        int
	NumSSIDs             int
	NumWirelessClients   int

	// Network details.
	PrivateIP        string
	Speed            int64 // Mbps; 0 when unknown
	UplinkInterface  string

	// Per-band radio config (channel/width/tx_power) extracted from
	// state.radios. Stored as raw JSON.
	Radio2GJSON string
	Radio5GJSON string
	Radio6GJSON string

	// Wire-state of links/ports + neighbor data.
	LinkStateJSON          string // entire link-state block
	LLDPPeersJSON          string // entire lldp-peers block
	ModifiedLLDPPeersJSON  string // normalized form

	// Per-SSID rows (only populated for APs).
	SSIDStats []SSIDStat

	// Per-port rows (one set used; depends on InfraCategory).
	APPorts     []APPort     // populated when category == AP
	SwitchPorts []SwitchPort // populated when category == Switch

	// Cached realtime-per-port deltas computed at parse time so the
	// store layer stays free of per-port stateful arithmetic.
	SwitchPortRealtime []SwitchPortRealtime

	// Device mapping rows derived from LLDP peers.
	DeviceMappings []DeviceMapping

	// Alert-relevant inputs that the alerts evaluator consumes.
	HealthcheckDNSUnreachable []string // up0v0 IPs reported as failing DNS
	AAA                       []AAAStat
}

// Memory is the typed state.unit.memory subobject.
type Memory struct {
	Total int64
	Free  int64
	JSON  string // verbatim JSON bytes — written to infra_stats_history.memory
}

// SSIDStat captures one row to insert into infra_ssid_stats_history.
//
// CloudID is *int64 because the column carries `int(cloud-id)` when
// the payload field is non-empty and NULL otherwise. The production
// Aurora column is BIGINT; a pointer cleanly maps a nil value to
// NULL through pgx.
type SSIDStat struct {
	SSID       string
	BSSID      string
	Band       string
	CloudID    *int64
	DeltaTX    int64
	DeltaRX    int64
	TXDropped  int64
	TXError    int64
	TXPackets  int64
	TXFailed   int64
	TXRetries  int64
	RXDropped  int64
	RXError    int64
	RXPackets  int64
	Collisions int64
}

// APPort captures one row to insert into ap_port_stats_history.
type APPort struct {
	Port           string
	DeltaTX        int64
	TXDropped      int64
	TXError        int64
	DeltaTXPackets int64
	DeltaRX        int64
	RXDropped      int64
	RXError        int64
	DeltaRXPackets int64
	Collisions     int64
}

// SwitchPort captures one row to insert into switch_port_stats_history.
type SwitchPort struct {
	Port              string
	POE               float64
	TXBytes           int64
	RXBytes           int64
	DeltaTX           int64
	DeltaRX           int64
	TXDropped         int64
	TXError           int64
	TXPackets         int64
	RXDropped         int64
	RXError           int64
	RXPackets         int64
	Collisions        int64
	DeltaTXPackets    int64
	DeltaRXPackets    int64
	LoopDetectionJSON string
	IsUplinkPort      bool
}

// SwitchPortRealtime mirrors switch_port_stats_realtime: one row per
// LLDP-detected device on a port. Replaces the prior realtime rows
// for this switch in a single transaction.
type SwitchPortRealtime struct {
	DeviceMAC  shared.MAC
	Port       string
	OutPower   float64
	OutCurrent float64
	Speed      int64
}

// DeviceMapping is one row in device_mapping. Each LLDP peer becomes
// a (device_mac, connected_to_mac, port) triple plus a flag for
// uplink direction.
type DeviceMapping struct {
	DeviceMAC      shared.MAC
	ConnectedToMAC shared.MAC
	Port           string
	IsUplinkPort   bool
}

// AAAStat is one entry from state.aaa-stats. Drives the alr_6 (no
// response) and alr_7 (slow response) alerts.
type AAAStat struct {
	Server     string // IP
	Port       int
	NoResponse int64
	RTTAvg     int64 // ms
}
