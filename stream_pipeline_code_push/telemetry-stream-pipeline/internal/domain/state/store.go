package state

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// Store is the persistence contract for the state flow. The
// implementation lives in infra/db/store/state.go and owns every SQL
// string that touches the state-related tables.
//
// Method names map 1:1 to the seven write operations performed:
//
//	infra_stats_history          → InsertInfraStatsHistory
//	infra_stats_realtime         → UpsertInfraStatsRealtime
//	device_mapping               → UpsertDeviceMapping
//	"Infrastructure" (radios+ip) → UpdateInfrastructureRadios
//	infra_ssid_stats_history     → BulkInsertSSIDStats
//	switch_port_stats_history    → BulkInsertSwitchPortStats
//	switch_port_stats_realtime   → ReplaceSwitchPortRealtime
//	ap_port_stats_history        → BulkInsertAPPortStats
type Store interface {
	InsertInfraStatsHistory(ctx context.Context, tx pgx.Tx, p InfraStatsRow) error
	UpsertInfraStatsRealtime(ctx context.Context, tx pgx.Tx, p InfraStatsRealtimeRow) error
	UpsertDeviceMapping(ctx context.Context, tx pgx.Tx, rows []DeviceMappingRow) error
	UpdateInfrastructureRadios(ctx context.Context, tx pgx.Tx, p UpdateInfraRadiosParams) error
	BulkInsertSSIDStats(ctx context.Context, tx pgx.Tx, rows []SSIDStatRow) error
	BulkInsertAPPortStats(ctx context.Context, tx pgx.Tx, rows []APPortStatRow) error
	BulkInsertSwitchPortStats(ctx context.Context, tx pgx.Tx, rows []SwitchPortStatRow) error
	// ReplaceSwitchPortRealtime runs the two-statement pattern:
	//
	//	DELETE FROM switch_port_stats_realtime
	//	  WHERE timestamp < $before AND switch_mac = $mac;
	//	INSERT INTO switch_port_stats_realtime ... VALUES (...)
	//
	// `before` is the current message's payload timestamp; the DELETE
	// only purges rows STRICTLY OLDER than it (strict `<`). Rows with
	// equal or later timestamp are preserved.
	ReplaceSwitchPortRealtime(ctx context.Context, tx pgx.Tx, switchMAC shared.MAC, before time.Time, rows []SwitchPortRealtimeRow) error
}

// InfraStatsRow maps to the infra_stats_history insert. The Memory
// field carries the JSON bytes; we keep it as []byte so the
// implementation can choose between json/jsonb depending on the
// column type without re-marshalling.
type InfraStatsRow struct {
	OrgID                       shared.OrgID
	VenueID                     shared.VenueID
	InfraID                     shared.InfraID
	InfraCategory               int
	DeviceSerial                shared.MAC
	PrivateIP                   string
	Load                        []float64
	MemoryJSON                  []byte
	Uptime                      int64
	UptimeDelta                 int64
	CPULoad                     []float64
	Temperature                 []float64
	NumRadios                   int
	NumInterfaces               int
	NumSSIDs                    int
	NumWirelessConnectedClients int
	Timestamp                   time.Time
}

// InfraStatsRealtimeRow maps to the infra_stats_realtime upsert.
// Temperature is a single float (temperature[0]); a missing value
// writes 0.0.
type InfraStatsRealtimeRow struct {
	OrgID                shared.OrgID
	VenueID              shared.VenueID
	InfraID              shared.InfraID
	InfraCategory        int
	DeviceSerial         shared.MAC
	Temperature          float64
	LinkStateJSON        []byte
	LLDPPeersJSON        []byte
	ModifiedLLDPPeersJSON []byte
	Speed                int64
	Timestamp            time.Time
}

// DeviceMappingRow maps to one device_mapping upsert.
type DeviceMappingRow struct {
	DeviceMAC      shared.MAC
	ConnectedToMAC shared.MAC
	Port           string
	Timestamp      time.Time
	IsUplinkPort   bool
}

// UpdateInfraRadiosParams updates the per-band radio columns and
// uptime_reported on the Infrastructure row.
type UpdateInfraRadiosParams struct {
	DeviceSerial shared.MAC
	PrivateIP    string
	Radio2GJSON  []byte
	Radio5GJSON  []byte
	Radio6GJSON  []byte
	Uptime       int64
}

// SSIDStatRow maps to one row in infra_ssid_stats_history.
type SSIDStatRow struct {
	OrgID      shared.OrgID
	VenueID    shared.VenueID
	InfraID    shared.InfraID
	MACAddress shared.MAC
	Timestamp  time.Time
	SSID       string
	BSSID      string
	Band       string
	// CloudID is *int64 — nil means NULL in DB. Set when the
	// payload's cloud-id is non-empty.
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

// APPortStatRow maps to one row in ap_port_stats_history.
type APPortStatRow struct {
	OrgID          shared.OrgID
	VenueID        shared.VenueID
	InfraID        shared.InfraID
	MACAddress     shared.MAC
	Timestamp      time.Time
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

// SwitchPortStatRow maps to one row in switch_port_stats_history.
type SwitchPortStatRow struct {
	OrgID             shared.OrgID
	VenueID           shared.VenueID
	InfraID           shared.InfraID
	MACAddress        shared.MAC
	Timestamp         time.Time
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
	LoopDetectionJSON []byte
	IsUplinkPort      bool
}

// SwitchPortRealtimeRow maps to one row in switch_port_stats_realtime.
type SwitchPortRealtimeRow struct {
	DeviceMAC  shared.MAC
	SwitchMAC  shared.MAC
	Timestamp  time.Time
	Port       string
	OutPower   float64
	OutCurrent float64
	Speed      int64
}
