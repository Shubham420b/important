package connection

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// Store is the persistence contract the connection service relies on.
// Implemented by infra/db/store/connection.go; that's the only place
// SQL strings live. The methods accept an optional pgx.Tx so the
// orchestrator can group writes into a single transaction.
type Store interface {
	// UpsertBSSIDMapping writes the per-band BSSID arrays for the
	// given infra. Idempotent via ON CONFLICT (mac_address).
	UpsertBSSIDMapping(ctx context.Context, tx pgx.Tx, p UpsertBSSIDParams) error

	// UpdateInfrastructureStatus updates the Infrastructure row with
	// the current connection state and any optional fields present in
	// the inbound event. Optional fields are only assigned when their
	// corresponding pointer is non-nil.
	UpdateInfrastructureStatus(ctx context.Context, tx pgx.Tx, p UpdateInfraParams) error

	// UpdatePOEPower patches infra_stats_realtime.total_poe for the
	// given infra. Called only when the infra_join payload includes
	// capabilities.poe-capabilities.power-budget.
	UpdatePOEPower(ctx context.Context, tx pgx.Tx, p UpdatePOEParams) error

	// InsertConnectionHistory writes a state-change row to
	// infra_connection_history. Called only when the device's status
	// has actually changed (and not for stale_infra_join).
	InsertConnectionHistory(ctx context.Context, tx pgx.Tx, p InsertHistoryParams) error

	// DisconnectAPClients runs the AP client cascade CTE. Marks every
	// client currently associated with the AP as disconnected and
	// emits userdevice_events rows.
	DisconnectAPClients(ctx context.Context, tx pgx.Tx, deviceSerial shared.MAC) error

	// DisconnectSwitchClients runs the Switch variant. Same shape,
	// different SQL.
	DisconnectSwitchClients(ctx context.Context, tx pgx.Tx, deviceSerial shared.MAC) error
}

// UpdatePOEParams maps to the four columns in the
// infra_stats_realtime.total_poe UPDATE.
type UpdatePOEParams struct {
	OrgID       shared.OrgID
	VenueID     shared.VenueID
	InfraID     shared.InfraID
	PowerBudget int64
}

// UpsertBSSIDParams matches the columns of infra_bssid_mapping.
// BSSIDs are passed as []string so the implementation is free to
// marshal them as text[] or jsonb depending on the column type.
type UpsertBSSIDParams struct {
	OrgID        shared.OrgID
	VenueID      shared.VenueID
	InfraID      shared.InfraID
	DeviceSerial shared.MAC
	BSSIDs2G     []string
	BSSIDs5G     []string
	BSSIDs6G     []string
}

// UpdateInfraParams carries every field the Infrastructure UPDATE
// touches. Optional fields use pointer types so the implementation
// can build a dynamic SET clause without sentinel values.
type UpdateInfraParams struct {
	DeviceSerial    shared.MAC
	Status          Status
	DhcpVSI         string // empty string is treated as "do not update"
	PublicIP        string // only used when Status == connected
	Timestamp       time.Time
	LastConnectedAt *time.Time // set when current_status == connected
	LastDisconnectedAt *time.Time // set when current_status == disconnected

	// Optional pointers — nil means "skip this field".
	CertMetadata    []byte // json blob
	RebootReason    *string
	TipInfraModel   *string
}

// InsertHistoryParams maps to the infra_connection_history columns.
type InsertHistoryParams struct {
	OrgID        shared.OrgID
	VenueID      shared.VenueID
	DeviceSerial shared.MAC
	Timestamp    time.Time
	Status       Status
}
