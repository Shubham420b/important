package events

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// Store is the persistence contract for the events flow.
// Implementation in internal/infra/db/store/events.go.
type Store interface {
	// InsertEvent inserts a single device-anchored event row.
	// RETURNING * captures the inserted row so the caller can fan
	// out webhooks against it.
	InsertEvent(ctx context.Context, tx pgx.Tx, p EventRow) (InsertedEvent, error)

	// BulkInsertVenueEvents inserts N venue rows in one statement.
	// Returns the inserted rows for webhook fan-out.
	BulkInsertVenueEvents(ctx context.Context, tx pgx.Tx, rows []EventRow) ([]InsertedEvent, error)

	// LookupVenueNames runs the SELECT venue_id, name FROM "Venue"
	// WHERE venue_id = ANY($1) used by the venue-events branch.
	LookupVenueNames(ctx context.Context, venueIDs []int64) ([]VenueName, error)

	// InsertGWLog inserts one row into device_logs for the GW-logs
	// branch.
	InsertGWLog(ctx context.Context, tx pgx.Tx, p GWLogRow) error

	// UpdatePANLastLogin / UpdatePSKLastUsedAt are bumped on
	// client.join when the inner payload carries pan_id / psk_id.
	UpdatePANLastLogin(ctx context.Context, tx pgx.Tx, panID int64, ts time.Time) error
	UpdatePSKLastUsedAt(ctx context.Context, tx pgx.Tx, pskID int64, ts time.Time) error

	// DisconnectAPClientsForInfra is the AP-side cascade run when a
	// shasta.infra_disable event arrives with is_enabled=false. Same
	// CTE as connection.Store.DisconnectAPClients — duplicated here so
	// the events package doesn't pull in the connection package.
	DisconnectAPClientsForInfra(ctx context.Context, tx pgx.Tx, deviceSerial shared.MAC) error

	// DisconnectSwitchClientsForInfra is the switch-side counterpart.
	DisconnectSwitchClientsForInfra(ctx context.Context, tx pgx.Tx, deviceSerial shared.MAC) error

	// AckInfraAlerts marks every open alarm/ticket alert for the given
	// infra_id as acknowledged. Mirrors Python's infra_alerts_ack_query.
	AckInfraAlerts(ctx context.Context, tx pgx.Tx, infraID shared.InfraID, ts time.Time) error
}

// EventRow is one row destined for the events table. The 10 fields
// match the column order of the INSERT.
type EventRow struct {
	OrgID        shared.OrgID
	VenueID      shared.VenueID
	DeviceSerial shared.MAC
	Timestamp    time.Time
	PayloadJSON  []byte
	EventType    string
	DisplayName  string
	Source       string
	Impact       string
	Description  string
}

// InsertedEvent is the subset of event columns the webhook fan-out
// reads after the INSERT ... RETURNING. The live `events` table has
// no `id` column (timestamp-keyed timeseries), so this struct mirrors
// the seven columns listed in eventsReturning.
type InsertedEvent struct {
	Timestamp    time.Time
	VenueID      shared.VenueID
	DeviceSerial shared.MAC
	PayloadJSON  []byte
	EventType    string
	DisplayName  string
	Impact       string
}

// VenueName is one (venue_id, name) pair from LookupVenueNames.
type VenueName struct {
	ID   int64
	Name string
}

// GWLogRow is one row destined for device_logs.
type GWLogRow struct {
	Timestamp    time.Time
	DeviceSerial shared.MAC
	OrgID        shared.OrgID
	VenueID      shared.VenueID
	InfraID      shared.InfraID
	LogType      int    // 0=log, 1=crashlog, 2=rebootlog (from gw_logs_event_types)
	EventType    string // raw "log" | "crashlog" | "rebootlog"
	Severity     string
	UUID         string
	Log          string // payload.log (log) | payload.loglines (crashlog) | payload.info (rebootlog)
}
