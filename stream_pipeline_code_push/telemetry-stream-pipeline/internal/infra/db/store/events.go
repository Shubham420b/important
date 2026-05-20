package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/events"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// EventsStore implements events.Store. The events table column
// order MUST match the INSERT statement — the consumers read
// RETURNING * by positional index.
type EventsStore struct {
	pool *pgxpool.Pool
}

// NewEventsStore constructs.
func NewEventsStore(pool *pgxpool.Pool) *EventsStore {
	return &EventsStore{pool: pool}
}

const eventsCols = `org_id, device_serial, timestamp, payload, event_type, display_name, source, venue_id, impact, description`

// eventsReturning lists only the fields the webhook fan-out actually
// reads (see events.InsertedEvent). The live `events` table has no
// `id` column — it's a timestamp-keyed timeseries table — so RETURNING
// must avoid referencing one. The Python predecessor used `RETURNING *`
// and indexed by position; we keep an explicit list so schema drift is
// caught at compile time rather than silently shifting column meanings.
const eventsReturning = `timestamp, venue_id, device_serial, payload, event_type, display_name, impact`

func (s *EventsStore) querierFor(tx pgx.Tx) querier {
	if tx != nil {
		return tx
	}
	if s.pool == nil {
		return nilQuerier{}
	}
	return s.pool
}

// InsertEvent runs the single-row events INSERT.
func (s *EventsStore) InsertEvent(ctx context.Context, tx pgx.Tx, p events.EventRow) (events.InsertedEvent, error) {
	if s == nil || s.pool == nil {
		return events.InsertedEvent{}, errors.New("events store: nil pool")
	}
	stmt := fmt.Sprintf(`
		INSERT INTO events (%s)
		VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7, $8, $9, $10)
		RETURNING %s
	`, eventsCols, eventsReturning)

	q := s.querierForRow(tx)
	row := q.QueryRow(ctx, stmt,
		nullableOrgID(p.OrgID),
		nullableMAC(p.DeviceSerial),
		p.Timestamp,
		jsonString(p.PayloadJSON),
		p.EventType,
		p.DisplayName,
		p.Source,
		nullableVenueID(p.VenueID),
		p.Impact,
		p.Description,
	)
	return scanInsertedEvent(row)
}

// BulkInsertVenueEvents runs the multi-row INSERT for venue events.
func (s *EventsStore) BulkInsertVenueEvents(ctx context.Context, tx pgx.Tx, rows []events.EventRow) ([]events.InsertedEvent, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("events store: nil pool")
	}
	if len(rows) == 0 {
		return nil, nil
	}
	const numCols = 10
	parts := make([]string, 0, len(rows))
	args := make([]any, 0, len(rows)*numCols)
	for i, r := range rows {
		parts = append(parts, placeholderRow(i, numCols))
		args = append(args,
			nullableOrgID(r.OrgID),
			nullableMAC(r.DeviceSerial),
			r.Timestamp,
			jsonString(r.PayloadJSON),
			r.EventType,
			r.DisplayName,
			r.Source,
			nullableVenueID(r.VenueID),
			r.Impact,
			r.Description,
		)
	}
	stmt := fmt.Sprintf(`
		INSERT INTO events (%s)
		VALUES %s
		RETURNING %s
	`, eventsCols, strings.Join(parts, ", "), eventsReturning)

	q := s.querierForRow(tx)
	out, err := s.queryRows(ctx, q, stmt, args)
	return out, err
}

// LookupVenueNames implements events.Store.
func (s *EventsStore) LookupVenueNames(ctx context.Context, venueIDs []int64) ([]events.VenueName, error) {
	if s == nil || s.pool == nil || len(venueIDs) == 0 {
		return nil, nil
	}
	const q = `SELECT venue_id, name FROM "Venue" WHERE venue_id = ANY($1) AND is_active = true`
	rows, err := s.pool.Query(ctx, q, venueIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []events.VenueName
	for rows.Next() {
		var v events.VenueName
		if err := rows.Scan(&v.ID, &v.Name); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// InsertGWLog implements events.Store.
func (s *EventsStore) InsertGWLog(ctx context.Context, tx pgx.Tx, p events.GWLogRow) error {
	const stmt = `
		INSERT INTO device_logs (
			timestamp, device_serial, org_id, venue_id, infra_id,
			log_type, event_type, severity, uuid, log
		) VALUES (
			$1, $2, $3, $4, $5,
			$6, $7, $8, $9, $10
		)
	`
	q := s.querierFor(tx)
	_, err := q.Exec(ctx, stmt,
		p.Timestamp,
		nullableMAC(p.DeviceSerial),
		nullableOrgID(p.OrgID),
		nullableVenueID(p.VenueID),
		nullableInfraID(p.InfraID),
		p.LogType,
		p.EventType,
		nullableStringValue(p.Severity),
		nullableStringValue(p.UUID),
		nullableStringValue(p.Log),
	)
	return err
}

// UpdatePANLastLogin implements events.Store. The tx argument may be
// nil — the update runs as its own short statement when the caller
// passes no tx.
func (s *EventsStore) UpdatePANLastLogin(ctx context.Context, tx pgx.Tx, panID int64, ts time.Time) error {
	const stmt = `UPDATE pan SET last_login = $1 WHERE pan_id = $2`
	q := s.querierFor(tx)
	_, err := q.Exec(ctx, stmt, ts, panID)
	return err
}

// UpdatePSKLastUsedAt implements events.Store.
func (s *EventsStore) UpdatePSKLastUsedAt(ctx context.Context, tx pgx.Tx, pskID int64, ts time.Time) error {
	const stmt = `UPDATE pan_passphrases SET last_used_at = $1 WHERE passphrase_id = $2`
	q := s.querierFor(tx)
	_, err := q.Exec(ctx, stmt, ts, pskID)
	return err
}

// DisconnectAPClientsForInfra runs the AP-side cascade for a
// shasta.infra_disable event. SQL is verbatim from
// ConnectionStore.DisconnectAPClients — duplicated here so the events
// package doesn't reach into the connection package.
func (s *EventsStore) DisconnectAPClientsForInfra(ctx context.Context, tx pgx.Tx, deviceSerial shared.MAC) error {
	const q = `
		WITH disconnected_ap_ue_event AS (
			SELECT
				org_id, venue_id, infra_id, device_serial, mac, vendor,
				now()::timestamp AS timestamp,
				'disconnected'::text AS userdevice_status,
				'pipeline.ap.down'::text AS event_type,
				'Minor'::text AS impact,
				CASE WHEN client_type = 'wired' THEN port ELSE NULL END AS port,
				ssid, band, channel
			FROM device_realtime_clients_new
			WHERE device_serial = $1
				AND userdevice_status = 'connected'
				AND infra_id != -1
		),
		inserted_ap_ue_event AS (
			INSERT INTO userdevice_events (
				timestamp, org_id, venue_id, infra_id, device_serial,
				userdevice_status, mac, vendor, event_type, impact,
				ssid, band, channel, port
			)
			SELECT
				timestamp, org_id, venue_id, infra_id, device_serial,
				userdevice_status, mac, vendor, event_type, impact,
				ssid, band, channel, port
			FROM disconnected_ap_ue_event
			RETURNING *
		)
		UPDATE device_realtime_clients_new drcn
			SET userdevice_status = 'disconnected',
				timestamp = iue.timestamp,
				last_status_at = iue.timestamp,
				event_type = 'pipeline.ap.down',
				is_stale = false
			FROM inserted_ap_ue_event iue
			WHERE drcn.mac = iue.mac
				AND drcn.device_serial = iue.device_serial
	`
	_, err := s.querierFor(tx).Exec(ctx, q, deviceSerial.String())
	return err
}

// DisconnectSwitchClientsForInfra runs the switch-side cascade.
func (s *EventsStore) DisconnectSwitchClientsForInfra(ctx context.Context, tx pgx.Tx, deviceSerial shared.MAC) error {
	const q = `
		WITH disconnected_ue_event AS (
			SELECT
				org_id, venue_id, infra_id, device_serial, mac, vendor,
				now()::timestamp AS timestamp,
				'disconnected'::text AS userdevice_status,
				'pipeline.switch.down'::text AS event_type,
				'Minor'::text AS impact,
				port, vlan
			FROM device_switch_clients
			WHERE device_serial = $1
				AND userdevice_status = 'connected'
		),
		inserted_ue_event AS (
			INSERT INTO userdevice_events (
				timestamp, org_id, venue_id, infra_id, device_serial,
				userdevice_status, mac, vendor, event_type, impact,
				port, vlan
			)
			SELECT
				timestamp, org_id, venue_id, infra_id, device_serial,
				userdevice_status, mac, vendor, event_type, impact,
				port, vlan
			FROM disconnected_ue_event
			RETURNING *
		)
		UPDATE device_switch_clients dsc
			SET userdevice_status = 'disconnected',
				timestamp = iue.timestamp,
				is_stale = false
			FROM inserted_ue_event iue
			WHERE dsc.mac = iue.mac
				AND dsc.device_serial = iue.device_serial
	`
	_, err := s.querierFor(tx).Exec(ctx, q, deviceSerial.String())
	return err
}

// AckInfraAlerts marks every open alarm/ticket alert for the infra as
// acknowledged. Mirrors Python's infra_alerts_ack_query.
func (s *EventsStore) AckInfraAlerts(ctx context.Context, tx pgx.Tx, infraID shared.InfraID, ts time.Time) error {
	const q = `
		UPDATE alerts
		SET alert_status = 'acknowledge',
			updated_at = $1
		WHERE alert_type IN ('alarm', 'ticket')
		  AND infra_id = $2
	`
	_, err := s.querierFor(tx).Exec(ctx, q, ts, infraID.Int64())
	return err
}

// querierForRow returns a row-querier (Exec + QueryRow). Tx is the
// preferred target; the pool is the fallback.
func (s *EventsStore) querierForRow(tx pgx.Tx) rowQuerier {
	if tx != nil {
		return tx
	}
	return &poolRowQuerier{pool: s.pool}
}

type rowQuerier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// poolRowQuerier wraps the pool to satisfy rowQuerier when tx is nil.
type poolRowQuerier struct {
	pool *pgxpool.Pool
}

func (p *poolRowQuerier) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return p.pool.Exec(ctx, sql, args...)
}
func (p *poolRowQuerier) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return p.pool.QueryRow(ctx, sql, args...)
}
func (p *poolRowQuerier) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return p.pool.Query(ctx, sql, args...)
}

// queryRows executes a multi-row RETURNING and decodes each row into
// an InsertedEvent.
func (s *EventsStore) queryRows(ctx context.Context, q rowQuerier, stmt string, args []any) ([]events.InsertedEvent, error) {
	rows, err := q.Query(ctx, stmt, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []events.InsertedEvent
	for rows.Next() {
		ev, err := scanInsertedEventFromRows(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

// scanInsertedEvent decodes one row of eventsReturning: timestamp,
// venue_id, device_serial, payload, event_type, display_name, impact.
func scanInsertedEvent(row pgx.Row) (events.InsertedEvent, error) {
	var (
		ts          time.Time
		venueID     *int64
		deviceSer   *string
		payload     []byte
		eventType   string
		displayName string
		impact      string
	)
	if err := row.Scan(
		&ts, &venueID, &deviceSer, &payload,
		&eventType, &displayName, &impact,
	); err != nil {
		return events.InsertedEvent{}, err
	}
	out := events.InsertedEvent{
		Timestamp:   ts,
		PayloadJSON: payload,
		EventType:   eventType,
		DisplayName: displayName,
		Impact:      impact,
	}
	if venueID != nil {
		out.VenueID = shared.VenueID(*venueID)
	}
	if deviceSer != nil {
		if m, err := shared.ParseMAC(*deviceSer); err == nil {
			out.DeviceSerial = m
		}
	}
	return out, nil
}

func scanInsertedEventFromRows(rows pgx.Rows) (events.InsertedEvent, error) {
	return scanInsertedEvent(pgxRowFromRows{rows})
}

// pgxRowFromRows adapts pgx.Rows to pgx.Row for shared scan code.
type pgxRowFromRows struct {
	rows pgx.Rows
}

func (r pgxRowFromRows) Scan(dst ...any) error { return r.rows.Scan(dst...) }
