// Package store holds concrete pgx-backed implementations of the
// per-domain Store interfaces. SQL strings live here and only here.
package store

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/connection"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// ConnectionStore implements connection.Store. The pool is held only
// for the cloud-mark fast path (which runs without a tx); the
// transactional methods accept a pgx.Tx supplied by the orchestrator.
type ConnectionStore struct {
	pool *pgxpool.Pool
}

// NewConnectionStore constructs the store. pool may be nil only in
// tests that exercise the methods through pgxmock.
func NewConnectionStore(pool *pgxpool.Pool) *ConnectionStore {
	return &ConnectionStore{pool: pool}
}

// querier abstracts pgx.Tx and *pgxpool.Pool so the same SQL can run
// transactionally or stand-alone (cloud-mark inserts).
type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func (s *ConnectionStore) querierFor(tx pgx.Tx) querier {
	if tx != nil {
		return tx
	}
	if s.pool == nil {
		// Returning nil here would crash later; callers should avoid
		// constructing the store without a pool except in unit tests
		// where the tx is always non-nil.
		return nilQuerier{}
	}
	return s.pool
}

type nilQuerier struct{}

func (nilQuerier) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, errors.New("connection store: nil pool and nil tx")
}

// UpsertBSSIDMapping writes the per-band BSSID arrays for an infra.
// The bssids_2g / bssids_5g / bssids_6g columns are Postgres TEXT[];
// pgx serializes a Go []string directly. Empty slices become an
// empty array literal (the desired "no BSSIDs" state); we don't NULL
// them because a re-register with no BSSIDs in a band must clobber
// any prior value.
func (s *ConnectionStore) UpsertBSSIDMapping(ctx context.Context, tx pgx.Tx, p connection.UpsertBSSIDParams) error {
	const q = `
		INSERT INTO infra_bssid_mapping (
			org_id, venue_id, infra_id, mac_address,
			bssids_2g, bssids_5g, bssids_6g
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (mac_address) DO UPDATE SET
			org_id    = EXCLUDED.org_id,
			venue_id  = EXCLUDED.venue_id,
			infra_id  = EXCLUDED.infra_id,
			bssids_2g = EXCLUDED.bssids_2g,
			bssids_5g = EXCLUDED.bssids_5g,
			bssids_6g = EXCLUDED.bssids_6g
	`
	_, err := s.querierFor(tx).Exec(ctx, q,
		p.OrgID.Int64(),
		p.VenueID.Int64(),
		p.InfraID.Int64(),
		p.DeviceSerial.String(),
		emptySlice(p.BSSIDs2G),
		emptySlice(p.BSSIDs5G),
		emptySlice(p.BSSIDs6G),
	)
	return err
}

// emptySlice returns a non-nil empty slice when the input is nil so
// pgx encodes it as "{}" (empty text[]) rather than NULL. The
// downstream column always carries a list, even an empty one.
func emptySlice(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

// UpdateInfrastructureStatus builds the dynamic UPDATE used by the
// connection flow. The conditional SET prefixes (public_ip /
// cert_metadata / last_reboot_reason / tip_infra_model) are present
// iff the corresponding field is non-nil.
//
// Three invariants worth flagging:
//
//   1. real_infra and initialized are unconditionally set to true on
//      every update.
//   2. The WHERE clause filters on is_active = true so soft-deleted
//      infra rows are not resurrected.
//   3. The alarm_triggered CASE references the column's PRE-UPDATE
//      value (Postgres evaluates SET right-hand sides against the
//      pre-update tuple). The CASE branches comparing against
//      'connected' / 'disconnected' / 'pending' use the bare `status`
//      column, NOT the new @status parameter.
func (s *ConnectionStore) UpdateInfrastructureStatus(ctx context.Context, tx pgx.Tx, p connection.UpdateInfraParams) error {
	var setParts []string
	args := pgx.NamedArgs{}

	// Conditional fields first, before the always-on fields, so a
	// query log diff reads cleanly.
	if p.Status == connection.StatusConnected && p.PublicIP != "" {
		setParts = append(setParts, `public_ip = @public_ip`)
		args["public_ip"] = p.PublicIP
	}
	if len(p.CertMetadata) > 0 {
		// cert_metadata is a JSONB column. Two things matter together:
		//   1. Send the value as a string (not []byte). pgx encodes
		//      []byte as Postgres BYTEA and the server rejects it.
		//   2. Cast the placeholder explicitly with ::jsonb. Without
		//      the cast pgx still binds the parameter as TEXT, which
		//      JSONB rejects with SQLSTATE 22P02.
		setParts = append(setParts, `cert_metadata = @cert_metadata::jsonb`)
		args["cert_metadata"] = string(p.CertMetadata)
	}
	if p.RebootReason != nil {
		setParts = append(setParts, `last_reboot_reason = @reboot_reason`)
		args["reboot_reason"] = *p.RebootReason
	}
	if p.TipInfraModel != nil {
		setParts = append(setParts, `tip_infra_model = @tip_infra_model`)
		args["tip_infra_model"] = *p.TipInfraModel
	}

	// Always-present columns.
	//
	// alarm_triggered is an INTEGER state machine. Transitions:
	// 3 -> 1 -> 0 -> 1 ... on normal transitions; 2 -> -1 on
	// disconnect when previously "stable connected"; -1 -> 2 on
	// reconnect from -1. status='pending' freezes the value.
	setParts = append(setParts,
		// dhcp_vsi is JSONB in production. Cast the placeholder so
		// pgx's text encoding lands cleanly (same SQLSTATE 22P02
		// fix pattern as cert_metadata).
		`dhcp_vsi = @dhcp_vsi::jsonb`,
		`status = @status`,
		`is_stale = false`,
		`real_infra = true`,
		`initialized = true`,
		`last_status_at = CASE WHEN status != @status THEN now() ELSE coalesce(last_status_at, now()) END`,
		`first_connected_at = coalesce(first_connected_at, @first_connected_at)`,
		`last_disconnected_at = coalesce(@last_disconnected_at, last_disconnected_at)`,
		`last_connected_at = coalesce(@last_connected_at, last_connected_at)`,
		// The bare `status` references below resolve to the pre-update
		// value — the CASE relies on that.
		`alarm_triggered = CASE
			WHEN status != @status THEN
				CASE
					WHEN status = 'pending' THEN alarm_triggered
					WHEN alarm_triggered = 3 THEN 1
					WHEN alarm_triggered = 1 THEN 0
					WHEN alarm_triggered = 0 THEN 1
					WHEN alarm_triggered = 2 AND status = 'disconnected' THEN -1
					WHEN alarm_triggered = -1 AND status = 'connected' THEN 2
					ELSE alarm_triggered
				END
			ELSE alarm_triggered
		END`,
	)
	// Empty string is not valid JSON. Use "{}" when no dhcp-vsi was
	// reported.
	dhcp := p.DhcpVSI
	if dhcp == "" {
		dhcp = "{}"
	}
	args["dhcp_vsi"] = dhcp
	args["status"] = string(p.Status)
	args["first_connected_at"] = p.LastConnectedAt
	args["last_disconnected_at"] = p.LastDisconnectedAt
	args["last_connected_at"] = p.LastConnectedAt
	args["mac_address"] = p.DeviceSerial.String()

	q := fmt.Sprintf(`UPDATE "Infrastructure" SET %s WHERE mac_address = @mac_address AND is_active = true`,
		strings.Join(setParts, ", "))
	_, err := s.querierFor(tx).Exec(ctx, q, args)
	return err
}

// UpdatePOEPower sets infra_stats_realtime.total_poe for the given
// infra_id/venue_id/org_id triple. Issued as a separate UPDATE inside
// the connection-flow transaction when the inbound infra_join payload
// includes capabilities.poe-capabilities.power-budget. The query is
// a no-op when the row doesn't exist yet (the state flow's UPSERT to
// infra_stats_realtime owns row creation; we only patch the
// total_poe column on connection events).
func (s *ConnectionStore) UpdatePOEPower(ctx context.Context, tx pgx.Tx, p connection.UpdatePOEParams) error {
	const q = `
		UPDATE infra_stats_realtime
		SET total_poe = $1
		WHERE infra_id = $2
		  AND venue_id = $3
		  AND org_id = $4
	`
	_, err := s.querierFor(tx).Exec(ctx, q,
		p.PowerBudget,
		p.InfraID.Int64(),
		p.VenueID.Int64(),
		p.OrgID.Int64(),
	)
	return err
}

// InsertConnectionHistory writes the state-change row.
func (s *ConnectionStore) InsertConnectionHistory(ctx context.Context, tx pgx.Tx, p connection.InsertHistoryParams) error {
	const q = `
		INSERT INTO infra_connection_history (
			org_id, venue_id, device_serial, timestamp, device_status
		) VALUES ($1, $2, $3, $4, $5)
	`
	_, err := s.querierFor(tx).Exec(ctx, q,
		p.OrgID.Int64(),
		p.VenueID.Int64(),
		p.DeviceSerial.String(),
		p.Timestamp,
		string(p.Status),
	)
	return err
}

// DisconnectAPClients runs the AP-side cascade.
func (s *ConnectionStore) DisconnectAPClients(ctx context.Context, tx pgx.Tx, deviceSerial shared.MAC) error {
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

// DisconnectSwitchClients is the simplified switch counterpart. The
// CGW connection flow only triggers the writer step implemented
// here.
func (s *ConnectionStore) DisconnectSwitchClients(ctx context.Context, tx pgx.Tx, deviceSerial shared.MAC) error {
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

