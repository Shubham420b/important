package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/state"
)

// StateStore implements state.Store. Each method is one logical
// commit boundary in the state flow.
type StateStore struct {
	pool *pgxpool.Pool
}

// NewStateStore constructs the store.
func NewStateStore(pool *pgxpool.Pool) *StateStore {
	return &StateStore{pool: pool}
}

func (s *StateStore) querierFor(tx pgx.Tx) querier {
	if tx != nil {
		return tx
	}
	if s.pool == nil {
		return nilQuerier{}
	}
	return s.pool
}

// InsertInfraStatsHistory writes one row per state message.
func (s *StateStore) InsertInfraStatsHistory(ctx context.Context, tx pgx.Tx, p state.InfraStatsRow) error {
	// $8 (memory) is JSONB; explicit ::jsonb cast forces pgx to send
	// the value through the text protocol so the JSONB parser accepts
	// it. Without the cast pgx sends as TEXT and PG rejects.
	const q = `
		INSERT INTO infra_stats_history (
			org_id, venue_id, infra_id, infra_category, device_serial,
			private_ip, load, memory, uptime, uptime_delta, cpu_load,
			temperature, num_radios, num_interfaces, num_ssids,
			num_wireless_connected_clients, timestamp
		) VALUES (
			$1, $2, $3, $4, $5,
			$6, $7, $8::jsonb, $9, $10, $11,
			$12, $13, $14, $15,
			$16, $17
		)
	`
	_, err := s.querierFor(tx).Exec(ctx, q,
		p.OrgID.Int64(),
		p.VenueID.Int64(),
		p.InfraID.Int64(),
		p.InfraCategory,
		p.DeviceSerial.String(),
		p.PrivateIP,
		p.Load,
		nilIfEmpty(p.MemoryJSON), // JSONB column — coerce to string
		p.Uptime,
		p.UptimeDelta,
		p.CPULoad,
		p.Temperature,
		p.NumRadios,
		p.NumInterfaces,
		p.NumSSIDs,
		p.NumWirelessConnectedClients,
		p.Timestamp,
	)
	return err
}

// UpsertInfraStatsRealtime ON CONFLICTs on (org_id, venue_id, device_serial).
func (s *StateStore) UpsertInfraStatsRealtime(ctx context.Context, tx pgx.Tx, p state.InfraStatsRealtimeRow) error {
	// $8/$9/$10 are JSONB columns — explicit ::jsonb cast required
	// (see InsertInfraStatsHistory rationale).
	const q = `
		INSERT INTO infra_stats_realtime (
			timestamp, org_id, venue_id, infra_id, infra_category,
			device_serial, temperature, link_state_json, lldp_peers_json,
			modified_lldp_peers_json, speed
		) VALUES (
			$1, $2, $3, $4, $5,
			$6, $7, $8::jsonb, $9::jsonb,
			$10::jsonb, $11
		)
		ON CONFLICT (org_id, venue_id, device_serial) DO UPDATE SET
			timestamp                = EXCLUDED.timestamp,
			temperature              = EXCLUDED.temperature,
			link_state_json          = EXCLUDED.link_state_json,
			lldp_peers_json          = EXCLUDED.lldp_peers_json,
			modified_lldp_peers_json = EXCLUDED.modified_lldp_peers_json,
			speed                    = EXCLUDED.speed
	`
	_, err := s.querierFor(tx).Exec(ctx, q,
		p.Timestamp,
		p.OrgID.Int64(),
		p.VenueID.Int64(),
		p.InfraID.Int64(),
		p.InfraCategory,
		p.DeviceSerial.String(),
		p.Temperature,
		nilIfEmpty(p.LinkStateJSON),
		nilIfEmpty(p.LLDPPeersJSON),
		nilIfEmpty(p.ModifiedLLDPPeersJSON),
		p.Speed,
	)
	return err
}

// UpsertDeviceMapping writes one row per LLDP peer; ON CONFLICT on
// (device_mac, connected_to_mac, port).
func (s *StateStore) UpsertDeviceMapping(ctx context.Context, tx pgx.Tx, rows []state.DeviceMappingRow) error {
	if len(rows) == 0 {
		return nil
	}
	const baseQuery = `
		INSERT INTO device_mapping (device_mac, connected_to_mac, port, timestamp, is_uplink_port)
		VALUES `
	const onConflict = `
		ON CONFLICT (device_mac, connected_to_mac, port) DO UPDATE SET
			timestamp = EXCLUDED.timestamp,
			is_uplink_port = EXCLUDED.is_uplink_port
	`
	args := make([]any, 0, len(rows)*5)
	parts := make([]string, 0, len(rows))
	for i, r := range rows {
		parts = append(parts, fmt.Sprintf("($%d,$%d,$%d,$%d,$%d)", i*5+1, i*5+2, i*5+3, i*5+4, i*5+5))
		args = append(args, r.DeviceMAC.String(), r.ConnectedToMAC.String(), r.Port, r.Timestamp, r.IsUplinkPort)
	}
	q := baseQuery + strings.Join(parts, ",") + onConflict
	_, err := s.querierFor(tx).Exec(ctx, q, args...)
	return err
}

// UpdateInfrastructureRadios merges the per-band radio JSON columns
// using jsonb || jsonb concatenation. Fields with empty JSON are
// skipped via COALESCE so a partial update never blanks an existing
// band.
func (s *StateStore) UpdateInfrastructureRadios(ctx context.Context, tx pgx.Tx, p state.UpdateInfraRadiosParams) error {
	q := `
		UPDATE "Infrastructure" SET
			private_ip       = COALESCE(NULLIF($1, ''), private_ip),
			radio_2g         = COALESCE(radio_2g, '{}'::jsonb) || COALESCE($2::jsonb, '{}'::jsonb),
			radio_5g         = COALESCE(radio_5g, '{}'::jsonb) || COALESCE($3::jsonb, '{}'::jsonb),
			radio_6g         = COALESCE(radio_6g, '{}'::jsonb) || COALESCE($4::jsonb, '{}'::jsonb),
			uptime_reported  = $5
		WHERE mac_address = $6
			AND is_active = true
	`
	_, err := s.querierFor(tx).Exec(ctx, q,
		p.PrivateIP,
		nilIfEmpty(p.Radio2GJSON),
		nilIfEmpty(p.Radio5GJSON),
		nilIfEmpty(p.Radio6GJSON),
		p.Uptime,
		p.DeviceSerial.String(),
	)
	return err
}

// nilIfEmpty returns nil for empty input or the bytes coerced to
// string for non-empty input. The string conversion is critical:
// pgx's NamedArgs / Exec encode []byte as Postgres BYTEA, which
// JSON/JSONB columns reject with SQLSTATE 22P02. Sending a string
// uses the text protocol, which the JSON parser accepts directly.
func nilIfEmpty(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return string(b)
}

// BulkInsertSSIDStats writes one INSERT with multiple VALUES rows.
func (s *StateStore) BulkInsertSSIDStats(ctx context.Context, tx pgx.Tx, rows []state.SSIDStatRow) error {
	if len(rows) == 0 {
		return nil
	}
	const cols = `org_id, venue_id, infra_id, mac_address, timestamp,
		ssid, bssid, band, cloud_id,
		delta_tx, delta_rx, tx_dropped, tx_error, tx_packets,
		tx_failed, tx_retries, rx_dropped, rx_error, rx_packets, collisions`
	const numCols = 20

	args := make([]any, 0, len(rows)*numCols)
	parts := make([]string, 0, len(rows))
	for i, r := range rows {
		parts = append(parts, placeholderRow(i, numCols))
		args = append(args,
			r.OrgID.Int64(), r.VenueID.Int64(), r.InfraID.Int64(),
			r.MACAddress.String(), r.Timestamp,
			r.SSID, r.BSSID, r.Band, r.CloudID,
			r.DeltaTX, r.DeltaRX, r.TXDropped, r.TXError, r.TXPackets,
			r.TXFailed, r.TXRetries, r.RXDropped, r.RXError, r.RXPackets, r.Collisions,
		)
	}
	q := fmt.Sprintf(`INSERT INTO infra_ssid_stats_history (%s) VALUES %s`, cols, strings.Join(parts, ","))
	_, err := s.querierFor(tx).Exec(ctx, q, args...)
	return err
}

// BulkInsertAPPortStats writes one INSERT for all AP port rows.
func (s *StateStore) BulkInsertAPPortStats(ctx context.Context, tx pgx.Tx, rows []state.APPortStatRow) error {
	if len(rows) == 0 {
		return nil
	}
	const cols = `org_id, venue_id, infra_id, mac_address, timestamp,
		port, delta_tx, tx_dropped, tx_error, delta_tx_packets,
		delta_rx, rx_dropped, rx_error, delta_rx_packets, collisions`
	const numCols = 15

	args := make([]any, 0, len(rows)*numCols)
	parts := make([]string, 0, len(rows))
	for i, r := range rows {
		parts = append(parts, placeholderRow(i, numCols))
		args = append(args,
			r.OrgID.Int64(), r.VenueID.Int64(), r.InfraID.Int64(),
			r.MACAddress.String(), r.Timestamp,
			r.Port, r.DeltaTX, r.TXDropped, r.TXError, r.DeltaTXPackets,
			r.DeltaRX, r.RXDropped, r.RXError, r.DeltaRXPackets, r.Collisions,
		)
	}
	q := fmt.Sprintf(`INSERT INTO ap_port_stats_history (%s) VALUES %s`, cols, strings.Join(parts, ","))
	_, err := s.querierFor(tx).Exec(ctx, q, args...)
	return err
}

// BulkInsertSwitchPortStats writes one INSERT for all switch port rows.
func (s *StateStore) BulkInsertSwitchPortStats(ctx context.Context, tx pgx.Tx, rows []state.SwitchPortStatRow) error {
	if len(rows) == 0 {
		return nil
	}
	const cols = `org_id, venue_id, infra_id, mac_address, timestamp,
		port, poe, tx_bytes, rx_bytes, delta_tx, delta_rx,
		tx_dropped, tx_error, tx_packets, rx_dropped, rx_error, rx_packets,
		collisions, delta_tx_packets, delta_rx_packets,
		loop_detection_json, is_uplink_port`
	const numCols = 22
	// Column index 20 is loop_detection_json (JSONB). See
	// placeholderRowWithCasts for why the explicit cast is required.
	jsonbCasts := map[int]string{20: "jsonb"}

	args := make([]any, 0, len(rows)*numCols)
	parts := make([]string, 0, len(rows))
	for i, r := range rows {
		parts = append(parts, placeholderRowWithCasts(i, numCols, jsonbCasts))
		args = append(args,
			r.OrgID.Int64(), r.VenueID.Int64(), r.InfraID.Int64(),
			r.MACAddress.String(), r.Timestamp,
			r.Port, r.POE, r.TXBytes, r.RXBytes, r.DeltaTX, r.DeltaRX,
			r.TXDropped, r.TXError, r.TXPackets, r.RXDropped, r.RXError, r.RXPackets,
			r.Collisions, r.DeltaTXPackets, r.DeltaRXPackets,
			nilIfEmpty(r.LoopDetectionJSON), r.IsUplinkPort,
		)
	}
	q := fmt.Sprintf(`INSERT INTO switch_port_stats_history (%s) VALUES %s`, cols, strings.Join(parts, ","))
	_, err := s.querierFor(tx).Exec(ctx, q, args...)
	return err
}

// ReplaceSwitchPortRealtime deletes the older rows for the switch
// then bulk-inserts the new realtime snapshot inside the same tx.
// The DELETE uses a STRICT timestamp predicate (rows AT or AFTER the
// new payload's timestamp are preserved, only older rows are purged).
func (s *StateStore) ReplaceSwitchPortRealtime(ctx context.Context, tx pgx.Tx, switchMAC shared.MAC, before time.Time, rows []state.SwitchPortRealtimeRow) error {
	q := tx
	if q == nil {
		return errors.New("state store: replace switch port realtime requires tx")
	}
	if _, err := q.Exec(ctx,
		`DELETE FROM switch_port_stats_realtime WHERE timestamp < $1 AND switch_mac = $2`,
		before, switchMAC.String(),
	); err != nil {
		return err
	}
	if len(rows) == 0 {
		return nil
	}
	const cols = `device_mac, switch_mac, timestamp, port, out_power, out_current, speed`
	const numCols = 7
	args := make([]any, 0, len(rows)*numCols)
	parts := make([]string, 0, len(rows))
	for i, r := range rows {
		parts = append(parts, placeholderRow(i, numCols))
		args = append(args,
			r.DeviceMAC.String(), r.SwitchMAC.String(), r.Timestamp,
			r.Port, r.OutPower, r.OutCurrent, r.Speed,
		)
	}
	insert := fmt.Sprintf(`INSERT INTO switch_port_stats_realtime (%s) VALUES %s`, cols, strings.Join(parts, ","))
	_, err := q.Exec(ctx, insert, args...)
	return err
}

// placeholderRow builds "($n,$n+1,...,$n+cols-1)" for the rowIdx-th
// row in a multi-row INSERT.
func placeholderRow(rowIdx, cols int) string {
	return placeholderRowWithCasts(rowIdx, cols, nil)
}

// placeholderRowWithCasts is the same as placeholderRow but applies
// "::<type>" casts to the column indices listed in casts. Used for
// rows that contain JSONB columns where the column type must be
// asserted at the placeholder so pgx's text encoding lands cleanly.
//
// Example: placeholderRowWithCasts(0, 22, map[int]string{20:"jsonb"})
// produces "($1,$2,...,$20,$21::jsonb,$22)".
func placeholderRowWithCasts(rowIdx, cols int, casts map[int]string) string {
	var b strings.Builder
	b.WriteByte('(')
	for i := 0; i < cols; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "$%d", rowIdx*cols+i+1)
		if t, ok := casts[i]; ok {
			b.WriteString("::")
			b.WriteString(t)
		}
	}
	b.WriteByte(')')
	return b.String()
}
