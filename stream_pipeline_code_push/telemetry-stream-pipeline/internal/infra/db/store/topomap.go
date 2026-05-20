package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/topomap"
)

// TopomapStore owns the SQL for the topomap reconciliation flow.
// Reads/writes: Infrastructure, Organization, device_realtime_clients_new,
// drcn_helper_topology, userdevice_events, userdevice_lookup,
// device_switch_clients.
type TopomapStore struct {
	pool *pgxpool.Pool
}

func NewTopomapStore(pool *pgxpool.Pool) *TopomapStore {
	return &TopomapStore{pool: pool}
}

// GetInfraSnapshot returns (lower(mac_address) → infra_display_name)
// for active, connected, enabled infras owned by non-virtual orgs.
// Callers inner-join on this — unregistered parents drop out.
func (s *TopomapStore) GetInfraSnapshot(ctx context.Context) (map[string]string, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("topomap store: nil pool")
	}
	const q = `
		SELECT lower(infra.mac_address), infra.infra_display_name
		FROM "Infrastructure" infra
		LEFT JOIN "Organization" org ON (infra.org_id = org.org_id)
		WHERE infra.is_active = true
		  AND infra.status = 'connected'
		  AND infra.real_infra = true
		  AND infra.enabled = true
		  AND org.org_type_id != 4
	`
	rows, err := s.pool.Query(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("topomap: infra snapshot: %w", err)
	}
	defer rows.Close()
	out := make(map[string]string, 1024)
	for rows.Next() {
		var mac sql.NullString
		var name sql.NullString
		if err := rows.Scan(&mac, &name); err != nil {
			return nil, fmt.Errorf("topomap: infra snapshot scan: %w", err)
		}
		if mac.Valid {
			out[strings.ToLower(strings.ReplaceAll(mac.String, ":", ""))] = name.String
		}
	}
	return out, rows.Err()
}

// GetDRCSnapshot loads currently-connected DRC rows for the given
// parent device_serials, joined with userdevice_lookup for client_name.
// Returns nil when deviceSerials is empty.
func (s *TopomapStore) GetDRCSnapshot(ctx context.Context, deviceSerials []string) ([]topomap.DRCSnapshotRow, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("topomap store: nil pool")
	}
	if len(deviceSerials) == 0 {
		return nil, nil
	}
	const q = `
		SELECT
			drcn.mac,
			drcn.device_serial,
			COALESCE(ul.client_name, '') AS client_name,
			drcn.org_id,
			drcn.venue_id,
			drcn.infra_id,
			COALESCE(drcn.ssid, '') AS ssid,
			COALESCE(drcn.band, '') AS band,
			COALESCE(drcn.channel, '') AS channel,
			drcn.rssi,
			COALESCE(drcn.client_type, '') AS client_type,
			drcn.vlan_id,
			CASE WHEN drcn.client_type = 'wired' THEN drcn.port ELSE NULL END AS port
		FROM device_realtime_clients_new drcn
		LEFT JOIN userdevice_lookup ul
		  ON (drcn.org_id = ul.org_id AND drcn.mac = ul.mac)
		WHERE drcn.userdevice_status = 'connected'
		  AND (drcn.infra_id != -1 OR drcn.infra_id IS NULL)
		  AND NOW() - drcn.last_status_at > interval '1 minute'
		  AND drcn.device_serial = ANY($1::text[])
	`
	rows, err := s.pool.Query(ctx, q, deviceSerials)
	if err != nil {
		return nil, fmt.Errorf("topomap: drc snapshot: %w", err)
	}
	defer rows.Close()
	out := make([]topomap.DRCSnapshotRow, 0, 256)
	for rows.Next() {
		var r topomap.DRCSnapshotRow
		var rssi sql.NullInt64
		var vlan sql.NullInt64
		var port sql.NullString
		var infraID sql.NullInt64
		var venueID sql.NullInt64
		if err := rows.Scan(
			&r.MAC, &r.DeviceSerial, &r.ClientName,
			&r.OrgID, &venueID, &infraID,
			&r.SSID, &r.Band, &r.Channel,
			&rssi, &r.ClientType, &vlan, &port,
		); err != nil {
			return nil, fmt.Errorf("topomap: drc snapshot scan: %w", err)
		}
		if venueID.Valid {
			r.VenueID = venueID.Int64
		}
		if infraID.Valid {
			r.InfraID = infraID.Int64
		}
		if rssi.Valid {
			v := rssi.Int64
			r.RSSI = &v
		}
		if vlan.Valid {
			v := vlan.Int64
			r.Vlan = &v
		}
		if port.Valid {
			r.Port = port.String
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// OverwriteHelperTable replaces drcn_helper_topology contents
// atomically: TRUNCATE + bulk INSERT inside one tx. The helper table
// is global (no per-site partitioning), matching Spark behaviour.
func (s *TopomapStore) OverwriteHelperTable(ctx context.Context, rows []topomap.OnlineRow) error {
	if s == nil || s.pool == nil {
		return errors.New("topomap store: nil pool")
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("topomap: helper-overwrite tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(ctx)
		}
	}()

	if _, err := tx.Exec(ctx, `TRUNCATE TABLE drcn_helper_topology`); err != nil {
		return fmt.Errorf("topomap: helper truncate: %w", err)
	}

	if len(rows) > 0 {
		// CopyFrom column order MUST match the table definition.
		cols := []string{
			"timestamp", "org_id", "site_venue_id", "venue_id", "infra_id", "network_id",
			"mac", "type", "client_type", "band", "channel", "channel_width",
			"ssid", "rssi", "ipv4_addresses", "ipv6_addresses", "device_serial",
			"rx_phy_rate", "tx_phy_rate", "port", "vlan_id", "connected_time",
			"aaa_server", "aaa_username", "aaa_replymsg", "aaa_port", "aaa_rtt",
			"mac_address", "infra_name", "parent_type", "vendor",
			"aaa_attributes", "aaa_vlan_id", "event_type", "userdevice_status",
		}
		src := newHelperRowSource(rows)
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"drcn_helper_topology"}, cols, src); err != nil {
			return fmt.Errorf("topomap: helper copy: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("topomap: helper commit: %w", err)
	}
	committed = true
	return nil
}

// helperRowSource implements pgx.CopyFromSource for drcn_helper_topology.
type helperRowSource struct {
	rows []topomap.OnlineRow
	i    int
}

func newHelperRowSource(rows []topomap.OnlineRow) *helperRowSource {
	return &helperRowSource{rows: rows, i: -1}
}

func (s *helperRowSource) Next() bool { s.i++; return s.i < len(s.rows) }
func (s *helperRowSource) Err() error { return nil }
func (s *helperRowSource) Values() ([]any, error) {
	r := s.rows[s.i]
	return []any{
		r.Timestamp,
		r.OrgID,
		nullableInt64IfZero(r.SiteVenueID),
		nullableInt64IfZero(r.VenueID),
		nullableInt64IfZero(r.InfraID),
		nullablePtrOrInt(r.NetworkID),
		r.MAC,
		nullableTextIfEmpty(r.Type),
		nullableTextIfEmpty(r.ClientType),
		nullableTextIfEmpty(r.Band),
		r.Channel,      // INTEGER in helper
		r.ChannelWidth, // INTEGER in helper
		nullableTextIfEmpty(r.SSID),
		r.RSSI,
		nullableTextIfEmpty(r.IPv4Address), // helper has text (not text[])
		nullableTextIfEmpty(r.IPv6Address),
		nullableTextIfEmpty(r.DeviceSerial),
		r.RxPhyRate,
		r.TxPhyRate,
		nullableTextIfEmpty(r.Port),
		r.VlanID,
		r.ConnectedTime,
		nullableTextIfEmpty(r.AAAServer),
		nullableTextIfEmpty(r.AAAUsername),
		nullableTextIfEmpty(r.AAAReplyMsg),
		r.AAAPort,
		r.AAARTT,
		nullableTextIfEmpty(r.MACAddress),
		nullableTextIfEmpty(r.InfraName),
		nullableTextIfEmpty(r.ParentType),
		nullableTextIfEmpty(r.Vendor),
		nullableBytesIfEmpty(r.AAAAttributes), // helper stores as text
		nullableTextIfEmpty(r.AAAVlanID),
		r.EventType,
		r.UserDeviceStatus,
	}, nil
}

// nullable* helpers: nil → NULL on the wire.
func nullableInt64IfZero(v int64) any {
	if v == 0 {
		return nil
	}
	return v
}

func nullableTextIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func nullableBytesIfEmpty(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return string(b)
}

// nullablePtrOrInt parses a decimal string to int64; "" / non-numeric
// → NULL. helper.network_id is INTEGER.
func nullablePtrOrInt(s string) any {
	if s == "" {
		return nil
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return nil
		}
	}
	var v int64
	if _, err := fmt.Sscanf(s, "%d", &v); err != nil {
		return nil
	}
	return v
}

// RunOnlineUpsert runs the 6-CTE INSERT userdevice_events + UPSERT
// device_realtime_clients_new (reads drcn_helper_topology, must be
// populated first by OverwriteHelperTable).
func (s *TopomapStore) RunOnlineUpsert(ctx context.Context) (int64, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("topomap store: nil pool")
	}
	const q = onlineUpsertSQL
	tag, err := s.pool.Exec(ctx, q)
	if err != nil {
		return 0, fmt.Errorf("topomap: online upsert: %w", err)
	}
	return tag.RowsAffected(), nil
}

// RunOfflineUpsert marks DB-connected clients as disconnected when
// they're absent from the new snapshot. Pass the same deviceSerials
// list given to GetDRCSnapshot.
func (s *TopomapStore) RunOfflineUpsert(ctx context.Context, deviceSerials []string) (int64, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("topomap store: nil pool")
	}
	if len(deviceSerials) == 0 {
		return 0, nil
	}
	tag, err := s.pool.Exec(ctx, offlineUpsertSQL, deviceSerials)
	if err != nil {
		return 0, fmt.Errorf("topomap: offline upsert: %w", err)
	}
	return tag.RowsAffected(), nil
}

// Switch path SQL — port of TransformationSwitch.scala.

// UpsertSwitchClients ports upsertSwitchUEConnected (lines 20-78):
// per-mac INSERT into device_switch_clients with ON CONFLICT
// (mac, device_serial) DO UPDATE.
func (s *TopomapStore) UpsertSwitchClients(ctx context.Context, edges []topomap.SwitchEdge) error {
	if s == nil || s.pool == nil {
		return errors.New("topomap store: nil pool")
	}
	if len(edges) == 0 {
		return nil
	}
	// Parameterised VALUES (10 args per row) to avoid SQL injection /
	// pgproto size limits on string-interpolated lists.
	var b strings.Builder
	b.Grow(64 * len(edges))
	args := make([]any, 0, 10*len(edges))
	b.WriteString(`INSERT INTO device_switch_clients (timestamp, org_id, venue_id, infra_id, device_serial, userdevice_status, mac, vendor, port, vlan) VALUES `)
	for i, e := range edges {
		if i > 0 {
			b.WriteByte(',')
		}
		base := i * 10
		fmt.Fprintf(&b, "($%d,$%d,$%d,$%d,$%d,$%d,$%d,$%d,$%d,$%d::text[])",
			base+1, base+2, base+3, base+4, base+5, base+6, base+7, base+8, base+9, base+10)
		var vlanArr any
		if e.Vlan != nil {
			vlanArr = []string{fmt.Sprintf("%d", *e.Vlan)}
		} else {
			vlanArr = nil
		}
		args = append(args,
			e.Timestamp,
			e.OrgID,
			nullableInt64IfZero(e.VenueID),
			nullableInt64IfZero(e.InfraID),
			e.DeviceSerial,
			"connected",
			e.MAC,
			nullableTextIfEmpty(e.Vendor),
			nullableTextIfEmpty(e.Port),
			vlanArr,
		)
	}
	b.WriteString(`
		ON CONFLICT (mac, device_serial) DO UPDATE SET
			timestamp = CASE WHEN device_switch_clients.userdevice_status = 'connected'
			                 THEN device_switch_clients.timestamp
			                 ELSE EXCLUDED.timestamp END,
			org_id = EXCLUDED.org_id,
			venue_id = EXCLUDED.venue_id,
			infra_id = EXCLUDED.infra_id,
			userdevice_status = EXCLUDED.userdevice_status,
			port = EXCLUDED.port,
			vlan = EXCLUDED.vlan
	`)
	if _, err := s.pool.Exec(ctx, b.String(), args...); err != nil {
		return fmt.Errorf("topomap: switch clients upsert: %w", err)
	}
	return nil
}

// UpsertSwitchRealtime aggregates per-mac switches JSON for the given
// parent switches and UPSERTs into device_realtime_clients_new (gated
// by the wired-client conditions).
func (s *TopomapStore) UpsertSwitchRealtime(ctx context.Context, deviceSerials []string) error {
	if s == nil || s.pool == nil {
		return errors.New("topomap store: nil pool")
	}
	if len(deviceSerials) == 0 {
		return nil
	}
	if _, err := s.pool.Exec(ctx, switchRealtimeUpsertSQL, deviceSerials); err != nil {
		return fmt.Errorf("topomap: switch realtime upsert: %w", err)
	}
	return nil
}

// CreateSwitchUEEvents emits leave events for switch clients no longer
// present in this snapshot, flips device_switch_clients to
// 'disconnected', and clears realtime `switches` JSON when appropriate.
// Returns JSON payload(s) of the disconnected list, one per org.
func (s *TopomapStore) CreateSwitchUEEvents(ctx context.Context, edges []topomap.SwitchEdge) ([]string, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("topomap store: nil pool")
	}
	if len(edges) == 0 {
		return nil, nil
	}
	// Two VALUES blocks: connected_ue (current snapshot) and
	// received_device_serial (one per (device_serial, timestamp)).
	uniqueSerial := uniqueSerials(edges)

	var sb strings.Builder
	args := make([]any, 0, 9*len(edges)+2*len(uniqueSerial))

	sb.WriteString(`
WITH connected_ue(timestamp, org_id, venue_id, infra_id, device_serial, mac, vendor, port, vlan) AS (VALUES `)
	for i, e := range edges {
		if i > 0 {
			sb.WriteByte(',')
		}
		base := i * 9
		fmt.Fprintf(&sb, "($%d::timestamp,$%d::bigint,$%d::bigint,$%d::bigint,$%d::text,$%d::text,$%d::text,$%d::text,$%d::text[])",
			base+1, base+2, base+3, base+4, base+5, base+6, base+7, base+8, base+9)
		var vlanArr any
		if e.Vlan != nil {
			vlanArr = []string{fmt.Sprintf("%d", *e.Vlan)}
		} else {
			vlanArr = nil
		}
		args = append(args,
			e.Timestamp, e.OrgID, nullableInt64IfZero(e.VenueID), nullableInt64IfZero(e.InfraID),
			e.DeviceSerial, e.MAC, nullableTextIfEmpty(e.Vendor), nullableTextIfEmpty(e.Port), vlanArr,
		)
	}
	sb.WriteString(`)
,
received_device_serial(timestamp, device_serial) AS (VALUES `)
	baseOff := len(args)
	for i, u := range uniqueSerial {
		if i > 0 {
			sb.WriteByte(',')
		}
		off := baseOff + i*2
		fmt.Fprintf(&sb, "($%d::timestamp,$%d::text)", off+1, off+2)
		args = append(args, u.Timestamp, u.DeviceSerial)
	}
	sb.WriteString(`)
,
db_connected_ue AS (
	SELECT org_id, venue_id, infra_id, device_switch_clients.device_serial, mac, vendor, rds.timestamp, vlan, port
	FROM device_switch_clients
	INNER JOIN received_device_serial rds
		ON (device_switch_clients.device_serial = rds.device_serial AND userdevice_status = 'connected')
)
,
ue_events AS (
	SELECT
		(CASE WHEN acu.mac IS NULL THEN db_connected_ue.org_id        ELSE acu.org_id        END) AS org_id,
		(CASE WHEN acu.mac IS NULL THEN db_connected_ue.venue_id      ELSE acu.venue_id      END) AS venue_id,
		(CASE WHEN acu.mac IS NULL THEN db_connected_ue.infra_id      ELSE acu.infra_id      END) AS infra_id,
		(CASE WHEN acu.mac IS NULL THEN db_connected_ue.device_serial ELSE acu.device_serial END) AS device_serial,
		(CASE WHEN acu.mac IS NULL THEN db_connected_ue.mac           ELSE acu.mac           END) AS mac,
		(CASE WHEN acu.mac IS NULL THEN db_connected_ue.vendor        ELSE acu.vendor        END) AS vendor,
		(CASE WHEN acu.mac IS NULL THEN db_connected_ue.timestamp     ELSE acu.timestamp     END) AS timestamp,
		(CASE WHEN acu.mac IS NULL THEN db_connected_ue.port          ELSE acu.port          END) AS port,
		(CASE WHEN acu.mac IS NULL THEN db_connected_ue.vlan          ELSE acu.vlan          END) AS vlan,
		(CASE WHEN acu.mac IS NULL THEN 'disconnected'                ELSE 'connected'       END) AS userdevice_status,
		(CASE WHEN acu.mac IS NULL THEN 'client.leave.pipeline'       ELSE 'client.join.pipeline' END) AS event_type,
		'Minor' AS impact
	FROM db_connected_ue
	FULL OUTER JOIN connected_ue acu
		ON (db_connected_ue.mac = acu.mac AND db_connected_ue.device_serial = acu.device_serial)
	WHERE (acu.mac IS NULL AND db_connected_ue.mac IS NOT NULL)
	   OR (acu.mac IS NOT NULL AND db_connected_ue.mac IS NULL)
)
,
inserted_ue_event AS (
	INSERT INTO userdevice_events (timestamp, org_id, venue_id, infra_id, device_serial, userdevice_status, mac, vendor, event_type, impact, port, vlan)
	SELECT ue.timestamp, ue.org_id, ue.venue_id, ue.infra_id::text, ue.device_serial, ue.userdevice_status,
	       ue.mac, ue.vendor, ue.event_type, ue.impact, ue.port, ue.vlan
	FROM ue_events ue
	LEFT JOIN device_realtime_clients_new drcn
	  ON (ue.mac = drcn.mac AND ue.org_id = drcn.org_id)
	WHERE drcn.infra_id IS NULL OR drcn.infra_id = -1
	RETURNING *
)
,
update_disconnected_ue AS (
	UPDATE device_switch_clients dsc
		SET userdevice_status = 'disconnected',
		    timestamp = iue.timestamp
		FROM ue_events iue
		WHERE dsc.mac = iue.mac
		  AND dsc.device_serial = iue.device_serial
		  AND iue.userdevice_status = 'disconnected'
		RETURNING dsc.*
)
,
get_disconnected_unique AS (
	SELECT mac, org_id, COUNT(*) AS len
	FROM ue_events
	WHERE userdevice_status = 'disconnected'
	GROUP BY mac, org_id
)
,
update_disconnect_wireless_ue AS (
	UPDATE device_realtime_clients_new
	   SET switches = CASE WHEN device_realtime_clients_new.userdevice_status = 'connected'
	                       THEN NULL
	                       ELSE device_realtime_clients_new.switches END
	   FROM get_disconnected_unique rdcue
	  WHERE device_realtime_clients_new.mac = rdcue.mac
	    AND device_realtime_clients_new.org_id = rdcue.org_id
	    AND device_realtime_clients_new.switches IS NOT NULL
	    AND jsonb_array_length(device_realtime_clients_new.switches) = rdcue.len
	    AND device_realtime_clients_new.client_type = 'wireless'
)
,
update_disconnect_wired_ue AS (
	UPDATE device_realtime_clients_new drcnw
	   SET switches = CASE WHEN (drcnw.userdevice_status = 'connected' AND drcnw.infra_id != -1)
	                       THEN NULL
	                       ELSE drcnw.switches END,
	       userdevice_status = CASE WHEN drcnw.infra_id = -1 THEN 'disconnected'           ELSE drcnw.userdevice_status END,
	       timestamp         = now()::timestamp,
	       last_status_at    = CASE WHEN drcnw.infra_id = -1 THEN now()::timestamp           ELSE drcnw.last_status_at  END,
	       event_type        = CASE WHEN drcnw.infra_id = -1 THEN 'client.leave.pipeline'    ELSE drcnw.event_type      END
	   FROM get_disconnected_unique rdcue
	  WHERE drcnw.mac = rdcue.mac
	    AND drcnw.org_id = rdcue.org_id
	    AND drcnw.switches IS NOT NULL
	    AND jsonb_array_length(drcnw.switches) = rdcue.len
	    AND drcnw.client_type = 'wired'
)
SELECT org_id, jsonb_agg(
	json_build_object(
		'infra_id',      infra_id,
		'device_serial', device_serial,
		'mac',           mac,
		'vendor',        vendor,
		'venue_id',      venue_id,
		'org_id',        org_id,
		'vlan',          vlan,
		'port',          port
	)
)::text AS payload
FROM update_disconnected_ue
GROUP BY org_id
`)

	rows, err := s.pool.Query(ctx, sb.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("topomap: switch ue events: %w", err)
	}
	defer rows.Close()
	out := make([]string, 0, 4)
	for rows.Next() {
		var orgID int64
		var payload string
		if err := rows.Scan(&orgID, &payload); err != nil {
			return nil, fmt.Errorf("topomap: switch ue events scan: %w", err)
		}
		// The full Kafka envelope wraps this payload — see service layer.
		out = append(out, payload)
	}
	return out, rows.Err()
}

// GetActiveSwitchUEs returns the join-event JSON payload(s) to publish.
// One row per org.
func (s *TopomapStore) GetActiveSwitchUEs(ctx context.Context, edges []topomap.SwitchEdge) ([]string, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("topomap store: nil pool")
	}
	if len(edges) == 0 {
		return nil, nil
	}
	macSet := make(map[string]struct{}, len(edges))
	uniqueRecv := make([]topomap.SwitchEdge, 0, len(edges))
	for _, e := range edges {
		if _, ok := macSet[e.MAC]; !ok {
			macSet[e.MAC] = struct{}{}
		}
		uniqueRecv = append(uniqueRecv, e)
	}
	macList := make([]string, 0, len(macSet))
	for m := range macSet {
		macList = append(macList, m)
	}

	var sb strings.Builder
	args := make([]any, 0, 3*len(uniqueRecv)+1)
	sb.WriteString(`
WITH received_ue(timestamp, device_serial, mac) AS (VALUES `)
	for i, e := range uniqueRecv {
		if i > 0 {
			sb.WriteByte(',')
		}
		off := i * 3
		fmt.Fprintf(&sb, "($%d::timestamp,$%d::text,$%d::text)", off+1, off+2, off+3)
		args = append(args, e.Timestamp, e.DeviceSerial, e.MAC)
	}
	macListIdx := len(args) + 1
	args = append(args, macList)
	fmt.Fprintf(&sb, `)
,
active_macs AS (
	SELECT mac, org_id FROM device_realtime_clients_new
	WHERE userdevice_status = 'connected'
	  AND infra_id = -1
	  AND mac = ANY($%d::text[])
)
,
active_switch_ue AS (
	SELECT device_switch_clients.*
	FROM device_switch_clients
	JOIN active_macs amacs
	  ON (device_switch_clients.mac = amacs.mac AND device_switch_clients.org_id = amacs.org_id AND device_switch_clients.userdevice_status = 'connected')
	JOIN received_ue rue
	  ON (device_switch_clients.mac = rue.mac AND device_switch_clients.device_serial = rue.device_serial AND device_switch_clients.timestamp = rue.timestamp)
)
,
with_meta_data AS (
	SELECT active_switch_ue.*, infra_display_name AS infra_name, client_name
	FROM active_switch_ue
	JOIN "Infrastructure" infra ON (active_switch_ue.infra_id = infra.infra_item_id)
	LEFT JOIN userdevice_lookup udl ON (active_switch_ue.mac = udl.mac)
)
SELECT org_id, jsonb_agg(
	json_build_object(
		'infra_id',       infra_id,
		'device_serial',  device_serial,
		'mac',            mac,
		'venue_id',       venue_id,
		'port',           port,
		'vendor',         vendor,
		'vlan',           vlan,
		'org_id',         org_id,
		'last_status_at', timestamp,
		'client_type',    'wired',
		'infra_name',     infra_name,
		'client_name',    client_name
	)
)::text AS payload
FROM with_meta_data
GROUP BY org_id
`, macListIdx)

	rows, err := s.pool.Query(ctx, sb.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("topomap: active switch ues: %w", err)
	}
	defer rows.Close()
	out := make([]string, 0, 4)
	for rows.Next() {
		var orgID int64
		var payload string
		if err := rows.Scan(&orgID, &payload); err != nil {
			return nil, fmt.Errorf("topomap: active switch ues scan: %w", err)
		}
		out = append(out, payload)
	}
	return out, rows.Err()
}

// uniqueSerials reduces edges to one row per device_serial.
func uniqueSerials(edges []topomap.SwitchEdge) []topomap.SwitchEdge {
	seen := make(map[string]struct{}, len(edges))
	out := make([]topomap.SwitchEdge, 0, len(edges))
	for _, e := range edges {
		k := e.DeviceSerial
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, e)
	}
	return out
}

var _ time.Duration
