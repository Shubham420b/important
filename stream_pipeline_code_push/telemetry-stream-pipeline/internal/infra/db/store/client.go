package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/client"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/domain/shared"
)

// ClientStore implements client.Store. The events flow uses it for
// the validate-time SELECTs and the IP-mapping lookup; the timeline
// INSERT and realtime UPSERT live on this store too (called from
// internal/domain/events/, not from the client domain itself).
type ClientStore struct {
	pool *pgxpool.Pool
}

// NewClientStore constructs the store.
func NewClientStore(pool *pgxpool.Pool) *ClientStore {
	return &ClientStore{pool: pool}
}

// GetClientLastStatistics implements client.Store.
//
// Column order is locked: the validate state machine reads the
// returned struct positionally — column reordering breaks it.
func (s *ClientStore) GetClientLastStatistics(ctx context.Context, mac shared.MAC, orgID shared.OrgID) (client.LastStatistics, bool, error) {
	if s == nil || s.pool == nil {
		return client.LastStatistics{}, false, nil
	}
	const q = `
		SELECT
			timestamp, device_serial, userdevice_status, ssid, event_type,
			infra_id, band, channel, rssi, aaa_server,
			aaa_port, aaa_rtt, aaa_username, aaa_replymsg, vlan_id,
			ipv4_addresses, ipv6_addresses, is_stale
		FROM device_realtime_clients_new
		WHERE mac = $1 AND org_id = $2
		LIMIT 1
	`
	var (
		ts            sql.NullString
		deviceSerial  sql.NullString
		status        sql.NullString
		ssid          sql.NullString
		eventType     sql.NullString
		infraID       sql.NullInt64
		band          sql.NullString
		channel       sql.NullString
		rssi          sql.NullInt64
		aaaServer     sql.NullString
		aaaPort       sql.NullInt64
		aaaRTT        sql.NullInt64
		aaaUsername   sql.NullString
		aaaReplyMsg   sql.NullString
		vlanID        sql.NullInt64
		ipv4Addresses []string
		ipv6Addresses []string
		isStale       sql.NullBool
	)
	err := s.pool.QueryRow(ctx, q, clientMACQueryArg(mac), orgID.Int64()).Scan(
		&ts, &deviceSerial, &status, &ssid, &eventType,
		&infraID, &band, &channel, &rssi, &aaaServer,
		&aaaPort, &aaaRTT, &aaaUsername, &aaaReplyMsg, &vlanID,
		&ipv4Addresses, &ipv6Addresses, &isStale,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return client.LastStatistics{}, false, nil
		}
		return client.LastStatistics{}, false, err
	}

	out := client.LastStatistics{
		Timestamp:        nullStr(ts),
		UserDeviceStatus: nullStr(status),
		SSID:             nullStr(ssid),
		EventType:        nullStr(eventType),
		Band:             nullStr(band),
		Channel:          nullStr(channel),
		AAAServer:        nullStr(aaaServer),
		AAAUsername:      nullStr(aaaUsername),
		AAAReplyMsg:      nullStr(aaaReplyMsg),
		IPv4Addresses:    ipv4Addresses,
		IPv6Addresses:    ipv6Addresses,
	}
	if deviceSerial.Valid && deviceSerial.String != "" {
		// Realtime row stores MAC as 12-char hex without separators
		// (mirroring our MAC type's canonical form).
		if m, err := shared.ParseMAC(deviceSerial.String); err == nil {
			out.DeviceSerial = m
		}
	}
	if infraID.Valid {
		out.InfraID = shared.InfraID(infraID.Int64)
	}
	if rssi.Valid {
		v := rssi.Int64
		out.RSSI = &v
	}
	if aaaPort.Valid {
		v := aaaPort.Int64
		out.AAAPort = &v
	}
	if aaaRTT.Valid {
		v := aaaRTT.Int64
		out.AAARTT = &v
	}
	if vlanID.Valid {
		v := vlanID.Int64
		out.VlanID = &v
	}
	if isStale.Valid {
		out.IsStale = isStale.Bool
	}
	return out, true, nil
}

// GetClientLastRecordedStats implements client.Store.
//
// Two-tier fallback: try the realtime table first, then the most
// recent client.join in userdevice_events.
func (s *ClientStore) GetClientLastRecordedStats(ctx context.Context, mac shared.MAC, orgID shared.OrgID) (client.LastRecordedStats, bool, error) {
	if s == nil || s.pool == nil {
		return client.LastRecordedStats{}, false, nil
	}

	const realtimeQ = `
		SELECT ssid, band, channel
		FROM device_realtime_clients_new
		WHERE mac = $1 AND org_id = $2
		LIMIT 1
	`
	var ssid, band, channel sql.NullString
	err := s.pool.QueryRow(ctx, realtimeQ, clientMACQueryArg(mac), orgID.Int64()).Scan(&ssid, &band, &channel)
	if err == nil {
		return client.LastRecordedStats{
			SSID:    nullStr(ssid),
			Band:    nullStr(band),
			Channel: nullStr(channel),
		}, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return client.LastRecordedStats{}, false, err
	}

	// Realtime miss → fall through to userdevice_events.
	const eventsQ = `
		SELECT ssid, band, channel
		FROM userdevice_events
		WHERE mac = $1 AND event_type = 'client.join' AND org_id = $2
		ORDER BY timestamp DESC
		LIMIT 1
	`
	var ssid2, band2, channel2 sql.NullString
	err = s.pool.QueryRow(ctx, eventsQ, clientMACQueryArg(mac), orgID.Int64()).Scan(&ssid2, &band2, &channel2)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return client.LastRecordedStats{}, false, nil
		}
		return client.LastRecordedStats{}, false, err
	}
	return client.LastRecordedStats{
		SSID:    nullStr(ssid2),
		Band:    nullStr(band2),
		Channel: nullStr(channel2),
	}, true, nil
}

// GetLastClientIPv4 implements client.Store. The OR-condition on
// (aaa_username, mac) lets us track a client across different MAC
// rotations as long as the AAA identity persists.
func (s *ClientStore) GetLastClientIPv4(ctx context.Context, identity string, orgID shared.OrgID) ([]string, error) {
	if s == nil || s.pool == nil {
		return nil, nil
	}
	const q = `
		SELECT ipv4_addresses
		FROM device_realtime_clients_new
		WHERE (aaa_username = $1 OR mac = $1) AND org_id = $2
		ORDER BY timestamp DESC
		LIMIT 1
	`
	var addrs []string
	err := s.pool.QueryRow(ctx, q, identity, orgID.Int64()).Scan(&addrs)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return addrs, nil
}

// InsertClientEvent inserts one timeline row into userdevice_events
// — 25 columns, fixed order.
//
// Called by the events flow after ValidateEvent returns ok=true.
func (s *ClientStore) InsertClientEvent(ctx context.Context, tx pgx.Tx, ev *client.EventDetails) error {
	q := s.querierFor(tx)
	const stmt = `
		INSERT INTO userdevice_events (
			org_id, venue_id, infra_id, device_serial, timestamp,
			userdevice_status, ssid, channel, band, rssi,
			vlan, vendor, mac, event_type, connected_time,
			impact, payload, aaa_server, aaa_port, aaa_rtt,
			network_id, aaa_username, aaa_replymsg, aaa_attributes, aaa_vlan_id
		) VALUES (
			$1, $2, $3, $4, $5,
			$6, $7, $8, $9, $10,
			$11, $12, $13, $14, $15,
			$16, $17, $18, $19, $20,
			$21, $22, $23, $24::jsonb, $25
		)
	`
	mac := clientMACForEvent(ev)
	_, err := q.Exec(ctx, stmt,
		nullableOrgID(ev.OrgID),           // 1
		nullableVenueID(ev.VenueID),       // 2
		nullableInfraIDAsText(ev.InfraID), // 3 — userdevice_events.infra_id is TEXT
		nullableMAC(ev.DeviceSerial),      // 4
		ev.Timestamp,                // 5
		string(ev.UserDeviceStatus), // 6
		nullableStringValue(ev.SSID),     // 7 ssid
		nullableStringValue(ev.Channel),  // 8 channel
		nullableStringValue(ev.Band),     // 9 band
		ev.RSSI,                     // 10 rssi
		ev.VLAN,                     // 11 vlan TEXT[]
		ev.Vendor,                   // 12
		mac,                         // 13
		string(ev.EventType),        // 14
		ev.ConnectedTime,            // 15
		ev.Impact,                   // 16
		jsonString(ev.Payload),      // 17 payload (TEXT/JSONB; we leave it untyped to match historical behavior)
		nullableStringValue(ev.AAAServer),// 18
		ev.AAAPort,                  // 19
		ev.AAARTT,                   // 20
		ev.NetworkID,                // 21 network_id
		nullableStringValue(ev.AAAUsername),// 22
		nullableStringValue(ev.AAAReplyMsg),// 23
		jsonString(ev.AAAAttributes), // 24 aaa_attributes JSONB
		nullableStringValue(ev.AAAVlanID),// 25
	)
	return err
}

// clientMACForEvent picks the MAC representation for the timeline +
// realtime rows. All client events store the colon-form
// ("aa:bb:cc:dd:ee:ff") so the column is consistent across topology
// and notification flows (Python writes colon-form for both — ban
// events go through _format_mac_address, topology converts with
// replace("-",":"), and notification reuses the inner_payload value
// which is already colon-separated in production). Lookup queries
// must bind ColonForm() too — see helper clientMACQueryArg.
func clientMACForEvent(ev *client.EventDetails) any {
	if ev.MAC.IsZero() {
		return nil
	}
	return ev.MAC.ColonForm()
}

// clientMACQueryArg returns the value to bind into a `mac = $N`
// query so it matches the format clientMACForEvent writes. Empty
// string for zero MACs (the query will not match — caller handles).
func clientMACQueryArg(mac shared.MAC) string {
	if mac.IsZero() {
		return ""
	}
	return mac.ColonForm()
}

// UpsertClientRealtime implements the realtime UPSERT. This is the
// most complex SQL in the project — the column list AND the ON
// CONFLICT SET clause vary by event type. The column set + bind args
// are built dynamically.
//
// Returns nil-and-no-op when ev.OrgID is zero.
func (s *ClientStore) UpsertClientRealtime(ctx context.Context, tx pgx.Tx, ev *client.EventDetails) error {
	if ev.OrgID == 0 {
		return nil
	}

	// Field selection: the column ORDER is locked as the canonical
	// full set, then stripped per-event-type. The list order is
	// critical because the SET clause's `EXCLUDED.<col>` references
	// are positional.
	full := []string{
		"org_id", "venue_id", "infra_id", "device_serial", "timestamp",
		"userdevice_status", "ssid", "channel", "band", "rssi",
		"vlan_id", "vendor", "mac", "event_type", "client_type",
		"connected_time", "last_status_at", "aaa_server", "aaa_port", "aaa_rtt",
		"aaa_username", "aaa_replymsg", "channel_width", "rx_phy_rate", "tx_phy_rate",
		"aaa_attributes", "aaa_vlan_id", "ipv4_addresses", "mpsk_metadata", "port",
		"switches", "network_id",
	}

	// vlan_id derives from ev.VLAN[0]; computed locally without
	// mutating ev.
	var vlanID *int64
	if v := vlanIDFromVLAN(ev.VLAN); v != nil {
		vlanID = v
	}

	var cols []string
	switch ev.EventType {
	case client.EventClientLeave:
		// client.leave strips these 16 fields.
		drop := map[string]struct{}{
			"ssid": {}, "channel": {}, "band": {}, "rssi": {}, "vlan_id": {},
			"aaa_server": {}, "aaa_port": {}, "aaa_rtt": {},
			"aaa_username": {}, "aaa_replymsg": {},
			"channel_width": {}, "rx_phy_rate": {}, "tx_phy_rate": {},
			"aaa_attributes": {}, "aaa_vlan_id": {}, "mpsk_metadata": {},
		}
		for _, c := range full {
			if _, skip := drop[c]; !skip {
				cols = append(cols, c)
			}
		}
	case client.EventClientJoin:
		// Strip connected_time only; rx/tx_phy_rate forced to NULL.
		for _, c := range full {
			if c == "connected_time" {
				continue
			}
			cols = append(cols, c)
		}
	default:
		cols = append(cols, full...)
	}

	// Bind args in the same column order. Each column is one
	// placeholder; first_connected_at trails as a separate param.
	args := make([]any, 0, len(cols)+1)
	for _, c := range cols {
		args = append(args, realtimeFieldFor(ev, c, vlanID))
	}
	// first_connected_at — bind ev.Timestamp (the new payload's ts).
	// The ON CONFLICT side preserves the existing row's value, so
	// this is only used on the INSERT path.
	args = append(args, ev.Timestamp)

	// Build placeholder list ($1, $2, ..., $N, $N+1).
	placeholders := make([]string, 0, len(cols))
	for i := range cols {
		placeholders = append(placeholders, fmt.Sprintf("$%d", i+1))
	}
	insertPlaceholders := strings.Join(placeholders, ", ")
	firstConnectedPlaceholder := fmt.Sprintf("$%d", len(cols)+1)

	// Build the SET clause.
	setClauses := make([]string, 0, len(cols))
	for _, c := range cols {
		// switches and last_status_at have special handling; skip in the
		// generic loop and inject below.
		if c == "switches" || c == "last_status_at" {
			continue
		}
		setClauses = append(setClauses,
			fmt.Sprintf("%s = CASE WHEN device_realtime_clients_new.mac = EXCLUDED.mac THEN EXCLUDED.%s ELSE device_realtime_clients_new.%s END", c, c, c))
	}
	// first_connected_at preserved on conflict.
	setClauses = append(setClauses, "first_connected_at = device_realtime_clients_new.first_connected_at")

	// last_status_at: preserve for roaming/migrate.
	if ev.EventType == client.EventClientRoaming || ev.EventType == client.EventClientMigrate {
		setClauses = append(setClauses, "last_status_at = device_realtime_clients_new.last_status_at")
	} else {
		setClauses = append(setClauses, "last_status_at = EXCLUDED.last_status_at")
	}

	// switches: subtle. If the event has switches set, EXCLUDED
	// takes effect. Otherwise, on client.join we clear switches
	// when prior status is disconnected (otherwise preserve). For
	// other event types without switches, switches is not in the
	// SET clause at all.
	if len(ev.Switches) > 0 {
		setClauses = append(setClauses, "switches = EXCLUDED.switches")
	} else if ev.EventType == client.EventClientJoin {
		setClauses = append(setClauses,
			"switches = CASE WHEN device_realtime_clients_new.userdevice_status = 'disconnected' THEN NULL ELSE device_realtime_clients_new.switches END")
	}

	// is_stale always cleared by the realtime UPSERT — matches
	// connection_service stale-clearing semantics on join.
	setClauses = append(setClauses, "is_stale = false")

	stmt := fmt.Sprintf(`
		INSERT INTO device_realtime_clients_new (%s, first_connected_at)
		VALUES (%s, %s)
		ON CONFLICT (mac, org_id) DO UPDATE SET %s
	`, strings.Join(cols, ", "), insertPlaceholders, firstConnectedPlaceholder, strings.Join(setClauses, ", "))

	q := s.querierFor(tx)
	_, err := q.Exec(ctx, stmt, args...)
	return err
}

// realtimeFieldFor returns the bind value for one column. The mapping
// is hand-coded to keep the column-name → field translation explicit
// and to handle the null-vs-empty conventions correctly.
func realtimeFieldFor(ev *client.EventDetails, col string, vlanID *int64) any {
	switch col {
	case "org_id":
		return nullableOrgID(ev.OrgID)
	case "venue_id":
		return nullableVenueID(ev.VenueID)
	case "infra_id":
		return nullableInfraID(ev.InfraID)
	case "device_serial":
		return nullableMAC(ev.DeviceSerial)
	case "timestamp":
		return ev.Timestamp
	case "userdevice_status":
		return string(ev.UserDeviceStatus)
	case "ssid":
		return nullableStringValue(ev.SSID)
	case "channel":
		return nullableStringValue(ev.Channel)
	case "band":
		return nullableStringValue(ev.Band)
	case "rssi":
		return ev.RSSI
	case "vlan_id":
		return vlanID
	case "vendor":
		return nullableStringValue(ev.Vendor)
	case "mac":
		return clientMACForEvent(ev)
	case "event_type":
		return string(ev.EventType)
	case "client_type":
		return ev.ClientType
	case "connected_time":
		return ev.ConnectedTime
	case "last_status_at":
		// last_status_at = ev.Timestamp.
		return ev.Timestamp
	case "aaa_server":
		return nullableStringValue(ev.AAAServer)
	case "aaa_port":
		return ev.AAAPort
	case "aaa_rtt":
		return ev.AAARTT
	case "aaa_username":
		return nullableStringValue(ev.AAAUsername)
	case "aaa_replymsg":
		return nullableStringValue(ev.AAAReplyMsg)
	case "channel_width":
		return nullableStringValue(ev.ChannelWidth)
	case "rx_phy_rate", "tx_phy_rate":
		// Forced to NULL on client.join. For other events the field
		// is absent and adapts to NULL.
		return nil
	case "aaa_attributes":
		return jsonString(ev.AAAAttributes)
	case "aaa_vlan_id":
		return nullableStringValue(ev.AAAVlanID)
	case "ipv4_addresses":
		if len(ev.IPv4Addresses) == 0 {
			return nil
		}
		return ev.IPv4Addresses
	case "mpsk_metadata":
		return jsonString(ev.MpskMetadata)
	case "port":
		return nullableStringValue(ev.Port)
	case "switches":
		return jsonString(ev.Switches)
	case "network_id":
		return ev.NetworkID
	}
	return nil
}

// vlanIDFromVLAN converts the singleton VLAN list to an int pointer.
func vlanIDFromVLAN(vlan []string) *int64 {
	if len(vlan) == 0 {
		return nil
	}
	// Best-effort numeric parse; non-numeric VLAN tags fall through
	// as nil.
	if v := tryAtoi(vlan[0]); v != nil {
		return v
	}
	return nil
}

func tryAtoi(s string) *int64 {
	if s == "" {
		return nil
	}
	var v int64
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return nil
		}
		v = v*10 + int64(c-'0')
	}
	return &v
}

// querierFor reuses the package-level `querier` interface
// (defined in connection.go) so the same SQL paths work whether
// we're inside a tx or not.
func (s *ClientStore) querierFor(tx pgx.Tx) querier {
	if tx != nil {
		return tx
	}
	if s.pool == nil {
		return nilQuerier{}
	}
	return s.pool
}

// ---------------------------------------------------------------------
// Bind helpers — keep the SQL paths above readable. Each maps a Go
// zero value to NULL so pgx writes the right column shape.
// ---------------------------------------------------------------------

func nullStr(s sql.NullString) string {
	if s.Valid {
		return s.String
	}
	return ""
}

func nullableOrgID(o shared.OrgID) any {
	if o == 0 {
		return nil
	}
	return o.Int64()
}
func nullableVenueID(v shared.VenueID) any {
	if v == 0 {
		return nil
	}
	return v.Int64()
}
func nullableInfraID(i shared.InfraID) any {
	if i == 0 {
		return nil
	}
	return i.Int64()
}

// nullableInfraIDAsText renders an infra_id for columns typed TEXT
// (userdevice_events.infra_id), as opposed to the integer-typed
// columns. pgx refuses to coerce an int64 into a TEXT column, so
// the SQL bind layer must hand it the string form. Schema asymmetry:
// userdevice_events.infra_id is text; device_realtime_clients_new.infra_id
// is integer. Both live for historical reasons.
func nullableInfraIDAsText(i shared.InfraID) any {
	if i == 0 {
		return nil
	}
	return strconv.FormatInt(i.Int64(), 10)
}
func nullableMAC(m shared.MAC) any {
	if m.IsZero() {
		return nil
	}
	return m.String()
}

// nullableStringValue: separate from store/alerts.go's nullableString
// (which takes sql.NullString for Scan-result conversion). This one
// takes a Go string and emits nil for empty input — used at SQL bind
// time to map "" → NULL on the column.
func nullableStringValue(s string) any {
	if s == "" {
		return nil
	}
	return s
}
