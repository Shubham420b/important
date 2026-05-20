package store

// onlineUpsertSQL reads drcn_helper_topology, diffs against
// device_realtime_clients_new, INSERTs userdevice_events rows
// (wired-disconnect / connect / roam), then UPSERTs the realtime
// table. The EXCLUDED.timestamp > last_status_at guard is the
// linchpin — it prevents stale snapshots from clobbering live state.
// DO NOT alter without coordinating with downstream consumers.
const onlineUpsertSQL = `
WITH connected_ue AS (
	SELECT * FROM drcn_helper_topology
),
current_connected_ue AS (
	SELECT cue.timestamp::timestamp without time zone,
	       drcn.last_status_at AS prev_last_status_at,
	       cue.mac, drcn.mac AS prev_mac,
	       cue.device_serial, drcn.device_serial AS prev_device_serial,
	       cue.org_id, cue.venue_id, cue.infra_id, drcn.infra_id AS prev_infra_id,
	       cue.event_type,
	       cue.client_type, drcn.client_type AS prev_client_type,
	       'Minor' AS impact,
	       cue.userdevice_status, drcn.userdevice_status AS prev_userdevice_status,
	       cue.ssid, drcn.ssid AS prev_ssid,
	       CASE WHEN cue.client_type = 'wireless' THEN NULL ELSE cue.port END AS port,
	       drcn.port AS prev_port,
	       cue.vlan_id, drcn.vlan_id AS prev_vlan_id,
	       cue.channel, drcn.channel AS prev_channel,
	       cue.band, drcn.band AS prev_band,
	       cue.rssi, drcn.rssi AS prev_rssi,
	       cue.network_id, drcn.network_id AS prev_network_id,
	       cue.aaa_server,   drcn.aaa_server   AS prev_aaa_server,
	       cue.aaa_port,     drcn.aaa_port     AS prev_aaa_port,
	       cue.aaa_username, drcn.aaa_username AS prev_aaa_username,
	       cue.aaa_replymsg, drcn.aaa_replymsg AS prev_aaa_replymsg,
	       cue.aaa_rtt,      drcn.aaa_rtt      AS prev_aaa_rtt,
	       cue.aaa_attributes, cue.aaa_vlan_id
	FROM connected_ue cue
	LEFT JOIN device_realtime_clients_new drcn
	       ON (cue.mac = drcn.mac AND cue.org_id = drcn.org_id)
),
wired_disconnect_port AS (
	SELECT timestamp, mac, org_id, venue_id, infra_id, device_serial,
	       'disconnected' AS userdevice_status,
	       'client.leave.pipeline' AS event_type,
	       client_type, 'Minor' AS impact, prev_port AS port
	FROM current_connected_ue
	WHERE prev_mac IS NOT NULL
	  AND timestamp > prev_last_status_at
	  AND prev_userdevice_status = 'connected'
	  AND (device_serial != prev_device_serial OR port != prev_port)
	  AND client_type = 'wired'
	  AND prev_client_type = 'wired'
),
insert_wired_port AS (
	INSERT INTO userdevice_events
		(timestamp, org_id, venue_id, infra_id, device_serial, mac, userdevice_status, event_type, impact, port)
	SELECT timestamp::timestamp without time zone,
	       org_id::bigint, venue_id::bigint, infra_id::text,
	       device_serial::text, mac::text, userdevice_status::text,
	       event_type::text, impact::text, port::text
	FROM wired_disconnect_port
	RETURNING *
),
connect_event AS (
	SELECT timestamp, mac, device_serial, org_id, venue_id, infra_id,
	       event_type, impact, userdevice_status,
	       ssid, port, vlan_id, channel, band, rssi,
	       aaa_server, aaa_port, aaa_username, aaa_replymsg, aaa_rtt,
	       aaa_attributes, aaa_vlan_id
	FROM current_connected_ue
	WHERE prev_mac IS NULL
	   OR ((prev_userdevice_status = 'disconnected'
	        OR (client_type = 'wired' AND (prev_device_serial != device_serial OR port != prev_port)))
	       AND timestamp > prev_last_status_at)
),
roam_event AS (
	SELECT timestamp, mac, device_serial, org_id, venue_id, infra_id,
	       userdevice_status,
	       'client.roaming.pipeline' AS event_type,
	       impact, ssid, channel, band, rssi, vlan_id,
	       json_build_object(
	         'source',           'batch',
	         'old_infra_id',     prev_infra_id,
	         'new_infra_id',     infra_id,
	         'old_band',         prev_band,
	         'new_band',         band,
	         'old_channel',      prev_channel,
	         'new_channel',      channel,
	         'old_signal',       prev_rssi,
	         'new_signal',       rssi,
	         'old_ssid',         prev_ssid,
	         'new_ssid',         ssid,
	         'old_vlan_id',      prev_vlan_id,
	         'new_vlan_id',      vlan_id,
	         'old_aaa_server',   prev_aaa_server,
	         'new_aaa_server',   aaa_server,
	         'old_aaa_port',     prev_aaa_port,
	         'new_aaa_port',     aaa_port,
	         'old_aaa_username', prev_aaa_username,
	         'new_aaa_username', aaa_username,
	         'old_aaa_replymsg', prev_aaa_replymsg,
	         'new_aaa_replymsg', aaa_replymsg,
	         'old_aaa_rtt',      prev_aaa_rtt,
	         'new_aaa_rtt',      aaa_rtt
	       )::text AS payload
	FROM current_connected_ue
	WHERE prev_mac IS NOT NULL
	  AND timestamp > prev_last_status_at
	  AND prev_userdevice_status = 'connected'
	  AND (device_serial != prev_device_serial OR band != prev_band OR ssid != prev_ssid)
	  AND client_type = 'wireless'
	  AND prev_client_type = 'wireless'
),
insert_connect_event AS (
	INSERT INTO userdevice_events
		(timestamp, org_id, venue_id, infra_id, device_serial, mac, userdevice_status, event_type, impact,
		 ssid, port, vlan, channel, band, rssi, aaa_server, aaa_port, aaa_username, aaa_replymsg, aaa_rtt,
		 aaa_attributes, aaa_vlan_id)
	SELECT timestamp::timestamp without time zone,
	       org_id::bigint, venue_id::bigint, infra_id::text,
	       device_serial::text, mac::text, userdevice_status::text,
	       event_type::text, impact::text, ssid::text, port::text,
	       CASE WHEN vlan_id IS NULL THEN NULL ELSE ARRAY[vlan_id::text]::text[] END AS vlan,
	       channel::text, band::text, rssi::int,
	       aaa_server::text, aaa_port::int, aaa_username::text, aaa_replymsg::text, aaa_rtt::int,
	       aaa_attributes::jsonb, aaa_vlan_id::int
	FROM connect_event
	RETURNING *
),
insert_roam_event AS (
	INSERT INTO userdevice_events
		(timestamp, org_id, venue_id, infra_id, device_serial, mac, userdevice_status, event_type, impact,
		 ssid, vlan, channel, band, rssi, payload)
	SELECT timestamp::timestamp without time zone,
	       org_id::bigint, venue_id::bigint, infra_id::text,
	       device_serial::text, mac::text, userdevice_status::text,
	       event_type::text, impact::text, ssid::text,
	       CASE WHEN vlan_id IS NULL THEN NULL ELSE ARRAY[vlan_id::text]::text[] END AS vlan,
	       channel::text, band::text, rssi::int, payload::text
	FROM roam_event
)
INSERT INTO device_realtime_clients_new
	(timestamp, last_status_at, ip_address_ts, org_id, venue_id, infra_id, device_serial,
	 userdevice_status, vendor, band, channel, connected_time, rssi, ssid, mac,
	 ipv4_addresses, ipv6_addresses, client_type, event_type, rx_phy_rate, tx_phy_rate,
	 port, network_id, channel_width, vlan_id, aaa_server, aaa_port, aaa_username,
	 aaa_replymsg, aaa_rtt, aaa_attributes, aaa_vlan_id, first_connected_at)
SELECT timestamp::timestamp without time zone,
       timestamp::timestamp without time zone,
       timestamp::timestamp without time zone,
       org_id, venue_id, infra_id, device_serial, userdevice_status,
       vendor::text, band, channel, connected_time::bigint, rssi, ssid, mac,
       CASE WHEN ipv4_addresses IS NULL THEN NULL ELSE ARRAY[ipv4_addresses] END,
       CASE WHEN ipv6_addresses IS NULL THEN NULL ELSE ARRAY[ipv6_addresses] END,
       client_type, event_type, rx_phy_rate, tx_phy_rate, port, network_id::integer,
       channel_width, vlan_id, aaa_server, aaa_port, aaa_username, aaa_replymsg, aaa_rtt,
       aaa_attributes::jsonb, aaa_vlan_id::integer, timestamp::timestamp without time zone
FROM connected_ue
ON CONFLICT (mac, org_id) DO UPDATE SET
	timestamp = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at THEN EXCLUDED.timestamp ELSE device_realtime_clients_new.timestamp END,
	last_status_at = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at
	                       AND (device_realtime_clients_new.userdevice_status != 'connected'
	                            OR EXCLUDED.device_serial != device_realtime_clients_new.device_serial
	                            OR EXCLUDED.band          != device_realtime_clients_new.band
	                            OR EXCLUDED.network_id    != device_realtime_clients_new.network_id)
	                  THEN EXCLUDED.timestamp ELSE device_realtime_clients_new.last_status_at END,
	org_id = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at THEN EXCLUDED.org_id ELSE device_realtime_clients_new.org_id END,
	venue_id = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at THEN EXCLUDED.venue_id ELSE device_realtime_clients_new.venue_id END,
	infra_id = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at THEN EXCLUDED.infra_id ELSE device_realtime_clients_new.infra_id END,
	device_serial = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at THEN EXCLUDED.device_serial ELSE device_realtime_clients_new.device_serial END,
	userdevice_status = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at THEN EXCLUDED.userdevice_status ELSE device_realtime_clients_new.userdevice_status END,
	band = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at
	             THEN CASE WHEN EXCLUDED.client_type = 'wired' THEN NULL ELSE EXCLUDED.band END
	             ELSE device_realtime_clients_new.band END,
	channel = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at
	                THEN CASE WHEN EXCLUDED.client_type = 'wired' THEN NULL ELSE EXCLUDED.channel END
	                ELSE device_realtime_clients_new.channel END,
	connected_time = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at THEN EXCLUDED.connected_time ELSE device_realtime_clients_new.connected_time END,
	rssi = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at
	             THEN CASE WHEN EXCLUDED.client_type = 'wired' THEN NULL ELSE EXCLUDED.rssi END
	             ELSE device_realtime_clients_new.rssi END,
	vendor = EXCLUDED.vendor,
	ssid = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at
	             THEN CASE WHEN EXCLUDED.client_type = 'wired' THEN NULL ELSE EXCLUDED.ssid END
	             ELSE device_realtime_clients_new.ssid END,
	ipv4_addresses = CASE WHEN (device_realtime_clients_new.ipv4_addresses IS NULL
	                            OR device_realtime_clients_new.ipv4_addresses = '{}'
	                            OR EXCLUDED.ipv4_addresses[1] IS DISTINCT FROM device_realtime_clients_new.ipv4_addresses[1])
	                       AND EXCLUDED.timestamp > device_realtime_clients_new.last_status_at
	                       AND array_length(EXCLUDED.ipv4_addresses, 1) > 0
	                  THEN EXCLUDED.ipv4_addresses ELSE device_realtime_clients_new.ipv4_addresses END,
	ipv6_addresses = CASE WHEN (device_realtime_clients_new.ipv6_addresses IS NULL
	                            OR device_realtime_clients_new.ipv6_addresses = '{}'
	                            OR EXCLUDED.ipv6_addresses[1] IS DISTINCT FROM device_realtime_clients_new.ipv6_addresses[1])
	                       AND EXCLUDED.timestamp > device_realtime_clients_new.last_status_at
	                       AND array_length(EXCLUDED.ipv6_addresses, 1) > 0
	                  THEN EXCLUDED.ipv6_addresses ELSE device_realtime_clients_new.ipv6_addresses END,
	ip_address_ts = CASE WHEN (device_realtime_clients_new.ipv4_addresses IS NULL
	                           OR device_realtime_clients_new.ipv4_addresses = '{}'
	                           OR EXCLUDED.ipv4_addresses[1] IS DISTINCT FROM device_realtime_clients_new.ipv4_addresses[1])
	                      AND EXCLUDED.timestamp > device_realtime_clients_new.last_status_at
	                      AND array_length(EXCLUDED.ipv4_addresses, 1) > 0
	                  THEN EXCLUDED.timestamp ELSE device_realtime_clients_new.ip_address_ts END,
	client_type = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at THEN EXCLUDED.client_type ELSE device_realtime_clients_new.client_type END,
	event_type = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at THEN EXCLUDED.event_type ELSE device_realtime_clients_new.event_type END,
	rx_phy_rate = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at
	                    THEN CASE WHEN EXCLUDED.client_type = 'wired' THEN NULL ELSE EXCLUDED.rx_phy_rate END
	                    ELSE device_realtime_clients_new.rx_phy_rate END,
	tx_phy_rate = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at
	                    THEN CASE WHEN EXCLUDED.client_type = 'wired' THEN NULL ELSE EXCLUDED.tx_phy_rate END
	                    ELSE device_realtime_clients_new.tx_phy_rate END,
	port = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at THEN EXCLUDED.port ELSE device_realtime_clients_new.port END,
	network_id = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at
	                   THEN CASE WHEN EXCLUDED.client_type = 'wired' THEN NULL ELSE EXCLUDED.network_id END
	                   ELSE device_realtime_clients_new.network_id END,
	switches = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at
	                 AND device_realtime_clients_new.userdevice_status = 'disconnected'
	             THEN NULL ELSE device_realtime_clients_new.switches END,
	channel_width = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at
	                      THEN CASE WHEN EXCLUDED.client_type = 'wired' THEN NULL ELSE EXCLUDED.channel_width END
	                      ELSE device_realtime_clients_new.channel_width END,
	vlan_id = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at THEN EXCLUDED.vlan_id ELSE device_realtime_clients_new.vlan_id END,
	aaa_server   = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at THEN EXCLUDED.aaa_server   ELSE device_realtime_clients_new.aaa_server END,
	aaa_port     = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at THEN EXCLUDED.aaa_port     ELSE device_realtime_clients_new.aaa_port END,
	aaa_username = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at AND EXCLUDED.aaa_username IS NOT NULL THEN EXCLUDED.aaa_username ELSE device_realtime_clients_new.aaa_username END,
	aaa_replymsg = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at THEN EXCLUDED.aaa_replymsg ELSE device_realtime_clients_new.aaa_replymsg END,
	aaa_rtt      = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at THEN EXCLUDED.aaa_rtt      ELSE device_realtime_clients_new.aaa_rtt END,
	aaa_attributes = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at THEN EXCLUDED.aaa_attributes ELSE device_realtime_clients_new.aaa_attributes END,
	aaa_vlan_id    = CASE WHEN EXCLUDED.timestamp > device_realtime_clients_new.last_status_at THEN EXCLUDED.aaa_vlan_id    ELSE device_realtime_clients_new.aaa_vlan_id END,
	first_connected_at = COALESCE(device_realtime_clients_new.first_connected_at, EXCLUDED.first_connected_at)
`

// offlineUpsertSQL marks DB-connected clients as disconnected when
// they're absent from the latest snapshot. Parameterised
// ANY($1::text[]) instead of IN-list interpolation.
const offlineUpsertSQL = `
WITH disconnected_ue AS (
	SELECT now()::timestamp(0) without time zone AS timestamp,
	       prev_cue.mac, prev_cue.device_serial,
	       prev_cue.org_id, prev_cue.venue_id, prev_cue.infra_id,
	       'disconnected' AS userdevice_status,
	       'client.leave.pipeline' AS event_type,
	       prev_cue.client_type,
	       CASE WHEN prev_cue.client_type = 'wired' THEN prev_cue.port ELSE NULL END AS port,
	       prev_cue.ssid, prev_cue.band, prev_cue.channel, prev_cue.rssi
	FROM device_realtime_clients_new prev_cue
	LEFT JOIN drcn_helper_topology cue
	       ON (prev_cue.org_id = cue.org_id AND prev_cue.mac = cue.mac)
	WHERE prev_cue.device_serial = ANY($1::text[])
	  AND prev_cue.userdevice_status = 'connected'
	  AND cue.mac IS NULL
	  AND (prev_cue.infra_id != -1 OR prev_cue.infra_id IS NULL)
	  AND NOW() - prev_cue.last_status_at > interval '1 minute'
),
insert_into_events AS (
	INSERT INTO userdevice_events
		(timestamp, mac, org_id, venue_id, infra_id, device_serial,
		 userdevice_status, event_type, impact, port, ssid, band, channel)
	SELECT timestamp::timestamp without time zone, mac, org_id, venue_id, infra_id::text,
	       device_serial, userdevice_status, event_type, 'Minor' AS impact,
	       port, ssid, band, channel
	FROM disconnected_ue
	RETURNING *
)
INSERT INTO device_realtime_clients_new
	(timestamp, last_status_at, mac, org_id, venue_id, infra_id, device_serial,
	 userdevice_status, event_type, client_type)
SELECT timestamp::timestamp without time zone,
       timestamp::timestamp without time zone,
       mac, org_id, venue_id, infra_id, device_serial,
       userdevice_status, event_type, client_type
FROM disconnected_ue
ON CONFLICT (mac, org_id) DO UPDATE SET
	timestamp = EXCLUDED.timestamp,
	last_status_at = EXCLUDED.last_status_at,
	userdevice_status = EXCLUDED.userdevice_status,
	event_type = EXCLUDED.event_type
`

// switchRealtimeUpsertSQL aggregates per-mac switches JSON from
// device_switch_clients (filtered to the just-touched parent serials)
// and UPSERTs into device_realtime_clients_new.
const switchRealtimeUpsertSQL = `
WITH macs AS (
	SELECT DISTINCT mac FROM device_switch_clients
	WHERE device_serial = ANY($1::text[])
),
connected_ue AS (
	SELECT
		min(timestamp) AS timestamp,
		min(vendor)    AS vendor,
		mac,
		jsonb_agg(
			json_build_object(
				'infra_id',       infra_id,
				'mac_address',    device_serial,
				'port',           port,
				'vlan',           vlan,
				'last_connected', timestamp
			)
		) AS switches,
		org_id
	FROM device_switch_clients
	WHERE userdevice_status = 'connected'
	  AND mac IN (SELECT mac FROM macs)
	GROUP BY mac, org_id
),
connected_ue_with_meta_data AS (
	SELECT connected_ue.*,
	       (switches->0->>'mac_address') AS device_serial_str,
	       -1 AS infra_id_default
	FROM connected_ue
	LEFT JOIN "Infrastructure" infra
	  ON ((switches->0->>'infra_id')::integer = infra.infra_item_id)
)
INSERT INTO device_realtime_clients_new
	(timestamp, last_status_at, org_id, venue_id, infra_id, device_serial,
	 userdevice_status, mac, vendor, event_type, client_type, switches, first_connected_at)
SELECT timestamp, timestamp, org_id,
       NULL::integer AS venue_id,
       -1 AS infra_id,
       device_serial_str AS device_serial,
       'connected' AS userdevice_status,
       mac, vendor,
       'client.join.pipeline' AS event_type,
       'wired' AS client_type,
       switches, timestamp
FROM connected_ue_with_meta_data
ON CONFLICT (mac, org_id) DO UPDATE SET
	timestamp = now()::timestamp,
	last_status_at = CASE WHEN (device_realtime_clients_new.client_type = 'wired'
	                            AND (device_realtime_clients_new.infra_id = -1
	                                 OR (device_realtime_clients_new.infra_id != -1
	                                     AND device_realtime_clients_new.userdevice_status = 'disconnected')))
	                       THEN EXCLUDED.last_status_at
	                       ELSE device_realtime_clients_new.last_status_at END,
	org_id = CASE WHEN (device_realtime_clients_new.client_type = 'wired'
	                    AND (device_realtime_clients_new.infra_id = -1
	                         OR (device_realtime_clients_new.infra_id != -1
	                             AND device_realtime_clients_new.userdevice_status = 'disconnected')))
	               THEN EXCLUDED.org_id
	               ELSE device_realtime_clients_new.org_id END,
	venue_id = CASE WHEN (device_realtime_clients_new.client_type = 'wired'
	                      AND (device_realtime_clients_new.infra_id = -1
	                           OR (device_realtime_clients_new.infra_id != -1
	                               AND device_realtime_clients_new.userdevice_status = 'disconnected')))
	                 THEN EXCLUDED.venue_id
	                 ELSE device_realtime_clients_new.venue_id END,
	infra_id = CASE WHEN (device_realtime_clients_new.client_type = 'wired'
	                      AND (device_realtime_clients_new.infra_id = -1
	                           OR (device_realtime_clients_new.infra_id != -1
	                               AND device_realtime_clients_new.userdevice_status = 'disconnected')))
	                 THEN EXCLUDED.infra_id
	                 ELSE device_realtime_clients_new.infra_id END,
	device_serial = CASE WHEN (device_realtime_clients_new.client_type = 'wired'
	                           AND (device_realtime_clients_new.infra_id = -1
	                                OR (device_realtime_clients_new.infra_id != -1
	                                    AND device_realtime_clients_new.userdevice_status = 'disconnected')))
	                      THEN EXCLUDED.device_serial
	                      ELSE device_realtime_clients_new.device_serial END,
	event_type = CASE WHEN (device_realtime_clients_new.client_type = 'wired'
	                        AND (device_realtime_clients_new.infra_id = -1
	                             OR (device_realtime_clients_new.infra_id != -1
	                                 AND device_realtime_clients_new.userdevice_status = 'disconnected')))
	                   THEN EXCLUDED.event_type
	                   ELSE device_realtime_clients_new.event_type END,
	client_type = CASE WHEN (device_realtime_clients_new.client_type = 'wired'
	                         AND (device_realtime_clients_new.infra_id = -1
	                              OR (device_realtime_clients_new.infra_id != -1
	                                  AND device_realtime_clients_new.userdevice_status = 'disconnected')))
	                    THEN EXCLUDED.client_type
	                    ELSE device_realtime_clients_new.client_type END,
	userdevice_status = CASE WHEN (device_realtime_clients_new.client_type = 'wired'
	                               AND (device_realtime_clients_new.infra_id = -1
	                                    OR (device_realtime_clients_new.infra_id != -1
	                                        AND device_realtime_clients_new.userdevice_status = 'disconnected')))
	                          THEN 'connected'
	                          ELSE device_realtime_clients_new.userdevice_status END,
	switches = EXCLUDED.switches,
	first_connected_at = COALESCE(device_realtime_clients_new.first_connected_at, EXCLUDED.first_connected_at)
`
