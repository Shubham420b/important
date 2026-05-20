import os
from typing import Any, Dict

from src.utils.logger import LoggerService

logger = LoggerService().get_logger(__name__, '/notifications/notificationModule')

def disconnect_ap_client_query(
) -> str:
   database_query = f"""
         WITH disconnected_ap_ue_event AS (
            SELECT 
               org_id,
               venue_id,
               infra_id,
               device_serial,
               mac,
               vendor,
               now()::timestamp AS timestamp,
               'disconnected' AS userdevice_status,
               'pipeline.ap.down' AS event_type,
               'Minor' AS impact,
               CASE 
                  WHEN client_type = 'wired' THEN port 
                  ELSE NULL 
               END AS port,
               ssid,
               band,
               channel
            FROM device_realtime_clients_new 
            WHERE device_serial = %s 
               AND userdevice_status = 'connected' 
               AND infra_id != -1
         ),
         inserted_ap_ue_event AS (
            INSERT INTO userdevice_events (
               timestamp,
               org_id,
               venue_id,
               infra_id,
               device_serial,
               userdevice_status,
               mac,
               vendor,
               event_type,
               impact,
               ssid,
               band,
               channel,
               port
            )
            SELECT 
               timestamp,
               org_id,
               venue_id,
               infra_id,
               device_serial,
               userdevice_status,
               mac,
               vendor,
               event_type,
               impact,
               ssid,
               band,
               channel,
               port
            FROM disconnected_ap_ue_event
            RETURNING *
         )
         UPDATE device_realtime_clients_new drcn
         SET
            userdevice_status = 'disconnected',
            timestamp = iue.timestamp,
            last_status_at = iue.timestamp,
            event_type = 'pipeline.ap.down',
            is_stale = false
         FROM inserted_ap_ue_event iue
         WHERE drcn.mac = iue.mac
            AND drcn.device_serial = iue.device_serial"""
   return database_query
   
def disconnect_switch_client_query(
) -> str:
   database_query = f"""
         WITH disconnected_ue_event AS (
            SELECT 
               org_id,
               venue_id,
               infra_id,
               device_serial,
               mac,
               vendor,
               now()::timestamp AS timestamp,
               'disconnected' AS userdevice_status,
               'pipeline.switch.down' AS event_type,
               'Minor' AS impact,
               port,
               vlan
            FROM device_switch_clients 
            WHERE device_serial = %s 
               AND userdevice_status = 'connected'
         ),
         inserted_ue_event AS (
            INSERT INTO userdevice_events (
               timestamp,
               org_id,
               venue_id,
               infra_id,
               device_serial,
               userdevice_status,
               mac,
               vendor,
               event_type,
               impact,
               port,
               vlan
            )
            SELECT 
               disconnected_ue_event.timestamp,
               disconnected_ue_event.org_id,
               disconnected_ue_event.venue_id,
               disconnected_ue_event.infra_id,
               disconnected_ue_event.device_serial,
               disconnected_ue_event.userdevice_status,
               disconnected_ue_event.mac,
               disconnected_ue_event.vendor,
               disconnected_ue_event.event_type,
               disconnected_ue_event.impact,
               disconnected_ue_event.port,
               disconnected_ue_event.vlan
            FROM disconnected_ue_event
            LEFT JOIN device_realtime_clients_new drcn
               ON (disconnected_ue_event.mac = drcn.mac 
                  AND disconnected_ue_event.org_id = drcn.org_id)
            WHERE drcn.infra_id IS NULL 
               OR drcn.infra_id = -1
         ),
         update_disconnected_ue AS (
            UPDATE device_switch_clients dsc
            SET
               userdevice_status = 'disconnected',
               timestamp = iue.timestamp,
               is_stale = false
            FROM disconnected_ue_event iue
            WHERE dsc.mac = iue.mac
               AND dsc.device_serial = iue.device_serial
            RETURNING 
               dsc.mac,
               dsc.device_serial,
               dsc.org_id
         ),
         connected_ue AS (
            SELECT 
               min(timestamp) AS timestamp,
               min(vendor) AS vendor,
               device_switch_clients.mac,
               jsonb_agg(
                  json_build_object(
                     'infra_id', infra_id,
                     'mac_address', device_switch_clients.device_serial,
                     'port', port,
                     'vlan', vlan,
                     'last_connected', timestamp
                  )
               ) AS switches
            FROM device_switch_clients 
            JOIN update_disconnected_ue udcue
               ON (device_switch_clients.mac = udcue.mac 
                  AND device_switch_clients.device_serial != udcue.device_serial
                  AND userdevice_status = 'connected')
            GROUP BY 
               device_switch_clients.mac,
               device_switch_clients.org_id
         ),
         connected_ue_with_meta_data AS (
            SELECT 
               connected_ue.*,
               mac_address AS device_serial,
               org_id,
               venue_id,
               -1 AS infra_id
            FROM connected_ue
            LEFT JOIN public.\"Infrastructure\" infra
               ON ((switches->0->>'infra_id')::integer = infra.infra_item_id)
         ),
         withisolateue AS (
            SELECT 
               coalesce(cue.mac, update_disconnected_ue.mac) AS mac,
               cue.switches,
               cue.timestamp,
               cue.vendor,
               cue.device_serial,
               cue.org_id,
               cue.venue_id,
               cue.infra_id
            FROM update_disconnected_ue
            LEFT JOIN connected_ue_with_meta_data cue
               ON (cue.mac = update_disconnected_ue.mac)
         ),
         realtime_disconnect_ue AS (
            SELECT 
               udue.mac,
               udue.org_id
            FROM update_disconnected_ue udue
            LEFT JOIN connected_ue_with_meta_data cue
               ON (cue.mac = udue.mac 
                  AND cue.org_id = udue.org_id)
            WHERE cue.mac IS NULL
            GROUP BY 
               udue.mac,
               udue.org_id
         ),
         realtime_connect_ue AS (
            SELECT * 
            FROM connected_ue_with_meta_data
         ),
         update_disconnect_wireless_ue AS (
            UPDATE device_realtime_clients_new
            SET switches = CASE 
                  WHEN device_realtime_clients_new.userdevice_status = 'connected' THEN NULL 
                  ELSE device_realtime_clients_new.switches 
               END
            FROM realtime_disconnect_ue rdcue
            WHERE device_realtime_clients_new.mac = rdcue.mac 
               AND device_realtime_clients_new.org_id = rdcue.org_id 
               AND device_realtime_clients_new.client_type = 'wireless'
         ),
         update_disconnect_wired_ue AS (
            UPDATE device_realtime_clients_new drcnw
            SET 
               switches = CASE 
                  WHEN (drcnw.userdevice_status = 'connected' AND drcnw.infra_id != -1) THEN NULL 
                  ELSE drcnw.switches 
               END,
               userdevice_status = CASE 
                  WHEN drcnw.infra_id = -1 THEN 'disconnected' 
                  ELSE drcnw.userdevice_status 
               END,
               timestamp = now()::timestamp,
               last_status_at = CASE 
                  WHEN drcnw.infra_id = -1 THEN now()::timestamp 
                  ELSE drcnw.last_status_at 
               END,
               event_type = CASE 
                  WHEN drcnw.infra_id = -1 THEN 'pipeline.switch.down' 
                  ELSE drcnw.event_type 
               END
            FROM realtime_disconnect_ue rdcue
            WHERE drcnw.mac = rdcue.mac 
               AND drcnw.org_id = rdcue.org_id 
               AND drcnw.client_type = 'wired'
         ),
         update_json_only AS (
            UPDATE device_realtime_clients_new drcnj
            SET switches = rcue.switches
            FROM realtime_connect_ue rcue
            WHERE drcnj.mac = rcue.mac 
               AND drcnj.org_id = rcue.org_id 
               AND (
                  drcnj.client_type = 'wireless' 
                  OR (drcnj.infra_id != -1 AND drcnj.userdevice_status = 'connected')
               )
         )
         UPDATE device_realtime_clients_new drcn
         SET 
            timestamp = now()::timestamp,
            last_status_at = rcue.timestamp,
            org_id = rcue.org_id,
            venue_id = rcue.venue_id,
            infra_id = rcue.infra_id,
            device_serial = rcue.device_serial,
            event_type = 'client.join.pipeline',
            switches = rcue.switches,
            userdevice_status = 'connected'
         FROM realtime_connect_ue rcue
         WHERE drcn.mac = rcue.mac 
            AND drcn.org_id = rcue.org_id 
            AND drcn.client_type = 'wired' 
            AND (drcn.infra_id = -1 OR drcn.userdevice_status = 'disconnected')"""

   return database_query

def update_infra_realtime_status_query(
   current_status: str,
   additional_fields: Dict[str, Any],
) -> str:
      database_query = f"""UPDATE public.\"Infrastructure\" SET """
      if current_status == "connected":
         database_query = database_query + f"""public_ip = %s, """
      if additional_fields.get("cert_metadata"):
          database_query = database_query + f"""cert_metadata = %s, """
      if additional_fields.get("reboot_reason"):
          database_query = database_query + f"""last_reboot_reason = %s, """
      if additional_fields.get("tip_infra_model"):
         database_query = database_query + f"""tip_infra_model = %s, """
          
      database_query = database_query + f"""
         dhcp_vsi = %s,
         status = %s,
         is_stale = false,
         real_infra = %s,
         initialized = %s,
         last_status_at = CASE 
            WHEN status != %s THEN now() 
            ELSE coalesce(last_status_at, now()) 
         END,
         first_connected_at = coalesce(first_connected_at, %s),
         last_disconnected_at = coalesce(%s, last_disconnected_at),
         last_connected_at = coalesce(%s, last_connected_at),
         alarm_triggered = CASE 
            WHEN status != %s THEN
               CASE 
                  WHEN status = 'pending' THEN alarm_triggered
                  ELSE
                     CASE 
                        WHEN alarm_triggered = 3 THEN 1
                        ELSE
                           CASE 
                              WHEN alarm_triggered = 1 THEN 0
                              ELSE
                                 CASE 
                                    WHEN alarm_triggered = 0 THEN 1
                                    ELSE
                                       CASE 
                                          WHEN alarm_triggered = 2 AND status = 'disconnected' THEN -1
                                          ELSE
                                             CASE 
                                                WHEN alarm_triggered = -1 AND status = 'connected' THEN 2
                                                ELSE alarm_triggered
                                             END
                                       END
                                 END
                           END
                     END
               END
            ELSE alarm_triggered
         END
         WHERE mac_address = %s
            AND is_active = %s"""
      return database_query


def disconnect_client_query(
   device_serial: str
) -> tuple:
    try:
        update_ue_query = f"""
            with
            disconnected_ap_ue_event as (
               select org_id,venue_id,infra_id,device_serial,mac,vendor,now()::timestamp as timestamp,
               'disconnected' as userdevice_status,
               'pipeline.ap.down' as event_type,
               'Minor' as impact,
               case when client_type = 'wired' then port else null end as port,
               ssid, band, channel
               from device_realtime_clients_new where device_serial = %s and userdevice_status = 'connected' and infra_id != -1      
               ),
               inserted_ap_ue_event as (
               insert into userdevice_events
               (timestamp, org_id,venue_id,infra_id,device_serial,userdevice_status,mac,vendor,event_type,impact, ssid, band, channel, port)
               select timestamp,org_id, venue_id,
               infra_id,
               device_serial,
               userdevice_status,
               mac, vendor,
               event_type,
               impact,
               ssid, band, channel, port
               from disconnected_ap_ue_event
               returning *
               )
                  update device_realtime_clients_new drcn
                        set userdevice_status = 'disconnected',
                     timestamp = iue.timestamp,
                        last_status_at = iue.timestamp,
                        event_type = 'pipeline.ap.down'
                        from inserted_ap_ue_event iue
                        where drcn.mac = iue.mac and drcn.device_serial = iue.device_serial"""

        update_ue_params = (device_serial,)

        update_ue_query = f"""with
               disconnected_ue_event as (
                  select org_id,venue_id,infra_id,device_serial,mac,vendor,now()::timestamp as timestamp,
                  'disconnected' as userdevice_status,
                  'pipeline.switch.down' as event_type,
                  'Minor' as impact,
                     port,vlan
                  from device_switch_clients where device_serial = %s and userdevice_status = 'connected'         
                  ),
                  inserted_ue_event as (
                  insert into userdevice_events
                  (timestamp, org_id,venue_id,infra_id,device_serial,userdevice_status,mac,vendor,event_type,impact,port,vlan)
                  select disconnected_ue_event.timestamp,
                  disconnected_ue_event.org_id,
                  disconnected_ue_event.venue_id,
                  disconnected_ue_event.infra_id,
                  disconnected_ue_event.device_serial,
                  disconnected_ue_event.userdevice_status,
                  disconnected_ue_event.mac,
                  disconnected_ue_event.vendor,
                  disconnected_ue_event.event_type,
                  disconnected_ue_event.impact,
                  disconnected_ue_event.port,
                  disconnected_ue_event.vlan
                  from disconnected_ue_event
                  left join device_realtime_clients_new drcn
                  on (disconnected_ue_event.mac = drcn.mac and disconnected_ue_event.org_id = drcn.org_id)
                  where drcn.infra_id is null or drcn.infra_id = -1
               ),
               update_disconnected_ue as (
                     update device_switch_clients dsc
                           set userdevice_status = 'disconnected',
                              timestamp = iue.timestamp
                           from disconnected_ue_event iue
                           where dsc.mac = iue.mac and dsc.device_serial = iue.device_serial
                           returning dsc.mac,dsc.device_serial, dsc.org_id
                     ),
               connected_ue as(
               select
                  min(timestamp) as timestamp,
                  min(vendor) as vendor,
                  device_switch_clients.mac,
               jsonb_agg(
                  json_build_object(
                     'infra_id',infra_id,
                     'mac_address',device_switch_clients.device_serial,
                     'port', port,
                     'vlan', vlan,
                  'last_connected',timestamp
                     )) as switches
                  from device_switch_clients join update_disconnected_ue udcue
                  on (device_switch_clients.mac = udcue.mac and device_switch_clients.device_serial != udcue.device_serial  and userdevice_status = 'connected')
                  group by device_switch_clients.mac,device_switch_clients.org_id
               ),
               connected_ue_with_meta_data as(
               select connected_ue.*, mac_address as device_serial, org_id,venue_id,-1 as infra_id from connected_ue
                  left join public.\"Infrastructure\" infra
                  on((switches->0->>'infra_id')::integer = infra.infra_item_id)
               ),
               withisolateue as (
                  select coalesce(cue.mac, update_disconnected_ue.mac) as mac,
                  cue.switches, cue.timestamp,cue.vendor,
                  cue.device_serial, cue.org_id, cue.venue_id,cue.infra_id from update_disconnected_ue
                     left join  connected_ue_with_meta_data cue
                  on (cue.mac = update_disconnected_ue.mac)
               ),
               realtime_disconnect_ue as (
                  select udue.mac, udue.org_id from update_disconnected_ue udue
                     left join  connected_ue_with_meta_data cue
                  on (cue.mac = udue.mac and cue.org_id = udue.org_id)
                  where cue.mac is null
                  group by udue.mac, udue.org_id
               ),
               realtime_connect_ue as (
                  select * from connected_ue_with_meta_data
               ),
               update_disconnect_wireless_ue as (
               update device_realtime_clients_new
               set switches = case when device_realtime_clients_new.userdevice_status = 'connected' then null else device_realtime_clients_new.switches end
                  from realtime_disconnect_ue rdcue
                  where device_realtime_clients_new.mac = rdcue.mac and device_realtime_clients_new.org_id = rdcue.org_id and device_realtime_clients_new.client_type = 'wireless'
               ),
               update_disconnect_wired_ue as (
               update device_realtime_clients_new drcnw
               set switches = case when (drcnw.userdevice_status = 'connected' and drcnw.infra_id != -1 ) then null else drcnw.switches end,
                  userdevice_status = case when drcnw.infra_id = -1 then 'disconnected' else drcnw.userdevice_status end,
                  timestamp = now()::timestamp,
                  last_status_at = case when drcnw.infra_id = -1 then now()::timestamp  else drcnw.last_status_at end,
                  event_type = case when drcnw.infra_id = -1 then 'pipeline.switch.down'  else drcnw.event_type end
                  from realtime_disconnect_ue rdcue
                  where drcnw.mac = rdcue.mac and drcnw.org_id = rdcue.org_id and drcnw.client_type = 'wired'
               ),
               update_json_only as (
               update device_realtime_clients_new drcnj
                  set switches = rcue.switches
                  from realtime_connect_ue rcue
                  where drcnj.mac = rcue.mac and drcnj.org_id = rcue.org_id and (drcnj.client_type = 'wireless' or (drcnj.infra_id != -1 and drcnj.userdevice_status = 'connected'))
               )
               update device_realtime_clients_new drcn
               set
                  timestamp = now()::timestamp,
                  last_status_at = rcue.timestamp,
                  org_id = rcue.org_id,
                  venue_id = rcue.venue_id,
                  infra_id = rcue.infra_id,
                  device_serial = rcue.device_serial,
                  event_type = 'client.join.pipeline',
                  switches = rcue.switches,
                  userdevice_status = 'connected'
                  
               from realtime_connect_ue rcue
               where drcn.mac = rcue.mac and drcn.org_id = rcue.org_id and drcn.client_type = 'wired' and (drcn.infra_id = -1 or drcn.userdevice_status = 'disconnected')
               """

        update_ue_params = (device_serial,)
        return [update_ue_query, update_ue_params]
    except Exception as Err:
        logger.error(f"Error in disconnect_ue | Error {Err}")

def infra_alerts_ack_query(
   timestamp: Any, 
   infra_metadata: Dict[str, Any]
) -> tuple:
    ack_alarm_query = f"""update alerts set alert_status = %s, updated_at = %s where alert_type in ('alarm', 'ticket') and infra_id = %s"""
    ack_alarm_params = ("acknowledge", timestamp, infra_metadata.get("infra_id"))
    return [ack_alarm_query, ack_alarm_params]


def client_event_query(
   event_details: Dict[str, Any]
) -> tuple:
    event_table = os.environ.get('USERDEVICE_EVENTS_TABLE')
    events_keys = ["org_id", "venue_id", "infra_id", "device_serial", "timestamp", "userdevice_status", "ssid", "channel", "band", "rssi", "vlan", "vendor", "mac", "event_type","connected_time", "impact", "payload", "aaa_server", "aaa_port", "aaa_rtt", "network_id", "aaa_username", "aaa_replymsg","aaa_attributes","aaa_vlan_id"]
    event_query = f"""INSERT INTO {event_table} ( {", ".join(events_keys)} ) VALUES ( {", ".join(["%s"] * len(events_keys))} )"""
    event_params  = [event_details.get(x) for x in events_keys]
    return [event_query, event_params]


def client_realtime_query(
   event_details: Dict[str, Any]
) -> tuple:
      # logger.debug(f"client_realtime_query | mac: {event_details.get('mac')} | type: {event_details.get('event_type')} | device: {event_details.get('device_serial')}")
      if event_details["org_id"] is None:
         return [None, None]
      realtime_table = os.environ.get('DEVICE_LATEST_CONNECTED_CLIENTS_TABLE')
      realtime_keys = ["org_id", "venue_id", "infra_id", "device_serial", "timestamp", "userdevice_status", "ssid", "channel", "band", "rssi", "vlan_id", "vendor", "mac", "event_type", "client_type", "connected_time", "last_status_at", "aaa_server", "aaa_port", "aaa_rtt","aaa_username", "aaa_replymsg", "channel_width", "rx_phy_rate", "tx_phy_rate", "aaa_attributes", "aaa_vlan_id", "ipv4_addresses", "mpsk_metadata", "port", "switches", "network_id"]

      event_details["last_status_at"] = event_details["timestamp"]
      event_details["vlan_id"] = event_details.get("vlan")[0] if event_details.get("vlan") is not None else None
      del event_details["vlan"]

      payload_type = event_details.get('event_type')
      if payload_type == 'client.leave': 
         realtime_keys.remove("ssid")
         realtime_keys.remove("channel")
         realtime_keys.remove("band")
         realtime_keys.remove("rssi")
         realtime_keys.remove("vlan_id")
         realtime_keys.remove("aaa_server")
         realtime_keys.remove("aaa_port")
         realtime_keys.remove("aaa_rtt")
         realtime_keys.remove("aaa_username")
         realtime_keys.remove("aaa_replymsg")
         realtime_keys.remove("channel_width")
         realtime_keys.remove("rx_phy_rate")
         realtime_keys.remove("tx_phy_rate")
         realtime_keys.remove("aaa_attributes")
         realtime_keys.remove("aaa_vlan_id")
         realtime_keys.remove("mpsk_metadata")
      
      if payload_type == 'client.join':
         realtime_keys.remove("connected_time")
         # event_details["channel_width"] = None
         event_details["rx_phy_rate"] = None
         event_details["tx_phy_rate"] = None

      realtime_query = f"""INSERT INTO {realtime_table} ( {", ".join(realtime_keys)}, first_connected_at ) VALUES ( {", ".join(["%s"] * len(realtime_keys))}, %s )"""

      update_querypart = ', '.join([f"{key} = CASE WHEN {realtime_table}.mac = EXCLUDED.mac THEN EXCLUDED.{key} ELSE {realtime_table}.{key} END" for key in realtime_keys if key not in ("switches", "last_status_at")])

      update_querypart = update_querypart + f", first_connected_at = {realtime_table}.first_connected_at"

      # Preserve last_status_at for roaming events — client is still connected, just on a different infra
      if payload_type in ("client.roaming.pipeline", "client.migrate"):
         update_querypart = update_querypart + f", last_status_at = {realtime_table}.last_status_at"
      else:
         update_querypart = update_querypart + f", last_status_at = EXCLUDED.last_status_at"

      # Build the SET expression for switches exactly once
      if event_details.get("switches") is not None:
         switches_update = "switches = EXCLUDED.switches"
         update_querypart += ", " + switches_update         

      else:
         switches_update = f"""switches = CASE WHEN {realtime_table}.userdevice_status = 'disconnected' THEN NULL ELSE {realtime_table}.switches END"""
         update_querypart += ", " + switches_update if event_details.get("event_type") == "client.join" else ""     

      realtime_query = realtime_query + " ON CONFLICT (mac, org_id) DO UPDATE SET " + update_querypart + ", is_stale = false"
      realtime_params = [event_details.get(x) for x in realtime_keys] + [event_details.get("timestamp")]

      # logger.debug(f"client_realtime_query generated | mac: {event_details.get('mac')} | org: {event_details.get('org_id')} | venue: {event_details.get('venue_id')}")
      
      return [realtime_query, realtime_params]


def events_query(
   event_details: Dict[str, Any], 
   is_venue: bool = False
) -> tuple:
    try:
        event_params = []
        event_table = os.environ.get("EVENTS_TABLE")
        event_keys = ["org_id", "device_serial", "timestamp", "payload", "event_type", "display_name", "source", "venue_id", "impact", "description",]
        event_query = f"INSERT INTO {event_table} ("

        event_query = event_query + ", ".join(event_keys) + f") VALUES %s returning *"

        if is_venue == False:
            event_params.append(tuple([event_details.get(x) for x in event_keys]),)
        else:
            for each_event in event_details:
                event_params.append(tuple([each_event.get(x) for x in event_keys]),)
        return [event_query, event_params]
    except Exception as Err:
        raise Exception(Err)

def get_client_last_statistics(
   event_details: Dict[str, Any]
) -> tuple:
      realtime_table = os.environ.get('DEVICE_LATEST_CONNECTED_CLIENTS_TABLE')
      query_keys = ["timestamp", "device_serial", "userdevice_status", "ssid", "event_type", "infra_id", "band", "channel", "rssi", "aaa_server", "aaa_port", "aaa_rtt", "aaa_username", "aaa_replymsg", "vlan_id", "ipv4_addresses", "ipv6_addresses", "is_stale"]
      dbquery = f"select {', '.join(query_keys)} from {realtime_table} where mac = %s and org_id = %s"
      dbparams = (event_details.get("mac"), event_details.get("org_id"),)
      return [dbquery, dbparams]


def generate_insert_query(
   table_name: str, 
   query_keys: list, 
   query_params: Dict[str, Any]
) -> tuple:
   insert_query = f"""INSERT INTO {table_name} ( {", ".join(query_keys)} ) VALUES ( {", ".join(["%s"] * len(query_keys))} )"""
   insert_params = [query_params.get(x) for x in query_keys]
   return [insert_query, insert_params]

