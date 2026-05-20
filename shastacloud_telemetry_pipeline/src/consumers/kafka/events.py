from datetime import datetime
import pytz
import os
import json

from src.services.infrastructure_service import InfrastructureService
from src.utils.logger import LoggerService
from src.core.vendor_lookup import LookupMAC
from src.services.kafka_service import KafkaService
from src.services.redis_service import RedisService
from src.services.database_service import DatabaseService
from src.services.radius_service import RadiusService
from src.utils.exceptions import CustomException
from src.config.supported_events import ap_events_json, cloud_events_mapping, cloud_events_json, alerts_mapping_json, alert_code_json
from src.data.aaa_attr import radius_attributes
from src.config.kafka_config import WEBHOOK_PAYLOAD_CATEGORY, WEBHOOK_TOPIC

logger = LoggerService().get_logger(__name__, '/events/eventsModule')

class EventDataProcessor(CustomException):
   def __init__(self):
      self.vendor_manager = LookupMAC()
      self.vendor_manager.load_vendor_list()

      self.kafka_client = KafkaService()
      self.kafka_client.get_or_create_kafka_producer()

      self.redis_client = RedisService()
      self.redis_client.get_or_create_redis_connection()

      self.database_client = DatabaseService()
      self.database_client.get_or_create_database_connection()

      self.infra_service = InfrastructureService()
      self.radius_service = RadiusService()
   
   def get_aaa_vlan_id(self, aaa_attributes_array):
      if aaa_attributes_array is None:
         return None
      aaa_attributes_array = json.loads(aaa_attributes_array)
      for each_json in aaa_attributes_array:
         if each_json.get("attr_name").lower() == "tunnel-private-group-id":
            return each_json.get("attr_decoded_value")
      return None
         
   def process_aaa_attributes(self, aaa_attributes_array):
      if aaa_attributes_array is None:
         return None
      if len(aaa_attributes_array) > 0:
         for each_json in aaa_attributes_array:
            attr_id = int(each_json.get("attr")) if each_json.get("attr") is not None else each_json.get("attr")
            attr_hex_value = each_json.get("val","")
            attr_len = self.radius_service.get_attribute_length(attr_hex_value)
            attr_name, decoded_value, vendor = self.radius_service.parse_attribute(attr_id, attr_len, attr_hex_value)
            logger.debug(f"AAA RADIUS attributes decoded values: attr_id, attr_hex, atrr name, decoded value, vendor: {attr_id}, {attr_hex_value}, {attr_name}, {decoded_value}, {vendor}")
            each_json["attr_name"] = attr_name
            each_json["attr_decoded_value"] = decoded_value
            each_json["vendor"] = vendor                        
      return json.dumps(aaa_attributes_array)
            
   def construct_query(self, event_details, is_venue=False):
      try:
         event_params = []
         event_table = os.environ.get('EVENTS_TABLE')
         event_keys = ["org_id", "device_serial", "timestamp", "payload", "event_type", "display_name", "source", "venue_id", "impact", "description"]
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
   
   def process_ue_event(self, event_details):
      event_type = event_details.get("event_type")
      if event_type != 'client.banned.pipeline' and event_type != 'client.unbanned.pipeline':
         event_details, is_event_valid = self.validate_userdevice_event(event_details)
         print("event details after ", event_details, "  is event valid ", is_event_valid)
         if is_event_valid == False:
            return [None, None, is_event_valid]

      event_query = ""
      event_table = os.environ.get('USERDEVICE_EVENTS_TABLE')
      
      events_keys = ["org_id", "venue_id", "infra_id", "device_serial", "timestamp", "userdevice_status", "ssid", "channel", "band", "rssi", "vlan", "vendor", "mac", "event_type","connected_time", "impact", "payload", "aaa_server", "aaa_port", "aaa_rtt", "network_id", "aaa_username", "aaa_replymsg","aaa_attributes","aaa_vlan_id"]
      event_query = f"""INSERT INTO {event_table} ( {", ".join(events_keys)} ) VALUES ( {", ".join(["%s"] * len(events_keys))} )"""
      event_params  = [event_details.get(x) for x in events_keys]
      print(" ue event query ", event_query)
      print("ue event params ", event_params)

      if event_type != 'client.banned.pipeline' and event_type != 'client.unbanned.pipeline':
         return [event_query, event_params, is_event_valid]
      else:
         return [event_query, event_params]



   def process_realtime_ue(self, event_details):
      if event_details["org_id"] is None:
         return [None, None]
      realtime_table = os.environ.get('DEVICE_LATEST_CONNECTED_CLIENTS_TABLE')
      realtime_keys = ["org_id", "venue_id", "infra_id", "device_serial", "timestamp", "userdevice_status", "ssid", "channel", "band", "rssi", "vlan_id", "vendor", "mac", "event_type", "client_type", "connected_time", "last_status_at", "aaa_server", "aaa_port", "aaa_rtt","aaa_username", "aaa_replymsg", "channel_width", "rx_phy_rate", "tx_phy_rate", "aaa_attributes", "aaa_vlan_id"]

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
      
      if payload_type == 'client.join':
         realtime_keys.remove("connected_time")
         # event_details["channel_width"] = None
         event_details["rx_phy_rate"] = None
         event_details["tx_phy_rate"] = None

      realtime_query = f"""INSERT INTO {realtime_table} ( {", ".join(realtime_keys)} ) VALUES ( {", ".join(["%s"] * len(realtime_keys))} )"""

      update_querypart = ', '.join([f"{key} = CASE WHEN {realtime_table}.mac = EXCLUDED.mac THEN EXCLUDED.{key} ELSE {realtime_table}.{key} END" for key in realtime_keys])

      realtime_query = realtime_query + " ON CONFLICT (mac, org_id) DO UPDATE SET " + update_querypart

      realtime_query = realtime_query + f",switches = case when {realtime_table}.userdevice_status = 'disconnected' then null else {realtime_table}.switches end" if event_details.get("event_type") == "client.join" else realtime_query

      realtime_params = [event_details.get(x) for x in realtime_keys]

      return [realtime_query, realtime_params]

   def generate_alerts_description(self, alert_code, metadata):
      if alert_code == "venue_alr_9":
         description_template = alert_code_json.get(alert_code, {}).get("description", "")

         bssid = metadata.get("bssid", "")
         category = int(metadata.get("category"))
         reported_by_descriptions = []
         offline_ap_name = ""
         ssid = ""

         for report in metadata.get("reported_by", []):
            description = description_template
            for key, value in report.items():
               if key == "infra_id" or (category == 2 and key == "offline_infra_id"):
                  key = "infra_name" if key == "infra_id" else "offline_infra_name"
                  query = f"""select infra_display_name from public.\"Infrastructure\" where infra_item_id = %s"""
                  query_value = (value,)
                  db_result = self.database_client.get_database_data(query, query_value)

                  if not db_result and len(db_result) == 0:
                     print("No org found")
                     return
                  else:
                     db_result = db_result[0]
                     value = db_result[0]
                     if category == 2:
                        offline_ap_name = value

               if key == "rssi_avg":
                  value = int(value)

               if key == "ssid":
                  ssid = value

               placeholder = f"<{key}>"
               description = description.replace(placeholder, str(value))
            reported_by_descriptions.append(description)

         if category == 2:
            final_description = f"AP {offline_ap_name} is disconnected from Cloud, still broadcasting SSID {ssid}. Detected by " + "; ".join(reported_by_descriptions)
         else:
            final_description = f"Unknown AP broadcasting SSID {ssid} with BSSID {bssid} detected by " + "; ".join(reported_by_descriptions)

         return final_description
      else:
         description_template = alert_code_json.get(alert_code, {}).get("description", "")

         if metadata.get("network_names") is not None:
            metadata["networks"] = ", ".join(metadata["network_names"])

         for key, value in metadata.items():
            placeholder = f"<{key}>"
            description_template = description_template.replace(placeholder, str(value))
         
         return description_template
   
   def generate_events_description(self, event_type, event_metadata_json, metadata):
      print("===============", event_type, event_metadata_json, metadata)
      description_template = event_metadata_json.get("description", "") if metadata.get("venue_event") is None or metadata.get("venue_event") == False else event_metadata_json.get("description1", "")

      if event_type == 'wired.carrier-up' or event_type == 'wired.carrier-down':
         metadata["name"] = metadata["name"][8:]

      for key, value in metadata.items():
         placeholder = f"<{key}>"
         description_template = description_template.replace(placeholder, str(value))
      
      if 'speed' not in metadata or 'duplex' not in metadata:
         description_template = description_template.replace(" (<speed> Mbps/<duplex>)", "")
      return description_template


   def validate_userdevice_event(self, event_details):
      print("Validating Userdevice events timeline")
      realtime_table = os.environ.get('DEVICE_LATEST_CONNECTED_CLIENTS_TABLE')
      dbquery = f"select timestamp, device_serial, userdevice_status, ssid, event_type, infra_id, band, channel, rssi, aaa_server, aaa_port, aaa_rtt, aaa_username, aaa_replymsg, vlan_id from {realtime_table} where mac = %s and org_id = %s"
      dbparams = (event_details.get("mac"), event_details.get("org_id"),)
      dbresult = self.database_client.get_database_data(dbquery, dbparams)
      # print("--- ", dbresult)
      is_event_valid = True
      if dbresult is not None and len(dbresult) == 0:
         print("No historical record found. Doing nothing")
         # return event_details
      else:
         dbresult = dbresult[0]
         db_timestamp = dbresult[0]
         db_device_serial = dbresult[1]
         db_userdevice_status = dbresult[2]
         db_ssid = dbresult[3]
         db_event_type = dbresult[4]
         db_infra_id = dbresult[5]
         db_band = dbresult[6]
         db_channel = dbresult[7]
         db_rssi = dbresult[8]
         db_aaa_server = dbresult[9]
         db_aaa_port = dbresult[10]
         db_aaa_rtt = dbresult[11]
         db_aaa_username = dbresult[12]
         db_aaa_replymsg = dbresult[13]
         db_vlan_id = dbresult[14]

         new_vlan_id = None

         if event_details["vlan"] is not None and len(event_details["vlan"]) > 0:
            new_vlan_id = int(event_details["vlan"][0])

         if (db_device_serial == event_details.get("device_serial")):
            print("getting event for same device serial")
            if (db_userdevice_status.lower() == "connected" and event_details.get("event_type").lower() == "client.join"):
               print("getting duplicate join event")
               if (db_ssid.lower() != event_details.get("ssid").lower()) or (db_band.lower() != event_details.get("band").lower()):
                  print("-- roaming logic")
                  event_details["event_type"] = "client.roaming.pipeline"
                  event_details["userdevice_status"] = "connected"
                  event_details["payload"] = json.dumps({"source": "realtime", "new_infra_id": event_details.get("infra_id"), "old_infra_id": db_infra_id, "old_band": db_band, "new_band": event_details.get("band"), "old_channel": db_channel, "new_channel": event_details.get("channel"), "old_signal": db_rssi, "new_signal": event_details.get("rssi"), "old_ssid": db_ssid, "new_ssid": event_details.get("ssid"), "old_aaa_server": db_aaa_server, "new_aaa_server": event_details.get("aaa_server"), "old_aaa_port": db_aaa_port, "new_aaa_port": event_details.get("aaa_port"), "old_aaa_rtt": db_aaa_rtt, "new_aaa_rtt": event_details.get("aaa_rtt"), "old_aaa_username": db_aaa_username, "new_aaa_username": event_details.get("aaa_username"), "old_aaa_replymsg": db_aaa_replymsg, "new_aaa_replymsg": event_details.get("aaa_replymsg"), "old_vlan_id": db_vlan_id, "new_vlan_id": new_vlan_id})
               else:
                  print("-- reconnect logic")
                  event_details["event_type"] = "client.reconnect.pipeline"
                  event_details["userdevice_status"] = "connected"

               # if (db_band.lower() == event_details.get("band").lower()):
               #    print("-- reconnect logic")
               #    event_details["event_type"] = "client.reconnect.pipeline"
               #    event_details["userdevice_status"] = "connected"
               # else:
               #    print("-- roaming logic")
               #    event_details["event_type"] = "client.roaming.pipeline"
               #    event_details["userdevice_status"] = "connected"
               #    event_details["payload"] = json.dumps({"source": "realtime", "new_infra_id": event_details.get("infra_id"), "old_infra_id": db_infra_id, "old_band": db_band, "new_band": event_details.get("band"), "old_channel": db_channel, "new_channel": event_details.get("channel"), "old_signal": db_rssi, "new_signal": event_details.get("rssi")})
            elif (db_userdevice_status.lower() == "disconnected" and event_details.get("event_type").lower() == "client.leave"):
               print("getttin duplicate leave event")
               is_event_valid = False
            elif (db_userdevice_status.lower() == "connected" and event_details.get("event_type").lower() == "client.leave" and event_details.get("band") is not None and db_band.lower() != event_details.get("band").lower()):
               print("getting client leave event for other band")
               is_event_valid = False
            else:
               print("--- same device but different events")
         else:
            print("getting event for new device serial")
            if (db_userdevice_status.lower() == "connected" and event_details.get("event_type").lower() == "client.join"):
               print("-- roaming logic")
               event_details["event_type"] = "client.roaming.pipeline"
               event_details["userdevice_status"] = "connected"
               event_details["payload"] = json.dumps({"source": "realtime", "new_infra_id": event_details.get("infra_id"), "old_infra_id": db_infra_id, "old_band": db_band, "new_band": event_details.get("band"), "old_channel": db_channel, "new_channel": event_details.get("channel"), "old_signal": db_rssi, "new_signal": event_details.get("rssi"), "old_ssid": db_ssid, "new_ssid": event_details.get("ssid"), "old_aaa_server": db_aaa_server, "new_aaa_server": event_details.get("aaa_server"), "old_aaa_port": db_aaa_port, "new_aaa_port": event_details.get("aaa_port"), "old_aaa_rtt": db_aaa_rtt, "new_aaa_rtt": event_details.get("aaa_rtt"), "old_aaa_username": db_aaa_username, "new_aaa_username": event_details.get("aaa_username"), "old_aaa_replymsg": db_aaa_replymsg, "new_aaa_replymsg": event_details.get("aaa_replymsg"), "old_vlan_id": db_vlan_id, "new_vlan_id": new_vlan_id})
            elif (db_userdevice_status.lower() == "connected" and event_details.get("event_type").lower() == "client.leave"):
               print("getting leave event from other AP")
               is_event_valid = False
            elif (db_userdevice_status.lower() == "disconnected" and event_details.get("event_type").lower() == "client.leave"):
               print("getting duplicate leave event")
               is_event_valid = False
         
      # print("event details returning ", event_details)
      return event_details, is_event_valid

   def send_webhook_payload(self, org_id, webhook_json, event_type=""):
      try:
         query = f"""select * from webhooks 
            where org_id in (
              select msp_id from "Organization" where org_id = %s and is_active = true
            ) and enabled = true"""
         query_value = (org_id,)
         db_result = self.database_client.get_database_data(query, query_value)

         if not db_result and len(db_result) == 0:
            print("No org found")
            return
         else:
            db_result = db_result[0]
            webhook_id = db_result[0]
            msp_id = db_result[6]

         webhook_queue_limit = self.redis_client.get_value(f"webhook_event_queue_{msp_id}") or 0

         if webhook_queue_limit is not None:
            webhook_queue_limit = int(webhook_queue_limit)

         if webhook_queue_limit >= 100:
            logger.info(f"Webhook queue limit {webhook_queue_limit} reached. Skipping webhook payload for msp {msp_id}, webhook details: {webhook_json}")
            error = {
               "error": {
                  "statusCode": 888,
                  "message": "Webhook queue limit reached"
               }
            }
            insert_query = f"Insert into webhook_events (timestamp, webhook_id, org_id, payload, status_code, category, error) values (%s, %s, %s, %s, %s, %s, %s)"
            insert_query_params = [webhook_json['timestamp'], webhook_id, webhook_json['payload']['org']['id'], json.dumps(webhook_json), 888, webhook_json['type'], json.dumps(error)]
            self.database_client.single_store_to_database(insert_query, insert_query_params)
            return

         payload_to_send =  self.generate_webhook_payload(org_id, webhook_json, msp_id, event_type)
         print("---------------- webhook payload to send ----------------", payload_to_send)
         self.kafka_client.send_to_kafka(WEBHOOK_TOPIC, json.dumps(payload_to_send).encode('utf-8'), msp_id)

         self.redis_client.set_value_webhook(f"webhook_event_queue_{msp_id}", 1)

      except Exception as Err:
         logger.error(f"Error occurred while sending webhook payload: {Err}")

   def process_webhook_payload(self, alert_code, payload):
      try:
         print("Alert code: ", alert_code)
         print("Payload: ", payload)
         inner_payload = payload.get("payload", {})
         org_id = inner_payload.get("org", {}).get("id")

         query = f"""select display_name from "Organization" where org_id = %s"""
         query_value = (org_id,)
         db_result = self.database_client.get_database_data(query, query_value)

         if not db_result and len(db_result) == 0:
            print("No org found")
            return
         else:
            db_result = db_result[0]
            org_name = db_result[0]

         payload["payload"]["org"]["name"] = org_name

         webhook_json = {}
         webhook_json_inner_payload = {}
         webhook_json["type"] = "alarm"
         webhook_json["timestamp"] = datetime.fromtimestamp(payload.get('timestamp'), pytz.timezone("UTC")).strftime("%Y-%m-%d %H:%M:%S")
         webhook_json_inner_payload["org"] = inner_payload.get("org", {})
         webhook_json_inner_payload["venue"] = inner_payload.get("venue", {})
         webhook_json_inner_payload["alarm_id"] = inner_payload.get("alarm_id")
         webhook_json_inner_payload["display_name"] = payload.get("display_name")
         alert_code = alert_code
         metadata = inner_payload.get("metadata", {})
         description_generated = self.generate_alerts_description(alert_code, metadata)
         webhook_json_inner_payload["description"] = description_generated
         webhook_json_inner_payload["severity"] = payload.get("impact").lower()
         webhook_json_inner_payload["status"] = inner_payload.get("status")
         webhook_json["payload"] = webhook_json_inner_payload
         print("Webhook json inside process webhook payload............", webhook_json)
         # response = await self.webhook_trigger(org_id, webhook_json)
         self.send_webhook_payload(org_id, webhook_json)
      except KeyError as kErr:
         logger.error(f"Process webhook payload | KeyError {kErr}")
      except Exception as Err:
         logger.error(f"Process webhook payload | Error {Err}")

   def disconnect_ue(self, device_serial):
      try:
         print("updating UE status for AP. AP has been disabled")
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
         self.database_client.single_store_to_database(update_ue_query, update_ue_params)
         
         print("Updating UE status for switch. Switch has been disabled")
         uestatusquery = f"""with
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
                  left join public."Infrastructure" infra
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

         uestatusparams = (device_serial,)
         self.database_client.single_store_to_database(uestatusquery, uestatusparams)
         self.database_client.connection.commit()
      except Exception as Err:
         logger.error(f"Error in disconnect_ue | Error {Err}")

   def validate_kafka_message(self, message):
      payload = message.get("payload")
      if not payload:
         raise CustomException("Payload JSON not found")
      if "timestamp" not in payload:
         raise CustomException("Timestamp not found")

   def push_notification_payload(self, device_serial, infra_metadata, payload_metadata):
      document_json = alert_code_json if payload_metadata.get("type") == "alert" else cloud_events_json if payload_metadata.get("type") == "event" else {}
      send_push_notification = document_json.get(payload_metadata.get("code"), {}).get("enable_push_notification")
      if send_push_notification:
         notification_title = document_json.get(payload_metadata.get("code"), {}).get("push_notification_title")
         notification_description = document_json.get(payload_metadata.get("code"), {}).get("push_notification_description")
         org_name = infra_metadata.get("org_name","")
         infra_name = infra_metadata.get("infra_name","")
         venue_name = infra_metadata.get("venue_name","")
         infra_type = 'Switch' if infra_metadata.get("infra_category") is not None and int(infra_metadata.get("infra_category")) == 2 else 'AP'
         replacement_json = {
            "<org_name>": org_name,
            "<venue_name>": venue_name,
            "<infra_name>": infra_name,
            "<infra_type>": infra_type,
            "<ip_address>": payload_metadata.get("ip_address",""),
            "<aaa_server>": payload_metadata.get("aaa_server","")

         }
         for old, new in replacement_json.items():
            notification_description = notification_description.replace(old, new)
            notification_title = notification_title.replace(old, new)
                              
         push_payload_to_send = {
            "title": notification_title,
            "body": notification_description,
            "data": {
               "category": "infra_overview",
               "payload": {
                  "org_id": infra_metadata.get("org_id"),
                  "category": "alarm",
                  "infra_id": infra_metadata.get("infra_id"),
                  "org_name": org_name,
                  "severity": "Minor" if payload_metadata.get("impact") == 0 else "Major" if payload_metadata.get("impact") == 1 else "Critical" if payload_metadata.get("impact") == 2 else None,
                  "venue_id": infra_metadata.get("venue_id"),
                  "timestamp": str(payload_metadata.get("timestamp")),
                  "infra_name": infra_name,
                  "venue_name": venue_name,
                  "description": notification_description,
                  "display_name": notification_title,
                  "device_serial": device_serial
               }
            }
         }
         self.kafka_client.send_to_kafka("cloud_firebase", json.dumps(push_payload_to_send).encode('utf-8'))

   def generate_webhook_payload(self, org_id, webhook_json, msp_id, event_type=""):
      payload_to_send = {}
      payload_to_send["id"] = "unknown"
      payload_to_send["message"] = {}
      payload_to_send["message"]["category"] = WEBHOOK_PAYLOAD_CATEGORY
      payload_to_send["message"]["data"] = {}
      payload_to_send["message"]["data"]["org_id"] = org_id
      payload_to_send["message"]["data"]["msp_id"] = msp_id
      payload_to_send["message"]["data"]["webhook_json"] = webhook_json
      payload_to_send["message"]["data"]["event_type"] = event_type

      return payload_to_send

   def send_to_websocket(self, event_details, infra_metadata):
      event_type = event_details.get("event_type")
      
      common_data = {
         "orgId": event_details.get("org_id"),
         "macAddress": event_details.get("device_serial"),
         "venueId": event_details.get("venue_id"),
         "infraId": infra_metadata.get("infra_id"),
         "infraName": infra_metadata.get("infra_name"), 
         "venueName": infra_metadata.get("venue_name")
      }

      event_mappings = {
         "client.join": {
            "category": "UE_REALTIME_EVENT",
            "subcategory": "DEVICE_CONNECT",
            "extra_data": {
               "channel": event_details.get("channel"),
               "band": event_details.get("band"),
               "clientMac": event_details.get("mac"),
               "ssid": event_details.get("ssid"),
               "clientType": 'wireless',
               "lastStatusAt": str(event_details.get("timestamp")),
               "rssi": event_details.get("rssi"),
               "vendor": event_details.get("vendor")
            }
         },
         "client.leave": {
            "category": "UE_REALTIME_EVENT", 
            "subcategory": "DEVICE_DISCONNECT",
            "extra_data": {
               "clientMac": event_details.get("mac"),
               "clientType": 'wireless'
            }
         },
         "stp.loop-detected": {
            "category": "SWITCH_EVENT",
            "subcategory": "LOOP_DETECTED",
            "extra_data": {
               "port": json.loads(event_details.get("payload") or "{}").get("port"),
               "protocol": "stp"
            }
         },
         "rstp.loop-detected": {
            "category": "SWITCH_EVENT",
            "subcategory": "LOOP_DETECTED", 
            "extra_data": {
               "port": json.loads(event_details.get("payload") or "{}").get("port"),
               "protocol": "rstp"
            }
         },
         "stp.loop-cleared": {
            "category": "SWITCH_EVENT",
            "subcategory": "LOOP_CLEARED",
            "extra_data": {
               "port": json.loads(event_details.get("payload") or "{}").get("port"),
               "protocol": "stp"
            }
         },
         "rstp.loop-cleared": {
            "category": "SWITCH_EVENT",
            "subcategory": "LOOP_CLEARED",
            "extra_data": {
               "port": json.loads(event_details.get("payload") or "{}").get("port"),
               "protocol": "rstp"
            }
         },
         "stp.state-change": {
            "category": "SWITCH_EVENT",
            "subcategory": "STATE_CHANGE",
            "extra_data": {
               "port": json.loads(event_details.get("payload") or "{}").get("port"),
               "old_state": json.loads(event_details.get("payload") or "{}").get("old_state"),
               "new_state": json.loads(event_details.get("payload") or "{}").get("new_state"),
               "protocol": "stp"
            }
         },
         "rstp.state-change": {
            "category": "SWITCH_EVENT",
            "subcategory": "STATE_CHANGE",
            "extra_data": {
               "port": json.loads(event_details.get("payload") or "{}").get("port"),
               "old_state": json.loads(event_details.get("payload") or "{}").get("old_state"),
               "new_state": json.loads(event_details.get("payload") or "{}").get("new_state"),
               "protocol": "rstp"
            }
         },
         "wired.carrier-up": {
            "category": "INFRASTRUCTURE_EVENT",
            "subcategory": "CARRIER_UP",
            "extra_data": {
               "port": json.loads(event_details.get("payload") or "{}").get("name"),
            }
         },
         "wired.carrier-down": {
            "category": "INFRASTRUCTURE_EVENT",
            "subcategory": "CARRIER_DOWN",
            "extra_data": {
               "port": json.loads(event_details.get("payload") or "{}").get("name"),
            }
         }
      }

      event_mapping = event_mappings.get(event_type)
      if event_mapping:
         data = {**common_data, **event_mapping["extra_data"]}
         
         event_to_send = {
            "id": "rtp",
            "message": {
               "category": event_mapping["category"],
               "data": {
                  "category": event_mapping["subcategory"],
                  "data": data
               }
            }
         }
         
         self.kafka_client.send_to_kafka("cloud_websocket", json.dumps(event_to_send).encode('utf-8'))

   def generate_events_webhook_json_payload(self, venue_id, serial_number, timestamp, event_type, payload, topic, display_name, severity, firmware_version, dhcp_vsi, schedule_id):
      try:
         if venue_id is not None or serial_number is not None:
            if serial_number is not None:
               meta_data_query = f"""select 
                     infra_item_id as infra_id, 
                     mac_address as device_serial, 
                     infra_category as type,
                     infra_display_name as infra_name, 
                     infra.venue_id, 
                     name as venue_name,
                     infra.org_id,
                     display_name as org_name,
                     infra_type
                  from public.\"Infrastructure\" infra
                  join public.\"Venue\" venue on (infra.venue_id = venue.venue_id and venue.is_active = true)
                  join public.\"Organization\" org on (infra.org_id = org.org_id and org.is_active = true)
                  where mac_address = %s and infra.is_active = true
               """
               meta_data_query_value = (serial_number,)
            elif venue_id is not None:
               meta_data_query = f"""select 
                     venue.venue_id, 
                     name as venue_name,
                     venue.org_id,
                     display_name as org_name
                  from public.\"Venue\" venue
                  join public.\"Organization\" org on (venue.org_id = org.org_id and org.is_active = true)
                  where venue_id = %s and venue.is_active = true
               """
               meta_data_query_value = (venue_id,)

            query_result = self.database_client.get_database_data(meta_data_query, meta_data_query_value)
            if query_result is None or len(query_result) == 0:
               logger.debug(f"No data found for venue_id: {venue_id} or serial_number: {serial_number} in db")
               return None, None
            query_result = query_result[0]
            
            webhook_json = {}

            webhook_json["type"] = "event"
            webhook_json["timestamp"] = timestamp.strftime("%Y-%m-%d %H:%M:%S")
            
            webhook_json_inner_payload = {}


            if serial_number is not None:
               org_id = query_result[6]
               org_json = {}
               venue_json = {}
               infra_json = {}
               org_json["id"] = query_result[6]
               org_json["name"] = query_result[7]
               venue_json["id"] = query_result[4]
               venue_json["name"] = query_result[5]
               infra_json["id"] = query_result[0]
               infra_json["name"] = query_result[3]
               infra_json["type"] = "ap" if query_result[2] == 1 else "switch"
               infra_json["mac"] = query_result[1]
               infra_json["model"] = query_result[8]
               if event_type == "shasta.initialize":
                  infra_json["dhcp-vsi"] = json.loads(dhcp_vsi) 
               webhook_json_inner_payload["org"] = org_json
               webhook_json_inner_payload["venue"] = venue_json
               webhook_json_inner_payload["infra"] = infra_json
            elif venue_id is not None:
               org_id = query_result[2]
               org_json = {}
               venue_json = {}
               org_json["id"] = query_result[2]
               org_json["name"] = query_result[3]
               venue_json["id"] = query_result[0]
               venue_json["name"] = query_result[1]
               webhook_json_inner_payload["org"] = org_json
               webhook_json_inner_payload["venue"] = venue_json

            event_metadata_json = ap_events_json.get(event_type,{}) if topic == "device_event_queue" else cloud_events_json.get(event_type, {})
            webhook_json_inner_payload["display_name"] = event_metadata_json.get("display_name") if payload.get("venue_event") is None or payload.get("venue_event") == False else event_metadata_json.get("display_name1", "")
            if payload.get("venue_event") is not None and payload.get("venue_event") == True:
               webhook_json_inner_payload["status"] = payload.get("status")
            if event_type == 'wired.carrier-down':
               carrier_query = f'''select payload from events where device_serial = %s and event_type = 'wired.carrier-up' order by timestamp desc limit 1'''
               carrier_query_result = self.database_client.get_database_data(carrier_query, (serial_number,))
               carrier_query_result = carrier_query_result[0]
               if 'speed' in carrier_query_result[0]:
                  payload["speed"] = carrier_query_result[0]["speed"]
               if 'duplex' in carrier_query_result[0]:
                  payload["duplex"] = carrier_query_result[0]["duplex"]

            description = self.generate_events_description(event_type, event_metadata_json, payload) 
            # if topic == 'cloud_event_queue' else event_metadata_json.get("description")
            if "<venue_name>" in description:
               description = description.replace("<venue_name>", str())
            webhook_json_inner_payload["description"] = description
            webhook_json_inner_payload["severity"] = severity.lower()
            if event_type == "shasta.ping" or event_type == "shasta.trace_route" or event_type == "shasta.dns_lookup":
               webhook_json_inner_payload["error"] = payload.get("result", {}).get("error")
               webhook_json_inner_payload["result"] = payload.get("result", {}).get("result")
               webhook_json_inner_payload["uuid"] = payload.get("uuid")
               webhook_json["type"] = "command"
            if firmware_version is not None:
               webhook_json_inner_payload["firmware_version"] = firmware_version

            if schedule_id:
               webhook_json_inner_payload["schedule_id"] = schedule_id

            if event_type == 'wired.carrier-up':
               webhook_json_inner_payload["carrier"] = 1
               webhook_json_inner_payload["link"] = "up"
               if 'speed' in payload:
                  webhook_json_inner_payload["speed"] = payload["speed"]
               if 'duplex' in payload:
                  webhook_json_inner_payload["duplex"] = payload["duplex"]
            elif event_type == 'wired.carrier-down':
               webhook_json_inner_payload["carrier"] = 0
               webhook_json_inner_payload["link"] = "down"
               webhook_json_inner_payload["speed"] = "unknown"
               webhook_json_inner_payload["duplex"] = "unknown"

            webhook_json["payload"] = webhook_json_inner_payload
         
            return org_id, webhook_json
      except Exception as e:
         logger.error(f"Error in generate_events_webhook_json_payload: {e}")
         return None, None

   def generate_schedule_webhook_json_payload(self, timestamp, event_type, payload, topic, display_name, severity):
      try:
         org_id = payload.get("msp_id")
         meta_data_query = f"""select display_name from 
            public.\"Organization\" where org_id = %s
         """
         meta_data_query_value = (org_id,)

         query_result = self.database_client.get_database_data(meta_data_query, meta_data_query_value)
         if query_result is None or len(query_result) == 0:
            logger.debug(f"No data found for org_id: {org_id} in db")
            return None, None
         query_result = query_result[0]
         
         webhook_json = {}

         webhook_json["type"] = "event"
         webhook_json["timestamp"] = timestamp.strftime("%Y-%m-%d %H:%M:%S")
         
         webhook_json_inner_payload = {}
         
         org_json = {}
         org_json["id"] = org_id
         org_json["name"] = query_result[0]
         webhook_json_inner_payload["org"] = org_json

         event_metadata_json = ap_events_json.get(event_type,{}) if topic == "device_event_queue" else cloud_events_json.get(event_type, {})
         description = self.generate_events_description(event_type, event_metadata_json, payload)

         webhook_json_inner_payload["display_name"] = display_name
         webhook_json_inner_payload["description"] = description
         webhook_json_inner_payload["firmware_version"] = payload.get("firmware_version")
         webhook_json_inner_payload["schedule_id"] = payload.get("schedule_id")
         if payload.get("scheduled_date"):
            webhook_json_inner_payload["scheduled_date"] = payload.get("scheduled_date")
         webhook_json_inner_payload["status"] = payload.get("status")
         webhook_json_inner_payload["schedule_name"] = payload.get("schedule_name")
         webhook_json_inner_payload["severity"] = severity.lower()

         webhook_json["payload"] = webhook_json_inner_payload
      
         return org_id, webhook_json
      except Exception as e:
         logger.error(f"Error in generate_schedule_webhook_json_payload: {e}")
         return None, None

   def process_payload(self, topic, message):
      try:
         source = 'AP' if topic == "device_event_queue" else "Cloud Web UI"
         # logger.info(f"Events {source} | Payload  {message} ")
         alert_message = message

         if topic == 'cloud_event_queue':
            message = message.get("message",{}).get("data",{})
         # logger.info(f"Events {source} | Payload  {message} ")
         self.validate_kafka_message(message)
         payload = message.get("payload",{})
         inner_payload = payload.get("payload", {})

         self.process_alerts(topic, alert_message)
         self.process_tickets(topic, alert_message)

         logger.debug(f"Events {source} | Parsing event payload ")

         if payload.get("type") is None:
            raise CustomException("Event type not found")
         timestamp = datetime.fromtimestamp(payload['timestamp'], pytz.timezone("UTC"))
         event_type = payload.get("type","").lower() if topic == "device_event_queue" else cloud_events_mapping.get(str(payload.get("type")), "").lower()
         event_metadata_json = ap_events_json.get(event_type,{}) if topic == "device_event_queue" else cloud_events_json.get(str(event_type), {})
         if len(event_metadata_json) == 0:
            logger.debug("Unsupported event type.")
            return
      
         display_name = event_metadata_json.get("display_name")
         impact = event_metadata_json.get("impact")

         if not payload.get("serial") and not payload.get("orgs") and not payload.get("org_id") and event_type not in ('shasta.firmware_schedule_created', 'shasta.firmware_schedule_started', 'shasta.firmware_schedule_finished'):
            raise CustomException("Invalid event/schedule payload. No device_serial, org_id or org details found")
         
         if payload.get("serial"):
            payload["serial"] = payload.get("serial").lower()
            device_serial = payload.get("serial")
            infra_metadata = self.infra_service.get_infra_metadata(device_serial)
            
            infra_stats = self.redis_client.get_hash_all(device_serial + "_stats")
            dhcp_vsi = infra_stats.get("dhcp_vsi_object","{}")

            if infra_metadata.get("venue_name") is not None:
               infra_metadata["venue_name"] = infra_metadata.get("venue_name").replace("'","`")
            inner_payload["infra_id"] = infra_metadata.get("infra_id")
            if event_type == 'unit.boot-up' or event_type == 'wired.carrier-up' or event_type == 'wired.carrier-down' or event_type == 'shasta.infra_disable':
               inner_payload["infra_name"] = infra_metadata.get("infra_name")

            infra_category = infra_metadata["infra_category"]
            
            infra_status = self.infra_service.is_infra_enabled(infra_metadata, device_serial)
            infra_org_type_id = self.infra_service.get_org_type_id(infra_metadata, payload.get("serial"))            

            if infra_org_type_id == 4 and event_type != 'shasta.initialize':
               print("This infra is in virtual warehouse, so discarding all the event payloads")
               return
            
            if infra_status == False and event_type != 'shasta.infra_disable':
               print("Discarding all the events for the disabled infra")
               return
            
            if event_type == 'shasta.infra_disable':
               enabled = payload.get("is_enable")
               inner_payload["is_enable"] = enabled
               # Update the enabled key in redis
               self.redis_client.set_hash(device_serial, "enabled", str(enabled).lower())
               if enabled == True:
                  display_name = 'Infrastructure Enabled'
                  impact = 'Minor'
               if enabled == False:
                  # Disconnect all the ues
                  self.disconnect_ue(payload.get("serial").lower())

                  # Acknowledge all the alarms and tickets at the infra
                  ack_alarm_query = f"""update alerts set alert_status = %s, updated_at = %s where alert_type in ('alarm', 'ticket') and infra_id = %s"""
                  ack_alarm_params = ('acknowledge', timestamp, infra_metadata.get("infra_id"))
                  self.database_client.single_store_to_database(ack_alarm_query, ack_alarm_params)

         # device_serial = payload.get("serial")
         if event_type == 'client.join' or event_type == 'client.leave' or event_type == 'client.key-mismatch' or event_type == 'client.hostapd-radius':
            event_details = {}
            if event_type.lower() == "client.leave":
               print("getting ssid, band and channel details from database realtime clients")
               dbquery = f"select ssid, band, channel from device_realtime_clients_new where mac = %s and org_id = %s"
               dbparams = (inner_payload.get("client"), infra_metadata.get("org_id"),)
               dbresult = self.database_client.get_database_data(dbquery, dbparams)
               if len(dbresult) > 0:
                  inner_payload["ssid"] = dbresult[0][0]
                  inner_payload["band"] = dbresult[0][1] if payload.get("band") is None else payload.get("band")
                  inner_payload["channel"] = dbresult[0][2]
               else:
                  print("getting ssid, band and channel details from database events")
                  dbquery1 = f"select ssid, band, channel from userdevice_events where mac = %s and event_type = 'client.join' and org_id = %s order by timestamp desc limit 1"
                  dbparams1 = (inner_payload.get("client"), infra_metadata.get("org_id"),)
                  dbresult1 = self.database_client.get_database_data(dbquery1, dbparams1)
                  print("------- db",dbresult1)
                  if len(dbresult1) > 0:
                     inner_payload["ssid"] = dbresult1[0][0]
                     inner_payload["band"] = dbresult1[0][1] if payload.get("band") is None else payload.get("band")
                     inner_payload["channel"] = dbresult1[0][2]
            print("A")
            vendor_name = self.vendor_manager.mac_lookup(inner_payload.get("client"))
            event_details["vendor"] = vendor_name
            event_details["userdevice_status"] = "connected" if event_type.lower() == 'client.join' else "disconnected" if event_type.lower() == "client.leave" else "rejected"
            event_details["device_serial"] = payload.get("serial") 
            event_details["timestamp"] = timestamp
            event_details["org_id"] = infra_metadata.get("org_id")
            event_details["venue_id"] = infra_metadata.get("venue_id")
            event_details["infra_id"] = infra_metadata.get("infra_id")
            # event_details["venue_name"] = infra_metadata.get("venue_name")
            event_details["mac"] = inner_payload.get("client")
            if inner_payload.get("ssid") is not None:
               event_details["ssid"] = inner_payload.get("ssid")

            event_details["network_id"] = int(inner_payload.get("cloud-id")) if inner_payload.get("cloud-id") is not None else None
            event_details["band"] = inner_payload.get("band")
            event_details["channel"] = inner_payload.get("channel")
            event_details["rssi"] = inner_payload.get("rssi")
            event_details["vlan"] = [inner_payload.get("vlan_id")] if inner_payload.get("vlan_id") is not None else None
            event_details["event_type"] = event_type if event_type != "client.hostapd-radius" else inner_payload.get("sub_type")
            event_details["client_type"] = "wireless"
            event_details["connected_time"] = inner_payload.get("connected_time", 0)
            event_details["channel_width"] = inner_payload.get("chwidth")

            # event_details["ipv4_addresses"] = []
            # event_details["ipv6_addresses"] = []
            event_details["impact"] = impact
            event_details["payload"] = []
            event_details["aaa_server"] = inner_payload.get("aaa_server") if event_type != "client.hostapd-radius" else inner_payload.get("server")
            payload_aaa_port = inner_payload.get("aaa_port", None) if event_type != "client.hostapd-radius" else inner_payload.get("port", None)
            payload_aaa_rtt = inner_payload.get("aaa_rtt", None)
            event_details["aaa_port"] = int(payload_aaa_port) if payload_aaa_port else None
            event_details["aaa_rtt"] = int(payload_aaa_rtt) if payload_aaa_rtt else None
            event_details["aaa_username"] = inner_payload.get("aaa_username")
            event_details["aaa_replymsg"] = inner_payload.get("aaa_replymsg")
            processed_aaa_attributes_array = self.process_aaa_attributes(inner_payload.get("aaa_radius_attributes"))
            event_details["aaa_attributes"] = processed_aaa_attributes_array
            event_details["aaa_vlan_id"] = self.get_aaa_vlan_id(processed_aaa_attributes_array)
            print("B")
            ue_event_querypart = self.process_ue_event(event_details)
            ue_realtime_querypart = [None, None] if  event_type == "client.key-mismatch" or event_type == "client.hostapd-radius" else self.process_realtime_ue(event_details)
            ue_event_query = ue_event_querypart[0]
            ue_event_params = ue_event_querypart[1]
            is_ue_insert_required = ue_event_querypart[2]
            realtime_ue_query = ue_realtime_querypart[0]
            realtime_ue_params = ue_realtime_querypart[1]
            
            if ue_event_params is not None and len(ue_event_params) > 0:
               self.database_client.single_store_to_database(ue_event_query, ue_event_params)
            if is_ue_insert_required is True and realtime_ue_query is not None and len(realtime_ue_query) > 0:
               # print("------------ updated realtime ue event query ")
               # print("================", realtime_ue_query)
               # print("============================", realtime_ue_params)
               self.database_client.cursor.mogrify(realtime_ue_query, realtime_ue_params)
               self.database_client.single_store_to_database(realtime_ue_query, realtime_ue_params)
            self.database_client.connection.commit()
            
            if is_ue_insert_required:
               self.send_to_websocket(event_details, infra_metadata)
               if event_type == "client.join":
                  current_ipv4 = inner_payload.get("ipaddress")
                  ue_identity = inner_payload.get("aaa_username", inner_payload.get("client"))
                  query = f"""SELECT ipv4_addresses  FROM device_realtime_clients_new WHERE (aaa_username = %s OR mac = %s) AND org_id = %s ORDER BY  timestamp DESC LIMIT 1"""

                  result = self.database_client.get_database_data(query, (ue_identity, ue_identity, infra_metadata.get("org_id")))
                  if result and len(result) > 0:
                     previous_ipv4_addresses = result[0][0]
                  else:
                     previous_ipv4_addresses = []
                   
                  if current_ipv4 not in previous_ipv4_addresses:
                     event_description = self.generate_events_description(event_type, ap_events_json.get(event_type, {}) if topic == "device_event_queue" else cloud_events_json.get(event_type, {}), inner_payload)
                     
                     org_id, webhook_json = (self.webhooks_service.generate_events_webhook_json_payload(event_details.get("venue_id"), event_details.get("device_serial"), event_details.get("timestamp"), event_type, inner_payload, topic, event_details.get("display_name"), event_details.get("impact"), None, None, None, event_description))

                     if org_id and webhook_json:
                        self.send_webhook_payload(org_id, webhook_json, event_type)
                        logger.info(f"Client IPv4 mapping updated: {ue_event_params} -> {current_ipv4} (was {previous_ipv4_addresses})")


                  
               # if event_details.get("event_type") == "client.join":
               #    ue_event_to_send = {
               #       "id": "rtp",
               #       "message": {
               #          "category": "UE_REALTIME_EVENT",
               #          "data": {
               #             "category": "DEVICE_CONNECT",
               #             "data": {
               #             "orgId": event_details.get("org_id"),
               #             "macAddress": event_details.get("device_serial"),
               #             "channel": event_details.get("channel"),
               #             "band": event_details.get("band"),
               #             "clientMac": event_details.get("mac"),
               #             "ssid": event_details.get("ssid"),
               #             "venueId": event_details.get("venue_id"),
               #             "infraId": event_details.get("infra_id"),
               #             "infraName": infra_metadata.get("infra_name"),
               #             "venueName": infra_metadata.get("venue_name"),
               #             "clientType": 'wireless',
               #             "lastStatusAt": str(event_details.get("timestamp")),
               #             "rssi": event_details.get("rssi"),
               #             "vendor": event_details.get("vendor")                        
               #             }
               #          }
               #       }
               #    } 
               #    self.kafka_client.send_to_kafka("cloud_websocket", json.dumps(ue_event_to_send).encode('utf-8'))
               # elif event_details.get("event_type") == "client.leave":
               #    ue_event_to_send = {
               #       "id": "rtp",
               #       "message": {
               #          "category": "UE_REALTIME_EVENT",
               #          "data": {
               #             "category": "DEVICE_DISCONNECT",
               #             "data": {
               #             "orgId": event_details.get("org_id"),
               #             "macAddress": event_details.get("device_serial"),
               #             "clientMac": event_details.get("mac"),
               #             "clientType": 'wireless',
                           
               #             }
               #          }
               #       }
               #    }
               #    self.kafka_client.send_to_kafka("cloud_websocket", json.dumps(ue_event_to_send).encode('utf-8'))                  

         elif event_type == 'shasta.client.banned' or event_type == 'shasta.client.unbanned':
            event_details = {}
            vendor_name = self.vendor_manager.mac_lookup(payload.get("mac"))
            event_details["vendor"] = vendor_name
            event_details["userdevice_status"] = "banned" if event_type.lower() == 'shasta.client.banned' else "unbanned"
            event_details["device_serial"] = None
            event_details["timestamp"] = timestamp
            event_details["org_id"] = payload.get("org_id")
            event_details["venue_id"] = None
            event_details["infra_id"] = None
            mac = payload.get("mac")
            pairs = [mac[i:i+2] for i in range(0, len(mac), 2)]
            mac_with_colon = ':'.join(pairs)
            event_details["mac"] = mac_with_colon
            if payload.get("ssid") is not None:
               event_details["ssid"] = payload.get("ssid")

            event_details["band"] = None
            event_details["channel"] = None
            event_details["rssi"] = None
            event_details["vlan"] = None
            event_details["event_type"] = 'client.banned.pipeline' if event_type == "shasta.client.banned" else 'client.unbanned.pipeline'
            event_details["connected_time"] = None

            event_details["impact"] = impact
            event_details["payload"] = json.dumps(inner_payload)
            event_details["aaa_server"] = None
            event_details["aaa_port"] = None
            event_details["aaa_rtt"] = None
            event_details["aaa_username"] = None
            event_details["aaa_replymsg"] = None
            event_details["aaa_attributes"] = None

            ue_event_querypart = self.process_ue_event(event_details)
            ue_event_query = ue_event_querypart[0]
            ue_event_params = ue_event_querypart[1]

            if ue_event_params is not None and len(ue_event_params) > 0:
               self.database_client.single_store_to_database(ue_event_query, ue_event_params)
            self.database_client.connection.commit()

         elif event_type in ('shasta.firmware_schedule_created', 'shasta.firmware_schedule_started', 'shasta.firmware_schedule_finished'):
            # only need to send webhooks for schedule 
            org_id, webhook_json = self.generate_schedule_webhook_json_payload(timestamp, event_type, inner_payload, topic, display_name, impact)
            if org_id and webhook_json:
               self.send_webhook_payload(org_id, webhook_json, event_type)

         else:
            event_details = {}
            event_details["timestamp"] = timestamp
            event_details["payload"] = json.dumps(inner_payload)
            event_details["event_type"] = event_type
            event_details["display_name"] = display_name
            event_details["source"] = source
            event_details["impact"] = impact
            venue_event_details = []
            event_query = ""
            firmware_version = payload.get("firmware_version")
            schedule_id = payload.get("schedule_id")
            if payload.get('serial'):
               # print("message is ", message)
               event_details["org_id"] = infra_metadata.get("org_id")
               event_details["venue_id"] = infra_metadata.get("venue_id")
               event_details["device_serial"] = payload.get("serial")
               print("event details are ", event_details)
               if event_type == "shasta.ping" or event_type == "shasta.trace_route" or event_type == "shasta.dns_lookup":
                  org_id, webhook_json = self.generate_events_webhook_json_payload(event_details.get("venue_id"), event_details.get("device_serial"), timestamp, event_type, inner_payload, topic, display_name, event_details.get("impact"), firmware_version, dhcp_vsi, schedule_id)
                  if org_id and webhook_json:
                     self.send_webhook_payload(org_id, webhook_json, event_type)
                  return
               event_querypart = self.construct_query(event_details)
               event_query = event_querypart[0]
               event_params = event_querypart[1]

            elif payload.get('orgs'):
               dhcp_vsi = None
               orgs = payload.get('orgs')
               venue_list = []
               for org_data in orgs:
                  venue_list.extend(org_data.get('venues'))
               venue_query = f'Select venue_id, name from \"Venue\" where venue_id in %s'
               venue_query_result = self.database_client.get_database_data(venue_query, (tuple(venue_list),))
               # venue_names = []
               # for each_result in venue_query_result:
               #    venue_names.append(each_result[0])
               # print("venue names.....................")
               # print(venue_names)
               # idx = 0
               # for venue in venue_list:
               for each_result in venue_query_result:
                  obj = {}
                  obj.update(event_details)
                  obj["device_serial"] = None
                  obj["venue_id"] = each_result[0]
                  inner_payload_loaded = json.loads(obj["payload"])
                  inner_payload_loaded["venue_id"] = each_result[0]
                  inner_payload_loaded["venue_name"] = each_result[1]
                  obj["payload"] = json.dumps(inner_payload_loaded)
                  venue_event_details.append(obj)
                  # idx = idx + 1
               event_querypart = self.construct_query(venue_event_details, True)
               event_query = event_querypart[0]
               event_params = event_querypart[1]
            if event_params is not None and len(event_params) > 0:
               event_response = self.database_client.bulk_store_to_database(event_query, event_params)
               self.database_client.connection.commit()
               if payload.get('serial'):
                  self.send_to_websocket(event_details, infra_metadata)               
                  self.push_notification_payload(device_serial, infra_metadata, {"code": event_type, "type": "event", "impact": impact, "timestamp": timestamp})

               # print("Event table insert response: ", event_response)

               if event_response is not None and ((topic == 'cloud_event_queue' and event_type != 'shasta.infra_disable') or (topic == 'device_event_queue' and (event_type in ('wired.carrier-up', 'wired.carrier-down', 'stp.loop-detected', 'stp.loop-cleared','stp.state-change', 'rstp.loop-detected', 'rstp.loop-cleared','rstp.state-change')))):
                  for inserted_row in event_response:
                     if inserted_row:
                        org_id, webhook_json = self.generate_events_webhook_json_payload(inserted_row[3], inserted_row[4], inserted_row[1], inserted_row[6], inserted_row[5], topic, inserted_row[7], inserted_row[9], firmware_version, dhcp_vsi, schedule_id)
                        if org_id and webhook_json:
                           self.send_webhook_payload(org_id, webhook_json, inserted_row[6])

            # self.database_client.connection.commit()
         
         # self.kafka_manager.kafka_consumer.commit()

         logger.info(f"Events {event_details.get('source')} | Type {event_details.get('event_type')} | Device_serial {event_details.get('device_serial')} | Payload_timestamp {event_details.get('timestamp')} | Insert sucess")
      except CustomException as cusErr:
         logger.error(f"Events {source} | CustomError {cusErr}")
      except KeyError as kErr:
         logger.error(f"Events {source} | Type {event_type} | Device_serial {device_serial} | Payload_timestamp {timestamp} | KeyError {kErr}")
      except Exception as Err:
         logger.error(f"Events {source} | Type {event_type} | Device_serial {device_serial} | Payload_timestamp {timestamp} | Error {Err}")
      finally:
         return True
      
   def process_payload_cgw(self, topic, message):
      if topic == "infra_realtime":
         event_payload = json.loads(message.get("payload","{}"))
         event_payload_params = {"payload":event_payload.get("params")}
         return event_payload_params, "device_event_queue"
      else:
         return message, topic
      
   def prev_alert_status(self, id, alert_code, is_ticket=False):
      try:
         if not is_ticket:
            query = f"""select alert_status from alerts where alert_code = %s and infra_id = %s and is_active = %s"""
         else:
            query = f"""select alert_status from alerts where alert_code = %s and alert_id = %s and is_active = %s"""

         query_params = (alert_code, id, True)
         prev_status = self.database_client.get_database_data(query, query_params)
         if len(prev_status) > 0:
            return prev_status[0][0]
         else:
            return None
      except Exception as Err:
         logger.error(f"Previous alert status | Error {Err}")

   def execute_alerts_transaction(self, alert_ack_query, alert_ack_params):
      try:
         with self.database_client.connection.cursor() as cursor:
            logger.debug(f"alert ack query: {cursor.mogrify(alert_ack_query, alert_ack_params)}")
            cursor.execute(alert_ack_query, alert_ack_params)
            updated_row = cursor.fetchall()

            logger.debug(f"Updated rows: {updated_row}")

            if not updated_row:
               raise Exception("No rows updated. Check the query and parameters.")
            
            columns = ["ingestion_timestamp", "id", "org_id", "venue_id", "alert_type", "description", "created_at", "updated_at", "alert_status", "alert_id", "auth0_id", "affected_entities", "affected_venues", "affected_infras", "alert_impact", "alert_code", "infra_id", "display_name", "is_active", "metadata_payload"]

            column_indices = {desc[0]: idx for idx, desc in enumerate(cursor.description)}
            insert_query = f"""INSERT INTO closed_alerts ({", ".join(columns)}) VALUES ({", ".join(["%s"] * len(columns))}) on conflict (id) do update set is_active = excluded.is_active"""
            
            for row in updated_row:
               insert_params = tuple(json.dumps(row[column_indices[col]]) if isinstance(row[column_indices[col]], (dict, list)) and col not in ['affected_venues', 'affected_infras'] else row[column_indices[col]] for col in columns)
               cursor.execute(insert_query, insert_params)

            for row in updated_row:
               delete_query = """DELETE FROM alerts WHERE id = %s returning *"""
               cursor.execute(delete_query, (row[1],))
            returned_rows = cursor.fetchall()

         self.database_client.connection.commit()
         logger.debug("Transaction completed successfully.")
         return returned_rows

      except Exception as e:
         self.database_client.connection.rollback()
         logger.error(f"Transaction failed: {e}")

   def process_alerts(self, topic, message):
      try:
         logger.debug(f"Alert | Parsing alert payload ")
         alerts_table = "alerts"
         message = message.get("message",{}) if topic == "cloud_event_queue" else message
         category = message.get("category")
         alert_code = message.get("alert_code")
         message = message.get("data") if topic == "cloud_event_queue" else message
         payload = message.get("payload")
         device_serial = payload.get('serial')
         payload_timestamp = datetime.fromtimestamp(payload.get('timestamp'), pytz.timezone("UTC"))
         display_name = payload.get('display_name')
         if device_serial is not None:
            meta_data_query = f"""select 
                  infra_item_id as infra_id, 
                  mac_address as device_serial, 
                  infra_category as type,
                  infra_display_name as infra_name, 
                  infra.venue_id, 
                  name as venue_name,
                  infra.org_id,
                  display_name as org_name,
                  infra_type
               from public.\"Infrastructure\" infra
               join public.\"Venue\" venue on (infra.venue_id = venue.venue_id and venue.is_active = true)
               join public.\"Organization\" org on (infra.org_id = org.org_id and org.is_active = true)
               where mac_address = %s and infra.is_active = true
            """
            meta_data_query_value = (device_serial,)
            query_result = self.database_client.get_database_data(meta_data_query, meta_data_query_value)
            if len(query_result) == 0:
               print(f"No data found for the device serial: {device_serial}")
               return
            query_result = query_result[0]
            
            infra_stats = self.redis_client.get_hash_all(device_serial + "_stats")
            dhcp_vsi = infra_stats.get("dhcp_vsi_object","{}")

            infra_metadata = self.infra_service.get_infra_metadata(device_serial)
            # infra_metadata = self.redis_client.get_hash_all(device_serial)

            # if len(infra_metadata) == 0:
            #    infra_metadata = self.get_metadata_from_database(device_serial)
            
            infra_status = self.infra_service.is_infra_enabled(infra_metadata, device_serial)

            # infra_status = infra_metadata.get("enabled")
            # if infra_status is None:
            #    infra_status = self.get_enabled(device_serial)
            # infra_status = infra_status.lower()
            # infra_status = False if infra_status == "false" else True
            infra_org_type_id = self.infra_service.get_org_type_id(infra_metadata, payload.get("serial"))

         if payload.get("alert_type", "").lower() == "n1" and payload.get("entity_type") == 2:
            query = f"""select infra.enabled, org.org_type_id from public.\"Infrastructure\" infra join public.\"Organization\" org  on (infra.org_id = org.org_id and org.is_active = true) where infra_item_id = %s and infra.is_active = true"""
            entity_id = payload.get("entity_id")
            query_params = (entity_id,)

            query_result = self.database_client.get_database_data(query, query_params)
            query_result = query_result[0]

            infra_status = query_result[0]
            infra_org_type_id = query_result[1]

         if category == 'alert':                # If payload category is alert- Raise a new alert
            print("inside first category")
            keys = ["org_id", "venue_id", "alert_id", "alert_type", "description", "created_at", "updated_at", "alert_impact", "alert_code", "affected_entities", "affected_venues", "affected_infras", "infra_id", "display_name", "metadata_payload", "alert_status"]

            alert_query = f"INSERT INTO {alerts_table} ("
            alert_query = alert_query + ", ".join(keys) + f") VALUES %s returning *"

            alarm_keys = ["org_id", "venue_id", "alert_type", "description", "created_at", "updated_at", "alert_impact", "alert_code", "affected_entities", "affected_venues", "affected_infras", "infra_id", "display_name", "metadata_payload", "alert_status"]

            alarm_alert_query = f"INSERT INTO {alerts_table} ("
            alarm_alert_query = alarm_alert_query + ", ".join(alarm_keys) + f") VALUES %s returning *"

            alert_type = payload.get("alert_type").lower()
            impact_string = payload.get("impact").lower()
            alert_params = []
            alert_impact = 0 if impact_string == 'low' else 1 if impact_string == 'medium' else 2 if impact_string == 'high' else -1         # [low- 0; medium- 1; high- 2]
            alert_raise_status = 'silent' if (alert_type == "n0" or (alert_type == "n1" and payload.get("entity_type") == 2)) and infra_org_type_id == 4 else 'open'

            # Fetch infra status (enabled/disabled) for alarms and ticket's at infra level
            if (alert_type == "n0" or (alert_type == "n1" and payload.get("entity_type") == 2)) and infra_org_type_id != 4:
               alert_raise_status = 'open' if infra_status == True else 'silent'
            
            if alert_type == "n0":           # This alert type denotes an alarm
               if payload.get("org_id") is None:
                  logger.warning("This infrastructure is not registered with Shasta. Aborting alert processing.")
                  return
               alert_json = {}
               alert_id = payload.get("alert_id")
               alert_mapping = alerts_mapping_json.get(alert_type)
               description = None
               org_id = payload.get("org_id")
               venue_id = payload.get("venue_id")
               affected_entities = [
                  {
                  "infra_id": payload.get("infra_id"),
                  "infra_name": payload.get("infra_name"),
                  "infra_category": payload.get("infra_category")
                  }
               ]
               affected_venues = {}
               affected_infras = {}
               affected_venues = affected_venues if len(affected_venues) > 0 else json.dumps({})
               affected_infras = affected_infras if len(affected_infras) > 0 else json.dumps({})

               alert_query_value = [ org_id, venue_id, alert_mapping, description, payload_timestamp, payload_timestamp, alert_impact, alert_code, json.dumps(affected_entities), affected_venues, affected_infras, payload.get("infra_id"), display_name, json.dumps(payload.get("payload", {})), alert_raise_status]

               alert_params.append(tuple(alert_query_value),)
               self.push_notification_payload(device_serial, infra_metadata, {"code": alert_code, "type": "alert", "impact": alert_impact, "timestamp": payload_timestamp, "ip_address": payload.get("payload", {}).get("ip_address",""), "aaa_server": payload.get("payload", {}).get("aaa_server","")})
               
            elif alert_type == "n1":         # This alert type denotes a ticket notification
               # print("inside second")
               # alert_json = {}
               org_id = payload.get("org_id")
               if org_id is None: 
                  raise CustomException("Invalid alert payload. No org_id found")

               alert_id = payload.get("alert_id")

               # Check if alert_id already exists in db or not
               query = f"Select * from {alerts_table} where alert_id = %s and alert_status = 'open' and alert_type = 'ticket' and is_active = %s"
               query_params = (alert_id, True,)
               query_result = self.database_client.get_database_data(query, query_params)

               # print("query result.....................................................", query_result)
               if len(query_result) == 0:
                  alert_mapping = alerts_mapping_json.get(alert_type)
                  description = payload.get("description")
                  venue_id = payload.get("venue_id")

                  entity_type = payload.get("entity_type")        # [0- org, 1- venue, 2- infra]
                  entity_id = payload.get("entity_id")
                  entity_name = payload.get("entity_name")
                  entity_category = 'Switch' if payload.get("entity_category") is not None and int(payload.get("entity_category")) == 2 else 'AP'

                  affected_entities = [{"infra_id": entity_id, "infra_name": entity_name, "infra_category":entity_category.lower()} if entity_type == 2 else {"venue_id": entity_id, "venue_name": entity_name} if entity_type == 1 else {"org_id": entity_id, "org_name": entity_name, "org_type_id": payload.get("org_type_id")} if entity_type == 0 else {}]

                  affected_venues = [entity_id] if entity_type == 1 else {}
                  affected_infras = [entity_id] if entity_type == 2 else {}
                  infra_id_to_store = entity_id if entity_type == 2 else None

                  # alert_json["affected_entities"] = json.dumps(affected_entities)
                  # alert_json["affected_venues"] = json.dumps(affected_venues)
                  # alert_json["affected_infras"] = json.dumps(affected_infras)
                  # alert_json["venue_id"] = payload.get("venue_id")

                  # alert_json["org_id"] = payload.get("org_id")
                  affected_venues = affected_venues if len(affected_venues) > 0 else json.dumps({})
                  affected_infras = affected_infras if len(affected_infras) > 0 else json.dumps({})
                  alert_code = 'alr_11'
                  alarm_metadata = {
                     "description": description
                  }

                  alert_query_value = [org_id, venue_id, alert_id, alert_mapping, description, payload_timestamp, payload_timestamp, alert_impact, alert_code, json.dumps(affected_entities), affected_venues, affected_infras, infra_id_to_store, display_name, json.dumps(alarm_metadata), alert_raise_status]

                  alert_params.append(tuple(alert_query_value),)

                  # alerts_list.append(alert_json)
               else:
                  print("There exists an entry for the same alert")

            elif alert_type == "n2":         # This alert type denotes a firmware notification
               print("inside third")
               update = payload.get("update")
               is_webhook_required = payload.get("webhook")
               alert_id = payload.get("alert_id")

               orgs_array = payload.get("orgs")
               if len(orgs_array) == 0:
                  raise CustomException("Empty list of organizations")
               
               org_array = []

               for each_org in orgs_array:
                  org_obj = {}
                  affected_venues = []
                  affected_infras = []

                  org_obj["org_id"] = each_org.get("org_id",[])
                  org_obj["org_name"] = each_org.get("org_name")
                  venues = each_org.get("venues",[])
                  if len(venues) > 0:
                     venues_list = []
                     for each_venue in venues:
                        is_rescheduled = each_venue.get("rescheduled")
                        is_added = each_venue.get("added")
                        is_deleted = each_venue.get("deleted")
                        venue_obj={}
                        venue_obj["venue_id"] = each_venue.get("venueId")
                        venue_obj["venue_name"] = each_venue.get("venueName")
                        venue_obj["scheduled_date"] = each_venue.get("scheduleDate")

                        if is_webhook_required is None or is_webhook_required == True:
                           webhook_json = {}
                           webhook_json_inner_payload = {}
                           org_json = {}
                           venue_json = {}
                           webhook_json["type"] = "event"
                           webhook_json["timestamp"] = payload_timestamp.strftime("%Y-%m-%d %H:%M:%S")
                           org_json["id"] = each_org.get("org_id")
                           org_json["name"] = each_org.get("org_name")
                           venue_json["id"] = each_venue.get("venueId")
                           venue_json["name"] = each_venue.get("venueName")
                           webhook_json_inner_payload["org"] = org_json
                           webhook_json_inner_payload["venue"] = venue_json
                           webhook_json_inner_payload["severity"] = "minor"
                           webhook_json_inner_payload["firmware_version"] = payload.get("payload", {}).get("scheduled_version")
                           webhook_json_inner_payload["scheduled_date"] = each_venue.get("scheduleDate")
                           webhook_json_inner_payload["schedule_id"] = payload.get("alert_id")
                           webhook_json_inner_payload["display_name"] = "Firmware Update Cancelled" if is_deleted else "Firmware Update Rescheduled" if is_rescheduled else payload.get("display_name")
                           webhook_json_inner_payload["description"] = payload.get("description").replace("scheduled", "cancelled") if is_deleted else payload.get("description").replace("scheduled", "rescheduled") if is_rescheduled else payload.get("description")
                           webhook_json["payload"] = webhook_json_inner_payload

                           if update == True:
                              if is_deleted:
                                 # await self.webhook_trigger(each_org.get("org_id"), webhook_json)
                                 self.send_webhook_payload(each_org.get("org_id"), webhook_json)
                                 continue
                              elif is_added or is_rescheduled:
                                 # await self.webhook_trigger(each_org.get("org_id"), webhook_json)
                                 self.send_webhook_payload(each_org.get("org_id"), webhook_json)
                           else:
                              # await self.webhook_trigger(each_org.get("org_id"), webhook_json)
                              self.send_webhook_payload(each_org.get("org_id"), webhook_json)
                        
                        if not is_deleted:
                           affected_venues.append(each_venue.get("venueId"))
                           infrastructure = each_venue.get("infras",[])
                           if len(infrastructure) > 0:
                              infras_list = []
                              for each_infra in infrastructure:
                                 infra_obj = {}
                                 infra_obj["infra_id"] = each_infra.get("infraId")
                                 affected_infras.append(each_infra.get("infraId"))                           
                                 infra_obj["infra_name"] = each_infra.get("infraName")
                                 infra_obj["infra_category"] = 'switch' if int(each_infra.get("infraCategory",-1)) == 2 else 'ap'
                                 infras_list.append(infra_obj)
                              venue_obj["infrastructure"] = infras_list
                           venues_list.append(venue_obj)
                           org_obj["venues"] = venues_list
                  affected_entities = [org_obj]

                  org_id = each_org.get("org_id")
                  if "venues" not in org_obj:            # it means that while updating the schedule all the venues in this org are deleted, so need to ack the previous notification
                     continue
                  org_array.append(org_id)
                  alert_mapping = alerts_mapping_json.get(alert_type)
                  description = None
                  venue_id = payload.get("venue_id")
                  alert_code = 'alr_10'
                  
                  affected_venues = affected_venues if len(affected_venues) > 0 else json.dumps({})
                  affected_infras = affected_infras if len(affected_infras) > 0 else json.dumps({})

                  if update == True:
                     query = f"select * from {alerts_table} where alert_id = %s and org_id = %s and is_active = %s"
                     query_value = (alert_id, org_id, True,)
                     db_result = self.database_client.get_database_data(query, query_value)

                     if not db_result and len(db_result) == 0:
                        # Insert
                        alert_query = f"Insert into {alerts_table} (" + ", ".join(keys) + ") values (" + ", ".join(["%s"] * len(keys)) + ")"

                        venue_id = payload.get("venue_id")
                        alert_code = 'alr_10'

                        alert_params = [org_id, venue_id, alert_id, alert_mapping, None, payload_timestamp, payload_timestamp, alert_impact, alert_code, json.dumps(affected_entities), affected_venues, affected_infras, None, display_name, json.dumps(payload.get("payload", {})), 'open']
                     else:
                        # Update
                        alert_query = f"Update {alerts_table} set updated_at = %s, affected_entities = %s, affected_venues = %s, affected_infras = %s, metadata_payload = %s where alert_type = %s and alert_id = %s and org_id = %s and is_active = %s"

                        alert_params = [payload_timestamp, json.dumps(affected_entities), affected_venues, affected_infras, json.dumps(payload.get("payload", {})), alert_mapping, alert_id, org_id, True]

                     self.database_client.single_store_to_database(alert_query, alert_params)
                     self.database_client.connection.commit()

                  else:
                     alert_query_value = [org_id, venue_id, alert_id, alert_mapping, description, payload_timestamp, payload_timestamp, alert_impact, 
                     alert_code, json.dumps(affected_entities), affected_venues, affected_infras, None, display_name, json.dumps(payload.get("payload", {})), 'open']

                     alert_params.append(tuple(alert_query_value),)

               # To acknowledge alerts whose org_id not in org_array
               if org_array:
                  query = f"""
                        Update {alerts_table} set alert_status = %s, updated_at = %s, is_active = %s where alert_id = %s and org_id not in %s and is_active = %s returning *
                     """
                  query_value = ['acknowledge', payload_timestamp, False, alert_id, tuple(org_array), True]
               else:
                  query = f"""
                        Update {alerts_table} set alert_status = %s, updated_at = %s, is_active = %s where alert_id = %s and is_active = %s returning *
                     """
                  query_value = ['acknowledge', payload_timestamp, False, alert_id, True]
               self.execute_alerts_transaction(query, query_value)
               
               if update == True:   
                  self.database_client.connection.commit()
                  print("Success")
                  return
                        
            elif alert_type == "n3":
               self.process_webhook_payload(alert_code, payload)
            else:
               logger.warning(f"Alerts | Unsupported alert type: {alert_type}")
               return
            # print("alarm query ", alert_query)
            # alert_params = (org_id, venue_id,  alert_id, alert_mapping, description, payload_timestamp, payload_timestamp, alert_impact, alert_code)
            # , json.dumps(affected_entities), json.dumps(affected_venues), json.dumps(affected_infras))
            # print("alarm params", alert_params)

            # alerts_list.append(tuple(alert_query_value),)

            inserted_rows = None

            if alert_type == "n0":
               if (infra_status == False or infra_org_type_id == 4):
                  if alert_code == 'alr_1':
                     inserted_rows = self.database_client.bulk_store_to_database(alarm_alert_query, alert_params)
               else:
                  inserted_rows = self.database_client.bulk_store_to_database(alarm_alert_query, alert_params)
            else:
               inserted_rows = self.database_client.bulk_store_to_database(alert_query, alert_params)

            if alert_type == "n0" and inserted_rows is not None:
               for inserted_row in inserted_rows:
                  # print("inserted_row: ", inserted_row)
                  if inserted_row:
                     webhook_json = {}
                     webhook_json_inner_payload = {}
                     org_json = {}
                     venue_json = {}
                     infra_json = {}
                     webhook_json["type"] = "alarm"
                     webhook_json["timestamp"] = str(inserted_row[6])
                     org_json["id"] = query_result[6]
                     org_json["name"] = query_result[7]
                     venue_json["id"] = query_result[4]
                     venue_json["name"] = query_result[5]
                     infra_json["id"] = query_result[0]
                     infra_json["name"] = query_result[3]
                     infra_json["type"] = "ap" if query_result[2] == 1 else "switch"
                     infra_json["mac"] = query_result[1]
                     infra_json["model"] = query_result[8]
                     webhook_json_inner_payload["org"] = org_json
                     webhook_json_inner_payload["venue"] = venue_json
                     webhook_json_inner_payload["infra"] = infra_json
                     webhook_json_inner_payload["alarm_id"] = inserted_row[9]
                     webhook_json_inner_payload["display_name"] = display_name
                     alert_code = inserted_row[15]
                     metadata = inserted_row[19]
                     description_generated = self.generate_alerts_description(alert_code, metadata)
                     webhook_json_inner_payload["description"] = description_generated
                     webhook_json_inner_payload["severity"] = "minor" if inserted_row[14] == 0 else "major" if inserted_row[14] == 1 else "critical"
                     webhook_json_inner_payload["status"] = "active"
                     webhook_json["payload"] = webhook_json_inner_payload
                     # print("Webhook json inside process alerts............", webhook_json)
                     # response = await self.webhook_trigger(inserted_row[2], webhook_json)
                     self.send_webhook_payload(inserted_row[2], webhook_json)

            self.database_client.connection.commit()


         elif category == 'alert_ack':          # If payload category is alert_ack- Acknowledge an existing alert
            move_required = False
            send_firmware_webhooks = False
            keys = ["alert_type", "updated_at", "org_id", "venue_id", "infra_id"]
            alert_type = payload.get("alert_type","").lower()     
            alert_mapping = alerts_mapping_json.get(alert_type)
       
            impact_string = payload.get("impact","").lower()
            alert_id = payload.get("alert_id")
            event_type = payload.get("type","")
            alert_ack_status = 'acknowledge'
            # alert_ack_query = f"""UPDATE alerts SET alert_status = %s, updated_at = %s where alert_id = %s and alert_type = %s and alert_status = %s """
            if (alert_type == "n2"):
               is_deleted = payload.get("deleted")
               is_webhook_required = payload.get("webhook")
               alert_ack_query = f"""UPDATE alerts SET updated_at = %s """
               alert_ack_params = []
               org_id = payload.get("org_id")
               venue_id = payload.get("venue_id")
               infra_id = payload.get("infra_id")
               if org_id is not None:
                  alert_ack_params.append(payload_timestamp)
                  if venue_id is not None:
                     alert_ack_query = alert_ack_query + f""", affected_venues = array_remove(affected_venues, %s) """
                     alert_ack_params.extend([venue_id])
                  if infra_id is not None:
                     alert_ack_query = alert_ack_query + f""", affected_infras = array_remove(affected_infras, %s) """
                     alert_ack_params.extend([infra_id])
                  if venue_id is None and infra_id is None:
                     alert_ack_query = alert_ack_query + f""", alert_status = %s, is_active = %s """
                     alert_ack_params.extend(['acknowledge', False])
                     move_required = True
                  alert_ack_query = alert_ack_query + f""" where alert_id = %s and alert_type = %s and is_active = %s and org_id = %s returning *"""
                  alert_ack_params.extend([alert_id, alert_mapping, True, payload.get("org_id")])
               else:
                  alert_ack_query = alert_ack_query + f""", alert_status = %s, is_active = %s where alert_id = %s and alert_type = %s and is_active = %s returning *"""
                  if is_deleted and (is_webhook_required is None or is_webhook_required == True):
                     send_firmware_webhooks = True
                     # alert_ack_query = alert_ack_query + f""", alert_status = %s, is_active = %s where alert_id = %s and alert_type = %s and is_active = %s returning *"""
                  # else:
                  #    alert_ack_query = alert_ack_query + f""", alert_status = %s, is_active = %s where alert_id = %s and alert_type = %s and is_active = %s"""
                  alert_ack_params.extend([payload_timestamp, 'acknowledge', False, alert_id, alert_mapping, True])
                  move_required = True
               alert_ack_params = tuple(alert_ack_params,)
            elif alert_type == "n1":
               if payload.get("entity_type") == 2 and (infra_status == False or infra_org_type_id == 4):
                  prev_status = self.prev_alert_status(alert_id, 'alr_11', True)
                  alert_ack_status = 'silent_acknowledge' if prev_status == 'silent' else 'acknowledge'
               alert_ack_query = f"""UPDATE alerts SET alert_status = %s, updated_at = %s, is_active = %s where alert_id = %s and alert_type = %s and is_active = %s """
               if alert_code is not None: alert_ack_query = alert_ack_query + f""" and alert_code = %s"""
               alert_ack_params = [alert_ack_status, payload_timestamp, False, alert_id, alert_mapping, True]
               if alert_code is not None: alert_ack_params.append(alert_code)
               alert_ack_params = tuple(alert_ack_params,)
               alert_ack_query = alert_ack_query + " returning *"
               move_required = True
            elif alert_type == "n0":
               infra_id = payload.get("infra_id")
               if infra_status == False or infra_org_type_id == 4:
                  prev_status = self.prev_alert_status(infra_id, alert_code)
                  alert_ack_status = 'silent_acknowledge' if prev_status == 'silent' else 'acknowledge'

               alert_ack_query = f"""UPDATE alerts SET alert_status = %s, updated_at = %s, is_active = %s where infra_id = %s and alert_type = %s and is_active = %s """
               if alert_code is not None: alert_ack_query = alert_ack_query + f""" and alert_code = %s"""
               alert_ack_params = [alert_ack_status, payload_timestamp, False, infra_id, alert_mapping, True]
               if alert_code is not None: alert_ack_params.append(alert_code)
               alert_ack_params = tuple(alert_ack_params,)
               alert_ack_query = alert_ack_query + " returning *"
               move_required = True
            elif alert_type == "n3":
               self.process_webhook_payload(alert_code, payload)
            # alerts_list = []
            # if alert_type == "n0":           # This alert type denotes an alarm
            #    if payload.get("org_id") is None:
            #       logger.warning("This infrastructure is not registered with Shasta. Aborting alert processing.")
            #       return
            #    alert_json = {}
            #    alert_json["alert_type"] = alerts_mapping_json.get(alert_type)
            #    alert_json["updated_at"] = payload_timestamp
            #    alert_json["infra_id"] = payload.get("infra_id")
            #    alert_json["org_id"] = payload.get("org_id")
            #    alert_json["venue_id"] = payload.get("venue_id")
            #    alert_json["alert_id"] = payload.get("alert_id")
            #    alerts_list.append(alert_json)
            # elif alert_type == "n1":   # This alert type denotes a ticket notification
            #    alert_json = {}
            #    alert_json["alert_type"] = alerts_mapping_json.get(alert_type)
            #    alert_json["updated_at"] = payload_timestamp
            #    alert_json["org_id"] = payload.get("org_id")
            #    alert_json["alert_id"] = payload.get("alert_id")
            #    alerts_list.append(alert_json)

            # elif alert_type == "n2":   # This alert type denotes a firmware notification
            #    alert_json = {}
            #    alert_json["alert_type"] = alerts_mapping_json.get(alert_type)
            #    alert_json["updated_at"] = payload_timestamp
            #    alert_json["alert_id"] = payload.get("alert_id")
            #    alerts_list.append(alert_json)
            # else:
            #    logger.error("Alerts | Unsupported alert type")
            #    return


            # alert_ack_query = f"""UPDATE alerts SET alert_status = %s, updated_at = %s where alert_id = %s and alert_type = %s and alert_status = %s """
            # if alert_code is not None: alert_ack_query = alert_ack_query + f""" and alert_code = %s"""
            # alert_ack_params = ['acknowledge', payload_timestamp, alert_id, alert_type, 'open']
            # if alert_code is not None: alert_ack_params.append(alert_code)
            # alert_ack_params = tuple(alert_ack_params,)

            if alert_type != "n3":
               if move_required:
                  ack_result = self.execute_alerts_transaction(alert_ack_query, alert_ack_params)
               else:
                  print("-- alert ack query", self.database_client.cursor.mogrify(alert_ack_query, alert_ack_params))
                  ack_result = self.database_client.single_store_to_database(alert_ack_query, alert_ack_params)
               
               if ack_result is not None and alert_type == "n0":
                  for each_ack_result in ack_result:
                     if each_ack_result:
                        if ((infra_org_type_id == 4 or infra_status == False) and each_ack_result[15] == 'alr_1') or (infra_org_type_id != 4 and infra_status == True):
                           webhook_json = {}
                           webhook_json_inner_payload = {}
                           org_json = {}
                           venue_json = {}
                           infra_json = {}
                           webhook_json["type"] = "alarm"
                           webhook_json["timestamp"] = str(each_ack_result[7])
                           org_json["id"] = query_result[6]
                           org_json["name"] = query_result[7]
                           venue_json["id"] = query_result[4]
                           venue_json["name"] = query_result[5]
                           infra_json["id"] = query_result[0]
                           infra_json["name"] = query_result[3]
                           infra_json["type"] = "ap" if query_result[2] == 1 else "switch"
                           infra_json["mac"] = query_result[1]
                           infra_json["model"] = query_result[8]
                           if event_type == "pipeline.ap.up" or event_type == "pipeline.switch.up":
                              infra_json["dhcp-vsi"] = json.loads(dhcp_vsi)                  
                           webhook_json_inner_payload["org"] = org_json
                           webhook_json_inner_payload["venue"] = venue_json
                           webhook_json_inner_payload["infra"] = infra_json
                           webhook_json_inner_payload["alarm_id"] = each_ack_result[9]
                           webhook_json_inner_payload["display_name"] = display_name
                           alert_code = each_ack_result[15]
                           metadata = each_ack_result[19]
                           description_generated = self.generate_alerts_description(alert_code, metadata)
                           webhook_json_inner_payload["description"] = description_generated
                           webhook_json_inner_payload["severity"] = "minor" if each_ack_result[14] == 0 else "major" if each_ack_result[14] == 1 else "critical"
                           webhook_json_inner_payload["status"] = "inactive"
                           webhook_json["payload"] = webhook_json_inner_payload
                           # response = await self.webhook_trigger(each_ack_result[2], webhook_json)
                           self.send_webhook_payload(each_ack_result[2], webhook_json)
               elif ack_result is not None and alert_type == "n2" and send_firmware_webhooks:
                  for each_ack_result in ack_result:
                     if each_ack_result:
                        affected_entities = each_ack_result[11]
                        for each_entity in affected_entities:
                           org_id = each_entity.get("org_id")
                           org_name = each_entity.get("org_name")
                           metadata = each_ack_result[19]
                           scheduled_version = metadata.get("scheduled_version")
                           venues_array = each_entity.get("venues")
                           for venue in venues_array:
                              venue_id = venue.get("venue_id")
                              venue_name = venue.get("venue_name")
                              scheduled_date = venue.get("scheduled_date")
                              webhook_json = {}
                              webhook_json_inner_payload = {}
                              org_json = {}
                              venue_json = {}
                              webhook_json["type"] = "event"
                              webhook_json["timestamp"] = str(each_ack_result[7])
                              org_json["id"] = org_id
                              org_json["name"] = org_name
                              venue_json["id"] = venue_id
                              venue_json["name"] = venue_name
                              webhook_json_inner_payload["org"] = org_json
                              webhook_json_inner_payload["venue"] = venue_json
                              webhook_json_inner_payload["severity"] = "minor"
                              webhook_json_inner_payload["firmware_version"] = scheduled_version
                              webhook_json_inner_payload["scheduled_date"] = scheduled_date
                              webhook_json_inner_payload["schedule_id"] = each_ack_result[9]
                              webhook_json_inner_payload["display_name"] = "Firmware Update Cancelled"
                              webhook_json_inner_payload["description"] = "A firmware update to <scheduled_version> is cancelled".replace("<scheduled_version>", scheduled_version)
                              webhook_json["payload"] = webhook_json_inner_payload
                              # await self.webhook_trigger(org_id, webhook_json)
                              self.send_webhook_payload(org_id, webhook_json)

            self.database_client.connection.commit()
            logger.info(f"Alert | Type {payload.get('alert_type')} | Payload_timestamp {payload_timestamp} | Update sucess---")         
         else: 
            logger.warning(f"Alerts | Unsupported alert category: {category}")
         
      except CustomException as cusErr:
         logger.error(f"Alert | CustomError {cusErr}")
      except KeyError as kErr:
         logger.error(f"Alert | Type {payload.get('alert_type')} | Payload_timestamp {payload_timestamp} | KeyError {kErr}")
      except Exception as Err:
         logger.error(f"Alert | Type {payload.get('alert_type')} | Payload_timestamp {payload_timestamp} | Error {Err}")

   def process_tickets(self, topic, message):
      try:
         logger.debug(f"Ticket | Parsing ticket payload")
         message = message.get("message",{}) if topic == "cloud_event_queue" else message
         category = message.get("category")
         message = message.get("data") if topic == "cloud_event_queue" else message
         payload = message.get("payload")
         payload_timestamp = datetime.fromtimestamp(payload.get('timestamp'), pytz.timezone("UTC"))
         inner_payload = payload.get("payload")

         if category == "ticket":
            inner_payload["created_at"] = datetime.fromtimestamp(inner_payload["created_at"], pytz.timezone("UTC").strftime("%Y-%m-%d %H:%M:%S"))
            inner_payload["updated_at"] = datetime.fromtimestamp(inner_payload["updated_at"], pytz.timezone("UTC").strftime("%Y-%m-%d %H:%M:%S"))
            infra_id = payload.get("infra_id")
            venue_id = payload.get("venue_id")
            org_id = payload.get("org_id")

            if infra_id is not None:
               ticket_metadata_query = f"""select 
                     infra_item_id as infra_id, 
                     mac_address as device_serial, 
                     infra_category as type,
                     infra_display_name as infra_name, 
                     infra.venue_id, 
                     name as venue_name,
                     infra.org_id,
                     display_name as org_name,
                     infra_type
                  from public.\"Infrastructure\" infra
                  join public.\"Venue\" venue on (infra.venue_id = venue.venue_id and venue.is_active = true)
                  join public.\"Organization\" org on (infra.org_id = org.org_id and org.is_active = true)
                  where infra_item_id = %s and infra.is_active = true
               """

               ticket_metadata_params = (infra_id,)
            elif venue_id is not None:
               ticket_metadata_query = f"""select 
                                          venue.venue_id, 
                                          name as venue_name,
                                          venue.org_id,
                                          display_name as org_name
                                       from public.\"Venue\" venue
                                       join public.\"Organization\" org on (venue.org_id = org.org_id and org.is_active = true)
                                       where venue_id = %s and venue.is_active = true
                                    """
               
               ticket_metadata_params = (venue_id,)
            else:
               ticket_metadata_query = f"""select org_id, display_name from public.\"Organization\" where org_id = %s"""
               ticket_metadata_params = (org_id,)
               
            ticket_metadata_query_result = self.database_client.get_database_data(ticket_metadata_query, ticket_metadata_params)
            ticket_metadata_query_result = ticket_metadata_query_result[0]

            if infra_id is not None:
               org_json = {}
               venue_json = {}
               infra_json = {}
               org_json["id"] = ticket_metadata_query_result[6]
               org_json["name"] = ticket_metadata_query_result[7]
               venue_json["id"] = ticket_metadata_query_result[4]
               venue_json["name"] = ticket_metadata_query_result[5]
               infra_json["id"] = ticket_metadata_query_result[0]
               infra_json["name"] = ticket_metadata_query_result[3]
               infra_json["type"] = "ap" if ticket_metadata_query_result[2] == 1 else "switch"
               infra_json["mac"] = ticket_metadata_query_result[1]
               infra_json["model"] = ticket_metadata_query_result[8]
               inner_payload["org"] = org_json
               inner_payload["venue"] = venue_json
               inner_payload["infra"] = infra_json
            elif venue_id is not None:
               org_json = {}
               venue_json = {}
               org_json["id"] = ticket_metadata_query_result[2]
               org_json["name"] = ticket_metadata_query_result[3]
               venue_json["id"] = ticket_metadata_query_result[0]
               venue_json["name"] = ticket_metadata_query_result[1]
               inner_payload["org"] = org_json
               inner_payload["venue"] = venue_json
            else:
               org_json = {}
               org_json["id"] = ticket_metadata_query_result[0]
               org_json["name"] = ticket_metadata_query_result[1]
               inner_payload["org"] = org_json

            webhook_json = {}
            webhook_json_inner_payload = {}
            webhook_json["type"] = "ticket"
            webhook_json["timestamp"] = payload_timestamp.strftime("%Y-%m-%d %H:%M:%S")
            webhook_json_inner_payload = inner_payload
            webhook_json["payload"] = webhook_json_inner_payload
            # response = await self.webhook_trigger(org_id, webhook_json)
            self.send_webhook_payload(org_id, webhook_json)

            self.database_client.connection.commit()
         else: 
            logger.warning(f"Tickets | Unsupported category: {category}")

      except CustomException as cusErr:
         logger.error(f"Ticket | CustomError {cusErr}")
      except KeyError as kErr:
         logger.error(f"Ticket | Payload_timestamp {payload_timestamp} | KeyError {kErr}")
      except Exception as Err:
         logger.error(f"Ticket | Payload_timestamp {payload_timestamp} | Error {Err}")
