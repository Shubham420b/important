import os
import pytz  
import json
import re

from datetime import datetime
from src.services.infrastructure_service import InfrastructureService
from src.utils.logger import LoggerService
from src.services.kafka_service import KafkaService
from src.services.redis_service import RedisService
from src.services.database_service import DatabaseService
from src.consumers.kafka.events import EventDataProcessor
from src.services.opensearch_service import OpensearchService
from src.utils.exceptions import CustomException
from src.config.supported_events import alert_code_json

from src.core.vendor_lookup import LookupMAC
from src.config.kafka_config import INFRA_PAYLOAD_CATEGORY, INFRA_PAYLOAD_TOPIC, KAFKA_AP_EVENTS_TOPIC
from src.config.kafka_config import WEBHOOK_PAYLOAD_CATEGORY, WEBHOOK_TOPIC

events_data_processor = EventDataProcessor()
logger = LoggerService().get_logger(__name__, '/state/stateModule')

channel_2g = json.loads(os.environ.get('BAND_CHANNELS_2G'))
channel_5g = json.loads(os.environ.get('BAND_CHANNELS_5G'))
index_name = os.environ.get("OPENSEARCH_REALTIME_INDEX")
development_env = os.environ.get("DEVELOPMENT_ENV")

class StateDataProcessor(CustomException):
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

   def process_infra_realtime_stats(self, payload, infra_metadata):
      try: 
         state = payload.get('state')
         device_serial = payload.get('serial').lower()
         timestamp = datetime.fromtimestamp(payload.get('state').get('unit').get('localtime'),pytz.timezone("UTC"))
         logger.debug(f"Processing infra realtime stats for device_serial {device_serial}")
         table_name = "infra_stats_realtime"
         org_id = infra_metadata.get("org_id")
         venue_id = infra_metadata.get("venue_id")
         infra_id = infra_metadata.get("infra_id")
         infra_category = infra_metadata.get("infra_category")
         query_params = []

         link_state_json = state.get("link-state",{})
         lldp_peers_json = state.get("lldp-peers",{})
         
         for direction in link_state_json:
            interfaces = link_state_json.get(direction, {})
            for interface_name, interface_data in list(interfaces.items()):
               interface_data.pop('counters', None)
               interface_data.pop('delta_counters', None)

            # for interface_name, interface_data in list(interfaces.items()):
            #    if interface_name.lower().startswith('eth'):
            #       if str(interface_data.get('carrier')).lower() != 'true':
            #          del interfaces[interface_name]
            #       else:
            #          interface_data.pop('counters', None)
            #          interface_data.pop('delta_counters', None)
            #    else:
            #       if interface_data.get('carrier') != 1:
            #          del interfaces[interface_name]
            #       else:
            #          interface_data.pop('counters', None)
            #          interface_data.pop('delta_counters', None)
         
         # Check if record exists
         check_query = f"""
            SELECT 1 FROM {table_name}
            WHERE device_serial = %s and org_id = %s and venue_id = %s  
         """
         check_params = [device_serial, org_id, venue_id]
         result = self.database_client.get_database_data(check_query, check_params)
         
         if result and len(result) > 0:
            query = f"""
               UPDATE {table_name} 
               SET org_id = %s,
                  venue_id= %s,
                  infra_id = %s,
                  infra_category = %s,
                  timestamp = %s,
                  link_state_json = %s,
                  lldp_peers_json = %s
               WHERE device_serial = %s AND 
                  org_id = %s AND 
                  venue_id = %s
            """
            params = [
               org_id,
               venue_id,
               infra_id,
               infra_category,
               timestamp,
               json.dumps(link_state_json),
               json.dumps(state.get("lldp-peers", {})),
               device_serial,
               org_id,
               venue_id
            ]
         else:
            query = f"""
               INSERT INTO {table_name} 
               (org_id, venue_id, infra_id, infra_category, device_serial, timestamp, link_state_json, lldp_peers_json)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """
            params = [
               org_id,
               venue_id,
               infra_id,
               infra_category,
               device_serial,
               timestamp,
               json.dumps(link_state_json),
               json.dumps(state.get("lldp-peers", {}))
            ]
         
         return [query, params]
      except KeyError as kErr:
         logger.error(f"State | Device_serial {device_serial} | Payload_timestamp {timestamp} | keyError {kErr}")
      except Exception as Err:
         logger.error(f"State | Device_serial {device_serial} | Payload_timestamp {timestamp} | Error {Err}")

         
   # Function for network traffic
   def process_network_traffic(self, payload, infra_metadata, infra_cached_stats):
      try:

         state = payload.get('state')
         device_serial = payload.get('serial').lower()
         timestamp = datetime.fromtimestamp(payload.get('state').get('unit').get('localtime'),pytz.timezone("UTC"))

         logger.debug(f"Processing networks traffic for device_serial {device_serial}")
         table_name = "network_traffic"
         interfaces = state['interfaces']
         org_id = infra_metadata.get("org_id")
         venue_id = infra_metadata.get("venue_id")
         traffic_query = f"INSERT INTO {table_name} ("
         traffic_params = []    
         keys = ["org_id", "venue_id", "device_serial", "timestamp", "ssid", "tx_bytes", "rx_bytes", "modified_tx", "modified_rx", "delta_tx", "delta_rx"]

         traffic_query = traffic_query + ", ".join(keys) + f") VALUES %s"

         ssid_details = {}
         already_checked_ssid = set()
         store_to_cache = {}
         for each_interface in interfaces:
            for each_ssid in each_interface.get("ssids",[]):
               ssid_name = each_ssid.get("ssid").lower()
               if ssid_name not in already_checked_ssid:
                  tx_bytes = each_ssid.get("counters",{}).get("tx_bytes",0)
                  rx_bytes = each_ssid.get("counters",{}).get("rx_bytes",0)
               else:
                  tx_bytes = each_ssid.get("counters",{}).get("tx_bytes",0) + ssid_details[ssid_name]["tx_bytes"]
                  rx_bytes = each_ssid.get("counters",{}).get("rx_bytes",0) + ssid_details[ssid_name]["rx_bytes"]

               ssid_details[ssid_name] = {
                  "tx_bytes": each_ssid.get("counters",{}).get("tx_bytes",0), 
                  "rx_bytes": each_ssid.get("counters",{}).get("rx_bytes",0)
               }
               already_checked_ssid.add(ssid_name)
               modified_tx = int(tx_bytes)/(1000*1000)
               modified_rx = int(rx_bytes)/(1000*1000)
               if "delta_counters" in each_ssid:
                  delta_tx = int(each_ssid.get("delta_counters", {}).get("tx_bytes", 0))/(1000*1000)
                  delta_rx = int(each_ssid.get("delta_counters", {}).get("rx_bytes", 0))/(1000*1000)
               else:
                  cached_ssid_traffic = json.loads(infra_cached_stats.get("ssid_traffic_" + str(ssid_name), json.dumps({"tx_bytes":0,"rx_bytes":0})))
                  delta_tx = round(modified_tx - cached_ssid_traffic.get("tx_bytes"), 6) if modified_tx > cached_ssid_traffic.get("tx_bytes") else 0
                  delta_rx = round(modified_rx - cached_ssid_traffic.get("rx_bytes"), 6) if modified_rx > cached_ssid_traffic.get("rx_bytes") else 0
               redis_hashvalue = {}                        
               redis_hashvalue["tx_bytes"] = modified_tx
               redis_hashvalue["rx_bytes"] = modified_rx
               store_to_cache["ssid_traffic_" + str(ssid_name)] = json.dumps(redis_hashvalue)

               query_values_list = [org_id, venue_id, device_serial, timestamp, ssid_name, tx_bytes, rx_bytes, modified_tx, modified_rx, delta_tx, delta_rx]
               traffic_params.append(tuple(query_values_list),)
         if len(store_to_cache) > 0:
            self.redis_client.set_multivalue_hash(str(device_serial) + "_stats", store_to_cache)
         return [traffic_query, traffic_params]
      except KeyError as kErr:
         logger.error(f"State | Device_serial {device_serial} | Payload_timestamp {timestamp} | keyError {kErr}")
      except Exception as Err:
         logger.error(f"State | Device_serial {device_serial} | Payload_timestamp {timestamp} | Error {Err}")

   # Function for infrastructure traffic
   def process_infra_traffic(self, payload, infra_metadata, infra_cached_stats, associations_traffic):
      try:
         state = payload.get('state')
         device_serial = payload.get('serial').lower()
         timestamp = datetime.fromtimestamp(payload.get('state').get('unit').get('localtime'),pytz.timezone("UTC"))

         logger.debug(f"Processing interfaces traffic for device_serial {device_serial}")
         association_tx_sum = associations_traffic[0] if len(associations_traffic) > 0 else 0
         association_rx_sum = associations_traffic[1] if len(associations_traffic) > 0 else 0
         table_name = os.environ.get('DEVICE_INTERFACE_TABLE')
         org_id = infra_metadata.get("org_id")
         venue_id = infra_metadata.get("venue_id")
         interface_query = f"INSERT INTO {table_name} ("

         keys = ["org_id", "venue_id", "device_serial", "timestamp", "name", "association_tx", "association_rx", "tx_bytes", "rx_bytes", "modified_tx", "modified_rx", "delta_tx", "delta_rx"]

         interface_query = interface_query + ", ".join(keys) + f") VALUES %s"
         interface_params = []
         store_to_cache = {}

         delta_tx = 0
         delta_rx = 0

         link_state_traffic = state.get("link-state",{}).get("upstream",{})
         if "WAN" in link_state_traffic:   
            WAN_traffic = link_state_traffic.get("WAN", {})  
            tx_bytes = WAN_traffic.get("counters",{}).get("tx_bytes", 0)
            rx_bytes = WAN_traffic.get("counters",{}).get("rx_bytes", 0)
            
            modified_tx = int(tx_bytes)/(1000*1000)
            modified_rx = int(rx_bytes)/(1000*1000)

            if "delta_counters" in WAN_traffic:
               print("WAN -> delta counters")
               delta_tx = int(WAN_traffic.get("delta_counters",{}).get("tx_bytes",0))/(1000*1000)
               delta_rx = int(WAN_traffic.get("delta_counters",{}).get("rx_bytes",0))/(1000*1000)
            elif "counters" in WAN_traffic:
               print("WAN -> counters")
               device_cached_traffic = json.loads(infra_cached_stats.get("infra_traffic", json.dumps({"modified_tx":0,"modified_rx":0})))
               previous_modified_tx = device_cached_traffic.get("modified_tx", 0)
               previous_modified_rx = device_cached_traffic.get("modified_rx", 0)
               delta_tx = round(modified_tx - previous_modified_tx, 6) if modified_tx > previous_modified_tx else 0
               delta_rx = round(modified_rx - previous_modified_rx, 6) if modified_rx > previous_modified_rx else 0
            store_to_cache["infra_traffic"] = json.dumps({"modified_tx":modified_tx, "modified_rx": modified_rx})
            print("tx_byts, rx_bytes, modified_tx, modified_rx, delta_tx, delta_rx", tx_bytes, "  ", rx_bytes, " ", modified_tx,"  ", modified_rx, "  ", delta_tx, "  ", delta_rx)
         
         else:                # Switch doesn't have link-state counters support yet.
            print("WAN -> Switch")
            tx_bytes = 0
            rx_bytes = 0
            for each_data in link_state_traffic:
               if each_data[0:3].lower() == 'eth':
                  tx_bytes += link_state_traffic.get(each_data, {}).get("counters", {}).get("tx_bytes", 0)
                  rx_bytes += link_state_traffic.get(each_data, {}).get("counters", {}).get("rx_bytes", 0)
            
            modified_tx = int(tx_bytes)/(1000*1000)
            modified_rx = int(rx_bytes)/(1000*1000)
            device_cached_traffic = json.loads(infra_cached_stats.get("infra_traffic", json.dumps({"modified_tx":0,"modified_rx":0})))
            previous_modified_tx = device_cached_traffic.get("modified_tx", 0)
            previous_modified_rx = device_cached_traffic.get("modified_rx", 0)
            delta_tx = round(modified_tx - previous_modified_tx, 6) if modified_tx > previous_modified_tx else 0
            delta_rx = round(modified_rx - previous_modified_rx, 6) if modified_rx > previous_modified_rx else 0
            store_to_cache["infra_traffic"] = json.dumps({"modified_tx":modified_tx, "modified_rx": modified_rx})

            print("tx_byts, rx_bytes, modified_tx, modified_rx, delta_tx, delta_rx", tx_bytes, "up", rx_bytes, " ", modified_tx,"  ", modified_rx, "  ", delta_tx, "  ", delta_rx)

         query_values_list = [org_id, venue_id, device_serial, timestamp, "up", association_tx_sum, association_rx_sum, tx_bytes, rx_bytes, modified_tx, modified_rx, delta_tx, delta_rx]
         interface_params.append(tuple(query_values_list),)
         if len(store_to_cache) > 0:
            self.redis_client.set_multivalue_hash(str(device_serial) + "_stats", store_to_cache)

         return [interface_query, interface_params]
      except KeyError as kErr:
         logger.error(f"Interfaces | Device_serial {device_serial} | Payload_timestamp {timestamp} | InterfaceJson | keyError {kErr}")
      except Exception as Err:
         logger.error(f"Interfaces | Device_serial {device_serial} | Payload_timestamp {timestamp} | InterfaceJson | Error {Err}")
      

   def process_ssid_statistics(self, payload, infra_metadata):
      try:
         statistics_params = []
         state = payload.get('state')
         mac_address = payload.get('serial').lower()
         timestamp = datetime.fromtimestamp(payload.get('state').get('unit').get('localtime'),pytz.timezone("UTC"))

         logger.debug(f"Processing infrastructure ssids JSON for device: {mac_address}")
         table_name = "infra_ssid_statistics"
         interfaces = state['interfaces']
         org_id = infra_metadata.get("org_id")
         venue_id = infra_metadata.get("venue_id")
         infra_id = infra_metadata.get("infra_id")
         # radios = state.get("radios", [])
         # channels = {}
         # if len(radios) > 0:
         #    for each_radio in radios:
         #       band = each_radio.get("band", [])[0]
         #       channel = each_radio.get("channel", 0)
         #       channels[band] = channel
         statistics_query = f"INSERT INTO {table_name} ("

         keys = ["org_id", "venue_id", "infra_id", "mac_address", "timestamp", "ssid", "bssid", "band", "cloud_id", "delta_tx", "delta_rx", "tx_dropped", "tx_error", "tx_packets", "tx_failed", "tx_retries", "rx_dropped", "rx_error", "rx_packets", "collisions"]

         statistics_query = statistics_query + ", ".join(keys) + f") VALUES %s"
         for each_interface in interfaces:
            for each_ssid in each_interface.get("ssids",[]):
               band = each_ssid.get("band")
               bssid  = each_ssid.get("bssid")
               cloud_id = int(each_ssid.get("cloud-id")) if each_ssid.get("cloud-id") is not None and len(each_ssid.get("cloud-id")) > 0 else None
               ssid = each_ssid.get("ssid").lower()
               
               delta_tx = int(each_ssid.get("delta_counters", {}).get("tx_bytes", 0))
               delta_rx = int(each_ssid.get("delta_counters", {}).get("rx_bytes", 0))
               tx_dropped = int(each_ssid.get("delta_counters", {}).get("tx_dropped", 0))
               tx_error = int(each_ssid.get("delta_counters", {}).get("tx_errors", 0))
               tx_packets = int(each_ssid.get("delta_counters", {}).get("tx_packets", 0))
               tx_failed = int(each_ssid.get("delta_counters", {}).get("tx_failed", 0))
               tx_retries = int(each_ssid.get("delta_counters", {}).get("tx_retries", 0))
               rx_dropped = int(each_ssid.get("delta_counters", {}).get("rx_dropped", 0))
               rx_error = int(each_ssid.get("delta_counters", {}).get("rx_errors", 0))
               rx_packets = int(each_ssid.get("delta_counters", {}).get("rx_packets", 0))
               collisions = int(each_ssid.get("delta_counters", {}).get("collisions", 0))
               # channel = channels.get(band, None)
               ssid_query_value = (
                  org_id,
                  venue_id,
                  infra_id,
                  mac_address,
                  timestamp,
                  ssid,
                  bssid,
                  band,
                  cloud_id,
                  delta_tx,
                  delta_rx,
                  tx_dropped,
                  tx_error,
                  tx_packets,
                  tx_failed,
                  tx_retries,
                  rx_dropped,
                  rx_error,
                  rx_packets,
                  collisions
                  # channel
               )
               statistics_params.append(tuple(ssid_query_value),)
         return [statistics_query, statistics_params]
      except KeyError as kErr:
         logger.error(f"State | Device_serial {mac_address} | Payload_timestamp {timestamp} | keyError {kErr}")
      except Exception as Err:
         logger.error(f"State | Device_serial {mac_address} | Payload_timestamp {timestamp} | Error {Err}")


   # Function for infrastructure traffic
   def process_port_statistics(self, payload, infra_metadata):
      try:
         state = payload.get('state')
         mac_address = payload.get('serial').lower()
         timestamp = datetime.fromtimestamp(payload.get('state').get('unit').get('localtime'),pytz.timezone("UTC"))
         uplink_interface = payload.get("state", {}).get("uplink_interface", "")

         logger.debug(f"Processing infrastructure link_state JSON for device: {mac_address}")

         table_name = "switch_port_statistics"
         org_id = infra_metadata.get("org_id")
         venue_id = infra_metadata.get("venue_id")
         infra_id = infra_metadata.get("infra_id")
         infra_category = infra_metadata.get("infra_category")
         if infra_category is not None and int(infra_category) == 1:
            logger.debug("Infrastructure currently being processed is not a switch. Aborting the process.")
            return [None, None]
         
         infra_cached_statistics = self.redis_client.get_hash_all(str(mac_address) + "_port_statistics")
         statistics_query = f"INSERT INTO {table_name} ("

         keys = ["org_id", "venue_id", "infra_id", "mac_address", "timestamp", "port", "poe", "tx_bytes", "rx_bytes", "delta_tx", "delta_rx", "tx_dropped", "tx_error", "tx_packets", "rx_dropped", "rx_error", "rx_packets", "collisions", "delta_tx_packets", "delta_rx_packets", "loop_detection_json", "is_uplink_port"]

         statistics_query = statistics_query + ", ".join(keys) + f") VALUES %s"
         statistics_params = []
         store_to_cache = {}

         delta_tx = 0
         delta_rx = 0
         statistics_params = []
         link_state_json = state.get("link-state",{}).get("upstream",{})
         for each_port in link_state_json:
            if each_port[0:3].lower() == 'eth':
                  tx_bytes = link_state_json.get(each_port, {}).get("counters", {}).get("tx_bytes", 0)
                  rx_bytes = link_state_json.get(each_port, {}).get("counters", {}).get("rx_bytes", 0)
                  tx_dropped = link_state_json.get(each_port, {}).get("counters", {}).get("tx_dropped", 0)
                  tx_error = link_state_json.get(each_port, {}).get("counters", {}).get("tx_error", 0)
                  tx_packets= link_state_json.get(each_port, {}).get("counters", {}).get("tx_packets", 0)
                  rx_dropped = link_state_json.get(each_port, {}).get("counters", {}).get("rx_dropped", 0)
                  rx_error = link_state_json.get(each_port, {}).get("counters", {}).get("rx_error", 0)
                  rx_packets= link_state_json.get(each_port, {}).get("counters", {}).get("rx_packets", 0)
                  collisions = link_state_json.get(each_port, {}).get("counters", {}).get("collisions", 0)
                  poe = link_state_json.get(each_port, {}).get("poe",{}).get("output-power", 0)
                  loop_detection_json = link_state_json.get(each_port, {}).get("loop-detect-protocol",{}).get("stp",{})
                  is_uplink_port = each_port.lower() == uplink_interface.lower()

                  modified_tx = int(tx_bytes)
                  modified_rx = int(rx_bytes)
                  port_cached_statistics = json.loads(infra_cached_statistics.get(each_port.lower(), json.dumps({"modified_tx":0,"modified_rx":0,"tx_packets":0, "rx_packets":0})))
                  # infra_cached_statistics = json.loads(infra_cached_stats.get("switch_port_statistics", json.dumps({"modified_tx":0,"modified_rx":0})))
                  previous_modified_tx = port_cached_statistics.get("modified_tx", 0)
                  previous_modified_rx = port_cached_statistics.get("modified_rx", 0)
                  previous_tx_packets = port_cached_statistics.get("tx_packets", 0)
                  previous_rx_packets = port_cached_statistics.get("rx_packets", 0)

                  delta_tx = round(modified_tx - previous_modified_tx, 6) if modified_tx > previous_modified_tx else 0
                  delta_rx = round(modified_rx - previous_modified_rx, 6) if modified_rx > previous_modified_rx else 0
                  delta_tx_packets = round(tx_packets - previous_tx_packets, 6) if tx_packets > previous_tx_packets else 0
                  delta_rx_packets = round(rx_packets - previous_rx_packets, 6) if rx_packets > previous_rx_packets else 0

                  store_to_cache[each_port.lower()] = json.dumps({"modified_tx":modified_tx, "modified_rx": modified_rx, "tx_packets": tx_packets, "rx_packets":rx_packets})
                  port_query_value = (
                     org_id,
                     venue_id,
                     infra_id,
                     mac_address,
                     timestamp,
                     each_port.lower(),
                     poe,
                     tx_bytes,
                     rx_bytes,
                     delta_tx,
                     delta_rx,
                     tx_dropped,
                     tx_error,
                     tx_packets,
                     rx_dropped,
                     rx_error,
                     rx_packets,
                     collisions,
                     delta_tx_packets,
                     delta_rx_packets,
                     json.dumps(loop_detection_json),
                     is_uplink_port
                  )
                  statistics_params.append(tuple(port_query_value),)
         if len(store_to_cache) > 0: 
            self.redis_client.set_multivalue_hash(str(mac_address) + "_port_statistics", store_to_cache)
         return [statistics_query, statistics_params]
      except KeyError as kErr:
         logger.error(f"Interfaces | Device_serial {mac_address} | Payload_timestamp {timestamp} | InterfaceJson | keyError {kErr}")
      except Exception as Err:
         logger.error(f"Interfaces | Device_serial {mac_address} | Payload_timestamp {timestamp} | InterfaceJson | Error {Err}")


   def process_lldp_peers(self, payload, infra_metadata):
      try:
         state = payload.get('state')
         mac_address = payload.get('serial').lower()
         timestamp = datetime.fromtimestamp(payload.get('state').get('unit').get('localtime'),pytz.timezone("UTC"))

         logger.debug(f"Processing infrastructure lldp_peers JSON for device: {mac_address}")

         table_name = "switch_port_realtime_statistics"
         infra_category = infra_metadata.get("infra_category")
         if infra_category is not None and int(infra_category) == 1:
            logger.debug("Infrastructure currently being processed is not a switch. Aborting the process.")
            return [None, None, None, None]

         latest_counters_query = f"INSERT INTO {table_name} ("

         keys = ["device_mac", "switch_mac", "timestamp", "port", "out_power", "out_current", "speed"]

         latest_counters_query = latest_counters_query + ", ".join(keys) + f") VALUES %s"
         latest_counters_params = []

         link_state_json = state.get("link-state",{}).get("upstream",{})
         lldp_peers_json = state.get("lldp-peers", {}).get("upstream", {})

         for each_lldp_peer in lldp_peers_json:
            if each_lldp_peer[0:3].lower() == 'eth':
               reported_devices_array = lldp_peers_json.get(each_lldp_peer, [])
               for each_device in reported_devices_array:
                  ap_mac = each_device.get("mac").lower() if each_device.get("mac") is not None else None
                  ap_mac = re.sub(r':','', ap_mac) if ap_mac is not None else None
                  out_power = link_state_json.get(each_lldp_peer, {}).get("poe",{}).get("output-power", 0)
                  out_current = link_state_json.get(each_lldp_peer, {}).get("poe",{}).get("output-current", 0)
                  speed = link_state_json.get(each_lldp_peer, {}).get("speed")
                  lldp_peer_query_value = (
                     ap_mac,
                     mac_address,
                     timestamp,
                     each_lldp_peer.lower(),
                     out_power,
                     out_current,
                     speed
                  )
                  latest_counters_params.append(tuple(lldp_peer_query_value),)
         flush_older_data_query = f"""delete from {table_name} where timestamp < %s and switch_mac = %s"""
         flush_older_data_params = (timestamp, mac_address)
         return [latest_counters_query, latest_counters_params, flush_older_data_query, flush_older_data_params]
      except KeyError as kErr:
         logger.error(f"Interfaces | Device_serial {mac_address} | Payload_timestamp {timestamp} | InterfaceJson | keyError {kErr}")
      except Exception as Err:
         logger.error(f"Interfaces | Device_serial {mac_address} | Payload_timestamp {timestamp} | InterfaceJson | Error {Err}")


   # Function for interfaces traffic
   def process_interfaces(self, payload, infra_metadata,infra_cached_stats, associations_traffic):
      try:
         state = payload.get('state')
         device_serial = payload.get('serial').lower()
         timestamp = datetime.fromtimestamp(payload.get('state').get('unit').get('localtime'),pytz.timezone("UTC"))

         logger.debug(f"Processing interfaces traffic for device_serial {device_serial}")
         association_tx_sum = associations_traffic[0] if len(associations_traffic) > 0 else 0
         association_rx_sum = associations_traffic[1] if len(associations_traffic) > 0 else 0
         table_name = os.environ.get('DEVICE_INTERFACE_TABLE')
         org_id = infra_metadata.get("org_id")
         venue_id = infra_metadata.get("venue_id")
         interface_query = f"INSERT INTO {table_name} ("

         keys = ["org_id", "venue_id", "device_serial", "timestamp", "name", "association_tx", "association_rx", "tx_bytes", "rx_bytes", "modified_tx", "modified_rx", "delta_tx", "delta_rx", "interface_uptime"]

         interface_query = interface_query + ", ".join(keys) + f") VALUES %s"
         interface_params = []
         store_to_cache = {}

         for each_interface in state.get("interfaces",[]):
            interface_name = each_interface.get("name")
            interface_prefix = each_interface['name'][0:2] if each_interface.get('name') is not None else 'down'
            interface_uptime = each_interface.get("uptime")

            if 'counters-aggregate' in each_interface:
               tx_bytes = each_interface["counters-aggregate"]["tx_bytes"]
               rx_bytes = each_interface["counters-aggregate"]["rx_bytes"]
               modified_tx = int(tx_bytes)/(1000*1000)
               modified_rx = int(rx_bytes)/(1000*1000)
            
            elif 'counters' in each_interface:
               tx_bytes = each_interface.get("counters",{}).get("tx_bytes",0)
               rx_bytes = each_interface.get("counters",{}).get("rx_bytes",0)
               modified_tx = int(tx_bytes + association_tx_sum)/(1000*1000) if interface_prefix == "up" else int(tx_bytes)/(1000*1000)
               modified_rx = int(rx_bytes + association_rx_sum)/(1000*1000) if interface_prefix == "up" else int(rx_bytes)/(1000*1000)

            if "delta_counters" in each_interface:
               delta_tx = int(each_interface.get("delta_counters",{}).get("tx_bytes",0))/(1000*1000)
               delta_rx = int(each_interface.get("delta_counters",{}).get("rx_bytes",0))/(1000*1000)
            else:
               device_cached_traffic = json.loads(infra_cached_stats.get("traffic_" + str(interface_name), json.dumps({"modified_tx":0,"modified_rx":0})))
               previous_modified_tx = device_cached_traffic.get("modified_tx", 0)
               previous_modified_rx = device_cached_traffic.get("modified_rx", 0)
               delta_tx = round(modified_tx - previous_modified_tx, 6) if modified_tx > previous_modified_tx else 0
               delta_rx = round(modified_rx - previous_modified_rx, 6) if modified_rx > previous_modified_rx else 0
               store_to_cache["traffic_" + str(interface_name)] = json.dumps({"modified_tx":modified_tx, "modified_rx": modified_rx})

            query_values_list = [org_id, venue_id, device_serial, timestamp, interface_name, association_tx_sum, association_rx_sum, tx_bytes, rx_bytes, modified_tx, modified_rx, delta_tx, delta_rx, interface_uptime]
            interface_params.append(tuple(query_values_list),)
            if len(store_to_cache) > 0:
               self.redis_client.set_multivalue_hash(str(device_serial) + "_stats", store_to_cache)
         return [interface_query, interface_params]
      except KeyError as kErr:
         logger.error(f"Interfaces | Device_serial {device_serial} | Payload_timestamp {timestamp} | InterfaceJson | keyError {kErr}")
      except Exception as Err:
         logger.error(f"Interfaces | Device_serial {device_serial} | Payload_timestamp {timestamp} | InterfaceJson | Error {Err}")
      
   # Function to parse state json from payload
   def process_stats(self, payload, infra_metadata, infra_cached_stats):
      try:
         state = payload.get('state')
         device_serial = payload.get('serial').lower()
         
         logger.debug(f"Processing infrastructure stats for device_serial {device_serial}")
         table_name = os.environ.get('DEVICE_STATE_TABLE')
         
         org_id = infra_metadata.get("org_id")
         venue_id = infra_metadata.get("venue_id")
         device_serial = payload.get('serial').lower()
         timestamp = datetime.fromtimestamp(payload.get('state').get('unit').get('localtime'),pytz.timezone("UTC"))

         radios = state.get("radios",[])
         load = state.get("unit",{}).get("load",[])
         memory = json.dumps(state.get("unit",{}).get("memory",{}))
         uptime = state.get("unit", {}).get("uptime",0)
         cpu_load = state.get("unit",{}).get("cpu_load",[])
         # public_ip = state.get("interfaces",[])[0].get("ipv4",{}).get("public_ip","") if infra_metadata.get("infra_category") is not None and int(infra_metadata.get("infra_category")) == 1 else state.get("public_ip","") 
         
         ipv4_array = []
         if infra_metadata.get("infra_category") is not None and int(infra_metadata.get("infra_category")) == 1:
            ipv4_array = state.get("interfaces",[])[0].get("ipv4",{}).get("addresses",[])
         elif infra_metadata.get("infra_category") is not None and int(infra_metadata.get("infra_category")) == 2:
            for each_interface in state.get("interfaces",[]):
               if each_interface.get("location").lower() == "/svi/1":
                  ipv4_array = each_interface.get("ipv4",{}).get("addresses",[])
                  break

         # if (len(ipv4_array) > 0) and ("/24" not in ipv4_array[0]):
         #    ipv4_array[0] = str(ipv4_array[0]) + "/24"
         # print("ipv4 array============>", ipv4_array)
         ipv4_address = ipv4_array[0].split("/")[0] if len(ipv4_array) > 0  else ""
         # public_ip = public_ip.split("/")[0] if len(public_ip) > 0 else ""

         stats_query = f"INSERT INTO {table_name} ("
         keys = ["org_id", "venue_id", "device_serial", "timestamp", "uptime", "uptime_delta", "load", "memory", "cpu_load"]
         stats_query = f"""INSERT INTO {table_name} ( {", ".join(keys)} ) VALUES ( {", ".join(["%s"] * len(keys))} )"""

         device_cached_uptime = infra_cached_stats.get("uptime", "0")
         if int(device_cached_uptime) <= int(uptime):
            uptime_delta_value = int(uptime) - int(device_cached_uptime)
         else:
            uptime_delta_value = uptime
         store_to_cache = {
            "uptime": uptime,
            "memory": memory,
            "load": json.dumps(load),
            "cpu_load": json.dumps(cpu_load),
            "radios": json.dumps(radios),
            "ipv4": ipv4_address
            # "public_ip":public_ip
         }
         
         stats_params = [org_id, venue_id, device_serial, timestamp , uptime, uptime_delta_value, load, memory, cpu_load]
         self.redis_client.set_multivalue_hash(str(device_serial) + "_stats", store_to_cache)
         radios_details_json = {}
         if radios and len(radios) > 0:
            for each_radio in radios:
               # print("each radio is ", each_radio)
               each_radio_band = each_radio.get("band",['No band'])[0]
               each_radio_channel = each_radio.get("channel")
               each_radio_channel_width = each_radio.get("channel_width")
               each_radio_tx_power = each_radio.get("tx_power")
               radios_details_json[each_radio_band.lower()] = json.dumps({"channel": each_radio_channel, "channel_width": each_radio_channel_width, "tx_power": each_radio_tx_power})
         default_radio_json = {
            "channel":None,
            "channel_width": None,
            "tx_power": None
         }
         # print("Radios details =====>> ", radios_details_json)

         # public_ip = None if len(public_ip) == 0 else public_ip
         ipv4_address = None if len(ipv4_address) == 0 else ipv4_address
               
         update_infrastructure_query = f"""update public.\"Infrastructure\" set private_ip = %s, radio_2g = radio_2g || %s, radio_5g = radio_5g || %s, radio_6g = radio_6g || %s, uptime_reported = %s where mac_address = %s and is_active = true"""
         update_infrastructure_params = (ipv4_address, radios_details_json.get('2g',json.dumps(default_radio_json)), radios_details_json.get("5g",json.dumps(default_radio_json)), radios_details_json.get("6g",json.dumps(default_radio_json)), uptime, device_serial)
         # self.database_manager.cursor.mogrify(update_infrastructure_query, update_infrastructure_params)
         self.database_client.single_store_to_database(update_infrastructure_query, update_infrastructure_params)


         return [stats_query, stats_params]
      except KeyError as kErr:
         logger.error(f"State | Device_serial {device_serial} | Payload_timestamp {timestamp} | StateJson | keyError {kErr}")
      except Exception as Err:
         logger.error(f"State | Device_serial {device_serial} | Payload_timestamp {timestamp} | StateJson | Error {Err}")

   # Function to get list of connected UEs
   def process_UEs(self, payload, channel_json, infra_metadata, infra_cached_stats):
      try:
         state = payload.get('state')
         device_serial = payload.get('serial').lower()
         timestamp_epoch = payload.get('state').get('unit').get('localtime')
         timestamp = datetime.fromtimestamp(timestamp_epoch,pytz.timezone("UTC"))

         userdevice_table_name = "device_realtime_clients"

         logger.debug(f"Processing UEs for device_serial {device_serial}")
         connected_mac_list  = set()

         connected_devices_details = []
         disconnected_devices_details = []
         connected_devices_json = {}

         association_tx_sum = 0
         association_rx_sum = 0
         connected_query_key = f"INSERT INTO device_connected_clients_old ("
         disconnected_query_key = f"INSERT INTO device_disconnected_clients_old ("
         _connected_query = "INSERT INTO device_connected_clients ("
         _disconnected_query = "INSERT INTO device_disconnected_clients ("
         connected_params = []    
         disconnected_params = []

         history_connected_keys_array = ["connected_time", "org_id", "venue_id", "venue_name", "device_serial", "timestamp", "mac", "channel", "band", "tx_bytes", "rx_bytes", "rssi", "bssid", "vendor", "ipv4_addresses","ipv6_addresses", "ssid", "userdevice_status", "delta_tx", "delta_rx"]

         history_disconnected_keys_array = ["org_id", "venue_id", "device_serial", "timestamp", "mac", "userdevice_status"]
         _history_keys = ["org_id", "venue_id", "device_serial", "timestamp", "userdevice_details", "userdevice_status"]

         _connected_query = f"""{_connected_query} {", ".join(_history_keys)} ) VALUES ( {", ".join(["%s"] * len(_history_keys))} )"""
         _disconnected_query = f"""{_disconnected_query} {", ".join(_history_keys)} ) VALUES ( {", ".join(["%s"] * len(_history_keys))} )"""

         connected_query_key = connected_query_key + ", ".join(history_connected_keys_array) + f") VALUES %s"
         disconnected_query_key = disconnected_query_key + ", ".join(history_disconnected_keys_array) + f") VALUES %s"

         org_id = infra_metadata.get("org_id")
         venue_id = infra_metadata.get("venue_id")
         infra_id = infra_metadata.get("infra_id")
         venue_name = infra_metadata.get("venue_name").replace("'","`") if infra_metadata.get("venue_name") is not None else infra_metadata.get("venue_name")

         ue_details_json = {}
         for each_interface in state.get("interfaces", []):
            clients_array = each_interface.get('clients',[])
            clients_lookup = {}
            for each_client in clients_array:
               clients_lookup[each_client.get("mac")] = {"ipv4_addresses": each_client.get("ipv4_addresses"), "ipv6_addresses": each_client.get("ipv6_addresses")}
            for each_ssid in each_interface.get('ssids',[]):
               phy = each_ssid.get('phy')
               channel = channel_json.get(phy)
               band = each_ssid.get("band","").upper()
               network_id = each_ssid.get("cloud-id") if each_ssid.get("cloud-id") is not None and len(each_ssid.get("cloud-id")) > 0 else None

               # if channel_json.get(phy) is not None and int(channel_json.get(phy)) in channel_5g:
               #    band = "5G"
               # elif channel_json.get(phy) is not None and int(channel_json.get(phy)) in channel_2g:
               #    band = "2G"
               # else:
               #    band = None
               
               for each_association in each_ssid.get('associations',[]):
                  connected_status = "connected"
                  connected_time = each_association.get("connected")
                  ssid_string = each_ssid.get('ssid')
                  ue_mac = each_association.get('station')
                  interface_prefix = each_interface['name'][0:2] if each_interface.get('name') is not None else 'down'

                  if interface_prefix == 'up':
                     association_tx_sum = association_tx_sum + int(each_association.get("tx_bytes",0))
                     association_rx_sum = association_rx_sum = int(each_association.get("rx_bytes",0))
                  tx_bytes = int(each_association.get("tx_bytes",0))/(1000*1000)
                  rx_bytes = int(each_association.get("rx_bytes",0))/(1000*1000)
                  rssi = each_association.get("rssi")
                  bssid = each_association.get("bssid")
                  vendor = self.vendor_manager.mac_lookup(ue_mac)
                  ipv4_addresses = [each_association.get("ipaddr_v4")] if each_association.get("ipaddr_v4") is not None else []
                  ipv6_addresses = [each_association.get("ipaddr_v6")] if each_association.get("ipaddr_v6") is not None else []
                  if each_association.get("ipaddr_v4") is None or each_association.get("ipaddr_v4") == '0.0.0.0':
                     client_IPs = clients_lookup.get(ue_mac,{})
                     ipv4_addresses, ipv6_addresses = client_IPs.get("ipv4_addresses",[]), client_IPs.get("ipv6_addresses",[])
                  if "delta_counters" in each_association:
                     delta_tx = int(each_association.get("delta_counters",{}).get("tx_bytes",0))/(1000*1000)
                     delta_rx = int(each_association.get("delta_counters",{}).get("rx_bytes",0))/(1000*1000)
                  else:
                     delta_tx, delta_rx = 0, 0                  
                  connected_query_value = (connected_time, org_id, venue_id, venue_name, device_serial, timestamp, ue_mac, channel, band, tx_bytes, rx_bytes, rssi, bssid, vendor, ipv4_addresses, ipv6_addresses, ssid_string, connected_status, delta_tx, delta_rx)

                  connect_UE_details_json = {
                     "org_id": org_id,
                     "venue_id": venue_id,
                     "device_serial": device_serial,
                     "infra_id": infra_id,
                     "venue_name": venue_name,
                     "timestamp": timestamp_epoch,
                     "mac": ue_mac,
                     "channel": channel,
                     "band": band,
                     "rssi": rssi,
                     "vendor": vendor,
                     "ipv4_addresses": ipv4_addresses,
                     "ipv6_addresses": ipv6_addresses,
                     "ssid": ssid_string,
                     "userdevice_status": connected_status,
                     "connected_time": connected_time,
                     "tx_bytes": tx_bytes,
                     "rx_bytes": rx_bytes,
                     "delta_tx": delta_tx,
                     "delta_rx": delta_rx,
                     "network_id": network_id,
                     "event_type": "pipeline.client.join"
                  }
                  connected_devices_json[ue_mac] = connect_UE_details_json
                  ue_details_json[ue_mac] = tuple(connected_query_value)
                  connected_mac_list.add(ue_mac)

         total_connected_UEs = len(connected_mac_list)
         if total_connected_UEs > 0:
            mac_to_check = tuple(connected_mac_list)
            query = f"select device_serial, mac, connected_time from device_realtime_clients where mac in %s and device_serial != %s and userdevice_status = %s;"
            query_params = (mac_to_check, device_serial, "connected")
            query_result = self.database_client.get_database_data(query, query_params)
            if query_result is not None and len(query_result) > 0:
               for each_row in query_result:
                  row_mac = each_row[1]
                  row_connected_time = each_row[2]
                  ue_record = ue_details_json[row_mac]
                  ue_connected_time = ue_record[0]
                  if ue_connected_time > row_connected_time:
                     del ue_details_json[row_mac]
                     del connected_devices_json[row_mac]
                     connected_mac_list.remove(row_mac)
            
         total_connected_UEs = len(connected_mac_list)
         connected_params = list(ue_details_json.values())
         connected_devices_details = list(connected_devices_json.values())
         prev_mac_list = infra_cached_stats.get("ue_list")
         
         disconnected_status = "disconnected"
         if prev_mac_list is None:
            mac_to_check = tuple(connected_mac_list)

            prev_client_query = f"Select mac from {userdevice_table_name} where device_serial = %s and userdevice_status = 'connected'"
            prev_client_query = prev_client_query + ( f"and mac not in %s" if len(mac_to_check) > 0 else " ")

            prev_client_prams = (device_serial, mac_to_check) if len(mac_to_check) > 0 else (device_serial,)

            previous_clients = self.database_client.get_database_data(prev_client_query, prev_client_prams)
            # print("result is ",previous_clients)
            prev_mac_list = [x[0] for x in previous_clients] if previous_clients is not None and len(previous_clients) > 0 else []
         else:
            prev_mac_list = json.loads(prev_mac_list)

         disconnected_mac_list = [mac for mac in prev_mac_list if mac not in connected_mac_list]
   
         for each_mac in disconnected_mac_list:
            disconnected_query_value = [org_id, venue_id, device_serial, timestamp, each_mac, disconnected_status]
            disconnect_UE_details_json = {
               "org_id": org_id,
               "venue_id": venue_id,
               "infra_id": infra_id,
               "venue_name": venue_name,
               "device_serial": device_serial,
               "timestamp": timestamp_epoch,
               "mac": each_mac,
               "userdevice_status": disconnected_status,
               "event_type": "pipeline.client.leave",
               "ipv4_addresses": [],
               "ipv6_addresses": []
            }
            disconnected_devices_details.append(disconnect_UE_details_json)
            disconnected_params.append(tuple(disconnected_query_value),)

         logger.debug(f"Total connected UEs: {len(connected_devices_details)} | Total disconnected UEs: {len(disconnected_devices_details)}")
         store_to_cache = json.dumps(list(connected_mac_list))
         self.redis_client.set_hash(str(device_serial) + "_stats", "ue_list", store_to_cache)

         keys_not_required = ["org_id", "venue_id", "device_serial", "infra_id", "venue_name", "timestamp", "vendor", "userdevice_status", "event_type"]
         query_connected_ue_list = [{key:item[key] for key in item.keys() if key not in keys_not_required} for item in connected_devices_details]
         query_disconnected_ue_list = [{key:item[key] for key in item.keys() if key not in keys_not_required} for item in disconnected_devices_details]
         
         _connected_params = (org_id, venue_id, device_serial, timestamp, json.dumps(query_connected_ue_list), "connected") if len(connected_devices_details) > 0 else []
         _disconnected_params = (org_id, venue_id, device_serial, timestamp, json.dumps(query_disconnected_ue_list), "disconnected") if len(disconnected_devices_details) > 0 else []

         # print("------------------ connected list", connected_mac_list)
         # print("disconnected_list-----------", )
         return [connected_query_key, connected_params], [disconnected_query_key, disconnected_params], [association_tx_sum, association_rx_sum],  [connected_devices_details ,disconnected_devices_details], [_connected_query, _connected_params], [_disconnected_query, _disconnected_params]

      except KeyError as kErr:
         logger.error(f"UE Association | Device_serial {device_serial} | Payload_timestamp {timestamp} | ConnectedJson | KeyError {kErr}")
         return [None, None], [None, None], [None, None], [None, None]
      except Exception as Err:
         logger.error(f"UE Association | Device_serial {device_serial} | Payload_timestamp {timestamp} | ConnectedJson | Error {Err}")
         return [None, None], [None, None], [None, None], [None, None]

   # Function to generate channle JSON for UEs
   def get_channel_json(self, state):
      result_json = {}
      if 'radios' in state:
         radios = state['radios']
         if len(radios) > 0:
            for each_radio in radios:
               result_json[each_radio['phy']] = each_radio['channel'][0]  if isinstance(each_radio['channel'],list) else each_radio['channel']         # Temp fix.. Issue is having channel list instead of single channel
      return result_json

   # Function to generate document for Opensearch dashboard
   def generate_opensearch_document(self, infra_metadata, total_connected_ue, timestamp, device_serial):
      try:
         global development_env
         document = {}
         organization = {}
         venue = {}
         access_point =  {}
         if len(infra_metadata) == 1:
            logger.warning(f"State |  Device_serial: {device_serial} | Payload_timestamp: {timestamp} | Metadata {infra_metadata} | No metadata found")
            return document
         organization["id"] = int(infra_metadata.get("org_id"))
         organization["name"] = infra_metadata.get("org_name")
         venue["id"] = int(infra_metadata.get("venue_id"))
         venue["name"] = infra_metadata.get("venue_name")
         access_point["id"] = int(infra_metadata.get("infra_id"))
         access_point["name"] = infra_metadata.get("infra_name")
         access_point["ueCount"] = int(total_connected_ue)

         document["timestamp"] = timestamp
         document["env"] = development_env
         document["organization"] = organization
         document["venue"] = venue
         document["access_point"] = access_point
      except Exception as docErr:
         logger.error(f"State |  Device_serial: {device_serial} | Payload_timestamp: {timestamp} | Metadata {infra_metadata} | OpensearchError {docErr}")
      finally:
         return document

   def push_notification_payload(self, device_serial, infra_metadata, alert_metadata):
      print("inside push not")
      send_push_notification = alert_code_json.get(alert_metadata.get("alert_code"), {}).get("enable_push_notification")
      if send_push_notification:
         notification_title = alert_code_json.get(alert_metadata.get("alert_code"), {}).get("push_notification_title")
         notification_description = alert_code_json.get(alert_metadata.get("alert_code"), {}).get("push_notification_description")
         org_name = infra_metadata.get("org_name","")
         infra_name = infra_metadata.get("infra_name","")
         venue_name = infra_metadata.get("venue_name","")
         infra_type = 'Switch' if infra_metadata.get("infra_category") is not None and int(infra_metadata.get("infra_category")) == 2 else 'AP'
         replacement_json = {
            "<org_name>": org_name,
            "<venue_name>": venue_name,
            "<infra_name>": infra_name,
            "<infra_type>": infra_type,
            "<ip_address>": alert_metadata.get("ip_address",""),
            "<aaa_server>": alert_metadata.get("aaa_server","")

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
                  "severity": "Minor" if alert_metadata.get("alert_impact") == 0 else "Major" if alert_metadata.get("alert_impact") == 1 else "Critical" if alert_metadata.get("alert_impact") == 2 else None,
                  "venue_id": infra_metadata.get("venue_id"),
                  "timestamp": str(alert_metadata.get("timestamp")),
                  "infra_name": infra_name,
                  "venue_name": venue_name,
                  "description": notification_description,
                  "display_name": notification_title,
                  "device_serial": device_serial
               }
            }
         }
         self.kafka_client.send_to_kafka("cloud_firebase", json.dumps(push_payload_to_send).encode('utf-8'))

   def process_alerts(self, payload, infra_metadata):
      try:
         logger.debug(f"Processing alerts")

         alert_query = ""
         state = payload.get('state')
         device_serial = payload.get("serial").lower()
         alert_raise_params = []
         alert_ack_params = []
         alert_ack_params_with_description = []
         if infra_metadata.get("infra_id") is None:
            logger.warning("No inra id found. Aborting alert check")
            return [None, None], [None, None], [None, None]

         payload_timestamp = datetime.fromtimestamp(payload.get('state').get('unit').get('localtime'),pytz.timezone("UTC"))
         alerts_table = "alerts"
         alert_keys = ["org_id", "venue_id", "alert_type", "affected_entities", "description", "created_at", "updated_at", "alert_impact",  "alert_code", "infra_id", "display_name", "metadata_payload", "alert_status"]
         alert_raise_query = f"INSERT INTO {alerts_table} ("
         alert_raise_query = alert_raise_query + ", ".join(alert_keys) + f") VALUES %s returning *"
         alert_ack_query = f"""
               UPDATE {alerts_table} set alert_status = %s, updated_at = %s, is_active = %s where infra_id = %s and alert_type = %s and alert_code = %s and is_active = %s returning *
            """ 
         alert_ack_query_with_description = f"""
               update {alerts_table} set alert_status = %s, updated_at = %s, is_active = %s where infra_id = %s and alert_type = %s and alert_code = %s and metadata_payload = %s and is_active = %s returning *
            """
         
         alarm_metadata = {}
         
         alert_status = 'open'

         payload_load = state.get("unit",{}).get("cpu_load",[])
         payload_memory = state.get("unit",{}).get("memory",{})
         payload_wan = state.get("link-state", {}).get("upstream", {}).get("WAN", {})
         speed = int(payload_wan.get("speed")) if payload_wan.get("speed") is not None else None

         payload_aaa_stats = state.get("aaa-stats", [])

         # print("........................................................................................")
         # print("speed: ", speed)
         # print("payload_aaa_stats: ", payload_aaa_stats)

         if len(payload_load) > 0:
            load_per = payload_load[0]
         else:
            load_per = None
            
         used_mem_per = int(int(payload_memory.get("total")) - int(payload_memory.get("free")))*100 / int(payload_memory.get("total"))

         # print("used memory percentage: ", used_mem_per)
         # print("used cpu percentage: ", load_per)

         infra_type = 'switch' if infra_metadata.get("infra_category") is not None and int(infra_metadata.get("infra_category")) == 2 else 'AP'
         is_cpu_alarm_history = self.redis_client.is_set_member("CPU_alarms", infra_metadata.get("infra_id"))
         is_memory_alarm_history = self.redis_client.is_set_member("Memory_alarms", infra_metadata.get("infra_id"))
         is_speed_alarm_history = self.redis_client.is_set_member("Speed_alarms", infra_metadata.get("infra_id"))

         payload_healthcheck_warning = []
         healthcheck_host = []

         is_healthcheck_present = state.get("healthcheck")

         if is_healthcheck_present is not None:
            payload_healthcheck_up0v0 = state.get("healthcheck", {}).get("data", {}).get("interfaces", {}).get("up0v0", {})

            # print("payload_healthcheck_up0v0: ", payload_healthcheck_up0v0)

            if payload_healthcheck_up0v0.get("dns") == False:
               payload_healthcheck_warning = payload_healthcheck_up0v0.get("warning", [])

            # print("warning array: ", payload_healthcheck_warning)
            
            for warning in payload_healthcheck_warning:
               healthcheck_host.append(warning.split(" ")[1])

            device_serial = payload.get("serial")
            hosts_in_redis = self.redis_client.get_set_members(device_serial + "_dns_unreachable")

            # print("hosts in redis", hosts_in_redis)
            # print("hosts in healthcheck", healthcheck_host)

            hosts_to_be_acknowledged = [host for host in hosts_in_redis if host not in healthcheck_host]
               
            for host in healthcheck_host:
               # print(host)
               is_host_alarm_history = self.redis_client.is_set_member(device_serial + "_dns_unreachable", host)
               # print(is_host_alarm_history)

               if is_host_alarm_history:
                  logger.debug(f"Already raised dns unreachable alarm for host {host}")
               
               elif not is_host_alarm_history:
                  logger.debug(f"Raising dns unreachable alarm for host {host}")
                  infra_id = infra_metadata.get("infra_id")
                  alert_type = "alarm"
                  affected_entities = [
                     {
                     "infra_id": infra_metadata.get("infra_id"),
                     "infra_name": infra_metadata.get("infra_name"),
                     "infra_category": infra_type.lower()
                     }
                  ]
                  description = None
                  display_name = 'DNS server is unreachable'

                  alert_impact = 2
                  org_id = infra_metadata.get("org_id")
                  venue_id = infra_metadata.get("venue_id")
                  alert_code = "alr_8"
                  alarm_metadata = {
                     "ip_address": host
                  }
                  dns_unreachable_alert_params = [org_id, venue_id, alert_type, json.dumps(affected_entities), description, payload_timestamp, payload_timestamp, alert_impact,  alert_code, infra_id, display_name, json.dumps(alarm_metadata), alert_status]
                  alert_raise_params.append(tuple(dns_unreachable_alert_params),)
                  self.redis_client.add_set(device_serial + "_dns_unreachable", host)
                  self.push_notification_payload(device_serial, infra_metadata, {"alert_code": alert_code, "alert_impact": alert_impact, "timestamp": payload_timestamp, "ip_address": host})

            for host in hosts_to_be_acknowledged:
               is_host_alarm_history = self.redis_client.is_set_member(device_serial + "_dns_unreachable", host)

               if is_host_alarm_history:
                  logger.debug(f"ACK for dns unreachable alarm for host {host}")
                  infra_id = infra_metadata.get("infra_id")
                  display_name = 'DNS unreachable'
                  alarm_metadata = {
                     "ip_address": host
                  }
                  dns_unreachable_alert_params = ['acknowledge', payload_timestamp, False, infra_id, 'alarm', 'alr_8', json.dumps(alarm_metadata), True, display_name]
                  alert_ack_params_with_description.append(tuple(dns_unreachable_alert_params),)
                  self.redis_client.delete_set(device_serial + "_dns_unreachable", host)

         if is_memory_alarm_history and used_mem_per > 75:
            logger.debug(f"Already raised alarm for higher Memory usage. Current memory usage: {used_mem_per}")

         elif not is_memory_alarm_history and used_mem_per > 75:
            logger.debug(f"Raising High Memory usage alarm. Current Memory usage: {used_mem_per}")
            infra_id = infra_metadata.get("infra_id")
            alert_type = "alarm"
            affected_entities = [
               {
               "infra_id": infra_metadata.get("infra_id"),
               "infra_name": infra_metadata.get("infra_name"),
               "infra_category": infra_type.lower()
               }
            ]
            description = None
            display_name = 'High Memory usage by AP'

            alert_impact = 1
            org_id = infra_metadata.get("org_id")
            venue_id = infra_metadata.get("venue_id")
            alert_code = "alr_3"

            alarm_metadata = {
               "infra_category_name": 'AP' if int(infra_metadata.get("infra_category")) == 1 else 'Switch',
               "infra_name": infra_metadata.get("infra_name"),
               "infra_id": infra_metadata.get("infra_id")
            }

            mem_alert_params = [org_id, venue_id, alert_type, json.dumps(affected_entities), description, payload_timestamp, payload_timestamp, alert_impact,  alert_code, infra_id, display_name, json.dumps(alarm_metadata), alert_status]
            alert_raise_params.append(tuple(mem_alert_params),)
            self.redis_client.add_set("Memory_alarms", infra_metadata.get("infra_id"))
            self.push_notification_payload(device_serial, infra_metadata, {"alert_code": alert_code, "alert_impact": alert_impact, "timestamp": payload_timestamp})
         elif is_memory_alarm_history and used_mem_per <= 75:
            logger.debug(f"ACK for High Memory usage alarm. Current Memory usage: {used_mem_per}")
            infra_id = infra_metadata.get("infra_id")
            display_name = 'High Memory usage by AP'
            mem_alert_params = ['acknowledge', payload_timestamp, False, infra_id, 'alarm', 'alr_3', True, display_name]
            alert_ack_params.append(tuple(mem_alert_params),)
            self.redis_client.delete_set("Memory_alarms", infra_metadata.get("infra_id"))

         if load_per is not None:
            if is_cpu_alarm_history and load_per > 75:
               logger.debug(f"Already raised alarm for higher CPU usage, Current CPU usage: {load_per}")

            elif not is_cpu_alarm_history and load_per > 75:
               logger.debug(f"Raising High CPU usage alarm. Current CPU usage: {load_per}")
               infra_id = infra_metadata.get("infra_id")
               alert_type = "alarm"
               affected_entities = [
                  {
                  "infra_id": infra_metadata.get("infra_id"),
                  "infra_name": infra_metadata.get("infra_name"),
                  "infra_category": infra_type.lower()
                  }
               ]
               description = None
               display_name = 'High CPU usage by AP'

               alert_impact = 1
               org_id = infra_metadata.get("org_id")
               venue_id = infra_metadata.get("venue_id")
               alert_code = "alr_2"

               alarm_metadata = {
                  "infra_category_name": 'AP' if int(infra_metadata.get("infra_category")) == 1 else 'Switch',
                  "infra_name": infra_metadata.get("infra_name"),
                  "infra_id": infra_metadata.get("infra_id")
               }

               cpu_alert_params = [org_id, venue_id, alert_type, json.dumps(affected_entities), description, payload_timestamp, payload_timestamp, alert_impact,  alert_code, infra_id, display_name, json.dumps(alarm_metadata), alert_status]
               alert_raise_params.append(tuple(cpu_alert_params),)
               self.redis_client.add_set("CPU_alarms", infra_metadata.get("infra_id"))
               self.push_notification_payload(device_serial, infra_metadata, {"alert_code": alert_code, "alert_impact": alert_impact, "timestamp": payload_timestamp})
            
            elif is_cpu_alarm_history and load_per <= 75:
               logger.debug(f"ACK for High CPU usage alarm. Current CPU usage: {load_per}")
               infra_id = infra_metadata.get("infra_id")
               display_name = 'High CPU usage by AP'
               cpu_alert_params = ['acknowledge', payload_timestamp, False, infra_id, 'alarm', 'alr_2', True, display_name]
               alert_ack_params.append(tuple(cpu_alert_params),)

               self.redis_client.delete_set("CPU_alarms", infra_metadata.get("infra_id"))

         if speed is not None:
            if is_speed_alarm_history and speed < 1000:
               logger.debug(f"Already raised alarm for degraded uplink speed, Current Uplink speed: {speed}")

            elif not is_speed_alarm_history and speed < 1000:
               logger.debug(f"Raising alarm for degraded uplink speed. Current Uplink speed: {speed}")
               infra_id = infra_metadata.get("infra_id")
               alert_type = "alarm"
               affected_entities = [
                  {
                  "infra_id": infra_metadata.get("infra_id"),
                  "infra_name": infra_metadata.get("infra_name"),
                  "infra_category": infra_type.lower()
                  }
               ]
               description = None
               display_name = 'Uplink negotiated less than 1 Gbps'

               alert_impact = 1
               org_id = infra_metadata.get("org_id")
               venue_id = infra_metadata.get("venue_id")
               alert_code = "alr_4"
               alarm_metadata = {
                  "infra_category_name": 'AP' if int(infra_metadata.get("infra_category")) == 1 else 'Switch',
                  "infra_name": infra_metadata.get("infra_name"),
                  "infra_id": infra_metadata.get("infra_id"),
                  "port_speed": speed
               }
               speed_alert_params = [org_id, venue_id, alert_type, json.dumps(affected_entities), description, payload_timestamp, payload_timestamp, alert_impact,  alert_code, infra_id, display_name, json.dumps(alarm_metadata), alert_status]
               alert_raise_params.append(tuple(speed_alert_params),)
               self.redis_client.add_set("Speed_alarms", infra_metadata.get("infra_id"))
               self.push_notification_payload(device_serial, infra_metadata, {"alert_code": alert_code, "alert_impact": alert_impact, "timestamp": payload_timestamp})
            
            elif is_speed_alarm_history and speed >= 1000:
               logger.debug(f"ACK for degraded uplink speed. Current Uplink speed: {speed}")
               infra_id = infra_metadata.get("infra_id")
               display_name = 'Uplink negotiated less than 1 Gbps'
               speed_alert_params = ['acknowledge', payload_timestamp, False, infra_id, 'alarm', 'alr_4', True, display_name]
               alert_ack_params.append(tuple(speed_alert_params),)

               self.redis_client.delete_set("Speed_alarms", infra_metadata.get("infra_id"))

         aaa_no_response_threshold = 0
         aaa_rtt_avg_threshold = 100

         for aaa_stat in payload_aaa_stats:
            device_serial = payload.get("serial")
            aaa_server = aaa_stat.get("aaa_server")
            aaa_port = aaa_stat.get("aaa_port")
            aaa_rejeted = aaa_stat.get("aaa_reejcted")
            aaa_no_response = aaa_stat.get("aaa_no_response")
            aaa_rtt_avg = aaa_stat.get("aaa_rtt_avg")

            # print("''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''''")
            # print("aaa_no_response: ", aaa_no_response)

            is_active_aaa_no_response = self.redis_client.get_hash(device_serial + "_stats", aaa_server + "_" + str(aaa_port) + "_aaa-no-response")
            # is_active_aaa_rejected = False
            is_active_aaa_rtt_avg = self.redis_client.get_hash(device_serial + "_stats", aaa_server + "_" + str(aaa_port) + "_aaa-rtt-avg")

            # print("....................................................", is_active_aaa_no_response)
            # print("....................................................", is_active_aaa_no_response)

            if is_active_aaa_no_response and aaa_no_response > aaa_no_response_threshold:
               logger.debug(f"Already raised alarm for aaa server didn't respond. Current clients with aaa no response: {aaa_no_response}")
            
            elif not is_active_aaa_no_response and aaa_no_response > aaa_no_response_threshold:
               logger.debug(f"Raising alarm for aaa server didn't respond. Current clients with aaa no response: {aaa_no_response}")
               infra_id = infra_metadata.get("infra_id")
               alert_type = "alarm"
               affected_entities = [
                  {
                  "infra_id": infra_metadata.get("infra_id"),
                  "infra_name": infra_metadata.get("infra_name"),
                  "infra_category": infra_type.lower()
                  }
               ]
               description = None
               display_name = 'AAA server not responding'

               alert_impact = 2
               org_id = infra_metadata.get("org_id")
               venue_id = infra_metadata.get("venue_id")
               alert_code = "alr_6"
               alarm_metadata = {
                  "aaa_server": aaa_server,
                  "aaa_port": aaa_port
               }
               aaa_no_response_alert_params = [org_id, venue_id, alert_type, json.dumps(affected_entities), description, payload_timestamp, payload_timestamp, alert_impact,  alert_code, infra_id, display_name, json.dumps(alarm_metadata), alert_status]
               alert_raise_params.append(tuple(aaa_no_response_alert_params),)
               self.redis_client.set_hash(device_serial + "_stats", aaa_server + "_" + str(aaa_port) + "_aaa-no-response", 1)
               self.push_notification_payload(device_serial, infra_metadata, {"alert_code": alert_code, "alert_impact": alert_impact, "timestamp": payload_timestamp, "aaa_server": aaa_server})

            elif is_active_aaa_no_response and aaa_no_response == 0:
               logger.debug(f"ACK for aaa server didn't respond. Current clients with aaa no response: {aaa_no_response}")
               infra_id = infra_metadata.get("infra_id")
               display_name = 'AAA server not responding'
               alarm_metadata = {
                  "aaa_server": aaa_server,
                  "aaa_port": aaa_port
               }
               aaa_no_response_alert_params = ['acknowledge', payload_timestamp, False, infra_id, 'alarm', 'alr_6', json.dumps(alarm_metadata), True, display_name]
               alert_ack_params_with_description.append(tuple(aaa_no_response_alert_params),)
               self.redis_client.del_sub_hash(device_serial + "_stats", aaa_server + "_" + str(aaa_port) + "_aaa-no-response")

            if is_active_aaa_rtt_avg and aaa_rtt_avg > aaa_rtt_avg_threshold:
               logger.debug(f"Already raised alarm for high avg aaa server rtt. Current avg aaa server rtt: {aaa_rtt_avg}")
            
            elif not is_active_aaa_rtt_avg and aaa_rtt_avg > aaa_rtt_avg_threshold:
               logger.debug(f"Raising alarm for high avg aaa server rtt. Current avg aaa server rtt: {aaa_rtt_avg}")
               infra_id = infra_metadata.get("infra_id")
               alert_type = "alarm"
               affected_entities = [
                  {
                  "infra_id": infra_metadata.get("infra_id"),
                  "infra_name": infra_metadata.get("infra_name"),
                  "infra_category": infra_type.lower()
                  }
               ]
               description = None
               display_name = 'AAA server slow response'

               alert_impact = 1
               org_id = infra_metadata.get("org_id")
               venue_id = infra_metadata.get("venue_id")
               alert_code = "alr_7"
               alarm_metadata = {
                  "aaa_server": aaa_server,
                  "aaa_port": aaa_port
               }
               aaa_rtt_avg_alert_params = [org_id, venue_id, alert_type, json.dumps(affected_entities), description, payload_timestamp, payload_timestamp, alert_impact,  alert_code, infra_id, display_name, json.dumps(alarm_metadata), alert_status]
               alert_raise_params.append(tuple(aaa_rtt_avg_alert_params),)
               self.redis_client.set_hash(device_serial + "_stats", aaa_server + "_" + str(aaa_port) + "_aaa-rtt-avg", 1)
               self.push_notification_payload(device_serial, infra_metadata, {"alert_code": alert_code, "alert_impact": alert_impact, "timestamp": payload_timestamp, "aaa_server": aaa_server})

            elif is_active_aaa_rtt_avg and aaa_rtt_avg <= aaa_rtt_avg_threshold:
               logger.debug(f"ACK for high avg aaa server rtt. Current avg aaa server rtt: {aaa_rtt_avg}")
               infra_id = infra_metadata.get("infra_id")
               display_name = 'AAA server slow response'
               alarm_metadata = {
                  "aaa_server": aaa_server,
                  "aaa_port": aaa_port
               }
               aaa_rtt_avg_alert_params = ['acknowledge', payload_timestamp,False, infra_id, 'alarm', 'alr_7', json.dumps(alarm_metadata), True, display_name]
               alert_ack_params_with_description.append(tuple(aaa_rtt_avg_alert_params),)
               self.redis_client.del_sub_hash(device_serial + "_stats", aaa_server + "_" + str(aaa_port) + "_aaa-rtt-avg")
            
         return [alert_raise_query, alert_raise_params], [alert_ack_query, alert_ack_params], [alert_ack_query_with_description, alert_ack_params_with_description]
      except KeyError as kErr:
         logger.error(f"State alerts | Payload_timestamp {payload_timestamp}  | KeyError {kErr}")
         return [None, None], [None, None], [None, None]
      except Exception as Err:
         logger.error(f"State Alerts | Payload_timestamp {payload_timestamp}  | Error {Err}")
         return [None, None], [None, None], [None, None]

   # Function to insert/update realtime UEs and sync with UE events
   def process_realtime_UEs(self, inner_payload, payload_type):
      try:
         # print("-----------------------------------inner payload is ", inner_payload)
         # realtime_table = os.environ.get('DEVICE_LATEST_CONNECTED_CLIENTS_TABLE')
         realtime_table = "device_realtime_clients"
         update_querypart = ""
         realtime_query = ""
         realtime_params = []
         query_keys = ["network_id", "org_id", "venue_id", "infra_id", "device_serial", "timestamp", "userdevice_status", "channel", "band",  "rssi", "vendor", "mac", "ipv6_addresses", "ssid", "event_type", "connected_time"]

         if payload_type == 'pipeline.client.leave':
            query_keys = ["org_id", "venue_id", "infra_id", "device_serial", "timestamp", "userdevice_status", "mac", "event_type", "ipv4_addresses", "ipv6_addresses"]

         realtime_query = f"INSERT INTO {realtime_table} ("
         # realtime_query = realtime_query + ", ".join(query_keys) + f") VALUES %s"

         update_querypart = ', '.join([f"{key} = CASE WHEN {realtime_table}.mac = EXCLUDED.mac THEN EXCLUDED.{key} ELSE {realtime_table}.{key} END" for key in query_keys])

         if payload_type == 'pipeline.client.join':
            query_keys.append("ipv4_addresses")
            update_querypart = update_querypart + ", ipv4_addresses = CASE WHEN device_realtime_clients.mac = EXCLUDED.mac AND array_length(EXCLUDED.ipv4_addresses, 1) > 0 THEN EXCLUDED.ipv4_addresses ELSE device_realtime_clients.ipv4_addresses END"
         
         realtime_query = realtime_query + ", ".join(query_keys) + f") VALUES %s"

         # update_querypart = ', '.join([f"{key} = CASE WHEN {realtime_table}.mac = EXCLUDED.mac THEN EXCLUDED.{key} ELSE {realtime_table}.{key} END {'' if key != 'ipv4_addresses' else 'pp'}" for key in query_keys])

         realtime_query = realtime_query + " ON CONFLICT (mac) DO UPDATE SET " + update_querypart

         for each_ue in inner_payload:
            ue_timestamp = datetime.fromtimestamp(each_ue.get("timestamp"),pytz.timezone("UTC"))

            if payload_type == "pipeline.client.join":
               realtime_query_value = (
                  each_ue.get("network_id"),
                  each_ue.get("org_id"),
                  each_ue.get("venue_id"),
                  each_ue.get("infra_id"),
                  # each_ue.get("venue_name"),
                  each_ue.get("device_serial"),
                  ue_timestamp,
                  each_ue.get("userdevice_status"),
                  each_ue.get("channel"),
                  each_ue.get("band"),
                  each_ue.get("rssi"),
                  each_ue.get("vendor"),
                  each_ue.get("mac"),
                  each_ue.get("ipv6_addresses"),
                  each_ue.get("ssid"),
                  each_ue.get("event_type"),
                  each_ue.get("connected_time"),
                  each_ue.get("ipv4_addresses")
               )
            elif payload_type == "pipeline.client.leave":
               realtime_query_value = (
                  each_ue.get("org_id"),
                  each_ue.get("venue_id"),
                  each_ue.get("infra_id"),
                  # each_ue.get("venue_name"),
                  each_ue.get("device_serial"),
                  ue_timestamp,
                  each_ue.get("userdevice_status"),
                  each_ue.get("mac"),
                  each_ue.get("event_type"),
                  each_ue.get("ipv4_addresses"),
                  each_ue.get("ipv6_addresses")

               )

            realtime_params.append(tuple(realtime_query_value),)
         # print("--- query", realtime_query)
         # print("params --- ", realtime_params)
         return [realtime_query, realtime_params]
      except KeyError as kErr:
         logger.error(f"KeyError: {kErr} in realtime UE query")
      except Exception as Err:
         logger.error(f"Error {Err} in realtime UE query")

   def validate_kafka_message(self, message):
      payload = message.get("payload")
      if not payload:
         raise CustomException("Payload JSON not found")
      if "serial" not in payload:
         raise CustomException("Device_serial not found")
      state = payload.get("state")
      if not state:
         raise CustomException("state JSON not found")
      if not "interfaces" in state:
         raise CustomException("Interfaces JSON not found")         
      unit = state.get("unit")
      if not unit:
         raise CustomException("Unit not found")
      if not "localtime" in unit:
         raise CustomException("Timestamp not found")
      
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

         webhook_queue_limit = self.redis_client.get_value(f"webhook_event_queue_{msp_id}")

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
         self.kafka_client.send_to_kafka(WEBHOOK_TOPIC, json.dumps(payload_to_send).encode('utf-8'), msp_id)

         self.redis_client.set_value_webhook(f"webhook_event_queue_{msp_id}", 1)

      except Exception as Err:
         logger.error(f"Error occurred while sending webhook payload: {Err}")

   def execute_alerts_transaction(self, alert_ack_query, alert_ack_params):
      try:
         with self.database_client.connection.cursor() as cursor:
            logger.debug(f"State: alert ack query: {cursor.mogrify(alert_ack_query, alert_ack_params)}")
            cursor.execute(alert_ack_query, alert_ack_params)
            updated_row = cursor.fetchall()

            logger.debug(f"State: Updated rows: {updated_row}")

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
         logger.debug("State: Transaction completed successfully.")
         return returned_rows

      except Exception as e:
         self.database_client.connection.rollback()
         logger.error(f"State: Transaction failed: {e}")

   # To parse the state payload and insert into database
   def process_payload(self, message):
      try:
         logger.info(f"State | Payload received")
         
         first_t = datetime.now()
         isSuccess = True
         self.validate_kafka_message(message)
         payload = message.get("payload",{})
         payload["serial"] = payload["serial"].lower()
         device_serial = payload.get('serial').lower()
         timestamp = datetime.fromtimestamp(payload.get('state').get('unit').get('localtime'),pytz.timezone("UTC"))
         state = payload.get("state",{}) 

         channel_json = self.get_channel_json(state)

         infra_metadata = self.infra_service.get_infra_metadata(device_serial)
         infra_cached_stats = self.redis_client.get_hash_all(str(device_serial) + "_stats")

         # network_traffic_query_parts = self.process_network_traffic(payload, infra_metadata, infra_cached_stats)
         # network_traffic_query = network_traffic_query_parts[0]
         # network_traffic_params = network_traffic_query_parts[1]
         
         stats_query_parts = self.process_stats(payload, infra_metadata, infra_cached_stats)
         stats_query = stats_query_parts[0]
         stats_params = stats_query_parts[1]
         
         port_statistics_parts = self.process_port_statistics(payload, infra_metadata)
         port_statistics_query = port_statistics_parts[0]
         port_statistics_params = port_statistics_parts[1]
         
         lldp_statistics_parts = self.process_lldp_peers(payload, infra_metadata)
         lldp_statistics_query = lldp_statistics_parts[0]
         lldp_statistics_params = lldp_statistics_parts[1]
         lldp_flush_query = lldp_statistics_parts[2]
         lldp_flush_params = lldp_statistics_parts[3]

         ssid_statistics_parts = self.process_ssid_statistics(payload, infra_metadata)
         ssid_statistics_query = ssid_statistics_parts[0]
         ssid_statistics_params = ssid_statistics_parts[1]

         infra_realtime_stats_parts = self.process_infra_realtime_stats(payload, infra_metadata)
         print("===================", infra_realtime_stats_parts)
         infra_realtime_stats_query = infra_realtime_stats_parts[0]
         infra_realtime_stats_params = infra_realtime_stats_parts[1]

         if stats_params is not None and len(stats_params) > 0:
            self.database_client.single_store_to_database(stats_query, stats_params)

         if port_statistics_params is not None and len(port_statistics_params) > 0:
            self.database_client.bulk_store_to_database(port_statistics_query, port_statistics_params)

         if lldp_statistics_params is not None and len(lldp_statistics_params) > 0:
            self.database_client.bulk_store_to_database(lldp_statistics_query, lldp_statistics_params)
            
         if lldp_flush_params is not None and len(lldp_flush_params) > 0:
            self.database_client.single_store_to_database(lldp_flush_query, lldp_flush_params)

         if ssid_statistics_params is not None and len(ssid_statistics_params) > 0:
            self.database_client.bulk_store_to_database(ssid_statistics_query, ssid_statistics_params)
         
         if infra_realtime_stats_params is not None and len(infra_realtime_stats_params) > 0:
            self.database_client.single_store_to_database(infra_realtime_stats_query, infra_realtime_stats_params)
         

         # connected_UEs_query_parts, disconnected_UEs_query_parts, associations_traffic, UEs_details, _connected_UEs_query_parts, _disconnected_UEs_query_parts, = self.process_UEs(payload, channel_json, infra_metadata, infra_cached_stats)
         # connected_UEs_query = connected_UEs_query_parts[0]
         # connected_UEs_params = connected_UEs_query_parts[1]
         # disconnected_UEs_query = disconnected_UEs_query_parts[0]
         # disconnected_UEs_params = disconnected_UEs_query_parts[1]
         # connected_devices_details = UEs_details[0]
         # disconnected_devices_details = UEs_details[1]

         # _connected_UEs_query = _connected_UEs_query_parts[0]
         # _connected_UEs_params = _connected_UEs_query_parts[1]
         # _disconnected_UEs_query = _disconnected_UEs_query_parts[0]
         # _disconnected_UEs_params = _disconnected_UEs_query_parts[1]

         # if network_traffic_params is not None and len(network_traffic_params) > 0:
            # logger.debug("Executing network traffic query")
            # print("network query is ", network_traffic_query)
            # print("network params is", network_traffic_params)
            # self.database_manager.bulk_store_to_database(network_traffic_query, network_traffic_params)

         # if stats_params is not None and len(stats_params) > 0:
         #    logger.debug("Executing infra stats query")
         #    # print("stats query is ", stats_query)
         #    # print("stats params is", stats_params)
         #    self.database_manager.single_store_to_database(stats_query, stats_params)
         
         # interface_query_parts = self.process_infra_traffic(payload, infra_metadata, infra_cached_stats, associations_traffic)
         # interface_query = interface_query_parts[0]
         # interface_params = interface_query_parts[1]

         # realtime_connected_query_parts = self.process_realtime_UEs(connected_devices_details, "pipeline.client.join")
         # realtime_connected_query = realtime_connected_query_parts[0]
         # realtime_connected_params = realtime_connected_query_parts[1]
         
         # realtime_disconnected_query_parts = self.process_realtime_UEs(disconnected_devices_details, "pipeline.client.leave")
         # realtime_disconnected_query = realtime_disconnected_query_parts[0]
         # realtime_disconnected_params = realtime_disconnected_query_parts[1]
         

         alert_raise_query_parts, alert_ack_query_parts, alert_ack_query_with_description_parts = self.process_alerts(payload, infra_metadata)
         alert_raise_query = alert_raise_query_parts[0]
         alert_raise_params = alert_raise_query_parts[1]
         alert_ack_query = alert_ack_query_parts[0]
         alert_ack_params = alert_ack_query_parts[1]
         alert_ack_query_with_description = alert_ack_query_with_description_parts[0]
         alert_ack_params_with_description = alert_ack_query_with_description_parts[1]
         
         temp_t = datetime.now()
         self.database_client.connection.commit()
         logger.debug(f"Difff --------------------------------------------------- {temp_t - first_t}")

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
            query_result = query_result[0] if query_result is not None and len(query_result) > 0 else []


         # infra_org_type_id = self.get_org_type_id(infra_metadata, device_serial)
         infra_org_type_id = self.infra_service.get_org_type_id(infra_metadata,device_serial)
         infra_status = self.infra_service.is_infra_enabled(infra_metadata, device_serial)         
         
         # infra_status = infra_metadata.get("enabled")
         # if infra_status is None:
         #    infra_status = self.get_enabled(device_serial)
         # infra_status = infra_status.lower()
         # infra_status = False if infra_status == "false" else True

         if alert_raise_params is not None and len(alert_raise_params) > 0 and infra_org_type_id != 4 and infra_status == True:
            logger.debug("Executing alert raise query")
            display_name = {}
            for i in range(len(alert_raise_params)):
               display_name[alert_raise_params[i][-5]] = alert_raise_params[i][-3]                 # Mapping display_name with alert_code in case multiple alarms
            print("This is alert raise query.....................", alert_raise_query)
            print("This is alert raise params.....................", alert_raise_params)

            inserted_rows = self.database_client.bulk_store_to_database(alert_raise_query, alert_raise_params)

            # print("line 1076..............", inserted_rows)
            if inserted_rows is not None:
               for inserted_row in inserted_rows:
                  if inserted_row:
                     # print("line 1080....................")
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
                     webhook_json_inner_payload["display_name"] = display_name[inserted_row[15]]
                     alert_code = inserted_row[15]
                     metadata = inserted_row[19]
                     description_generated = events_data_processor.generate_alerts_description(alert_code, metadata)
                     webhook_json_inner_payload["description"] = description_generated
                     webhook_json_inner_payload["severity"] = "minor" if inserted_row[14] == 0 else "major" if inserted_row[14] == 1 else "critical"
                     webhook_json_inner_payload["status"] = "active"
                     webhook_json["payload"] = webhook_json_inner_payload
                     # response = await events_data_processor.webhook_trigger(inserted_row[2], webhook_json)
                     self.send_webhook_payload(inserted_row[2], webhook_json)
         if alert_ack_params is not None and len(alert_ack_params) > 0:
            logger.debug("Executing alert ack query")
            for each_params in alert_ack_params:
               display_name = each_params[-1]
               # print("This is alert ack query.....................", alert_ack_query)
               # print("This is alert ack params.....................", each_params[:-1])
               # ack_result = self.database_client.single_store_to_database(alert_ack_query, each_params[:-1])
               ack_result = self.execute_alerts_transaction(alert_ack_query, each_params[:-1])
               # print("line 1111........", ack_result)
               if ack_result is not None and infra_org_type_id != 4 and infra_status == True:
                  for each_ack_result in ack_result:
                     if each_ack_result:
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
                        webhook_json_inner_payload["org"] = org_json
                        webhook_json_inner_payload["venue"] = venue_json
                        webhook_json_inner_payload["infra"] = infra_json
                        webhook_json_inner_payload["alarm_id"] = each_ack_result[9]
                        webhook_json_inner_payload["display_name"] = display_name
                        alert_code = each_ack_result[15]
                        metadata = each_ack_result[19]
                        description_generated = events_data_processor.generate_alerts_description(alert_code, metadata)
                        webhook_json_inner_payload["description"] = description_generated
                        webhook_json_inner_payload["severity"] = "minor" if each_ack_result[14] == 0 else "major" if each_ack_result[14] == 1 else "critical"
                        webhook_json_inner_payload["status"] = "inactive"
                        webhook_json["payload"] = webhook_json_inner_payload
                        # response = await events_data_processor.webhook_trigger(each_ack_result[2], webhook_json)
                        self.send_webhook_payload(each_ack_result[2], webhook_json)

         if alert_ack_params_with_description is not None and len(alert_ack_params_with_description) > 0:
            logger.debug("Executing alert ack query with description")
            for each_params in alert_ack_params_with_description:
               display_name = each_params[-1]
               # print("This is alert ack query with description.....................", alert_ack_query_with_description)
               # print("This is alert ack params with description.....................", each_params[:-1])
               # ack_result = self.database_client.single_store_to_database(alert_ack_query_with_description, each_params[:-1])
               ack_result = self.execute_alerts_transaction(alert_ack_query_with_description, each_params[:-1])
               # print("line 1144........", ack_result)
               if ack_result is not None and infra_org_type_id != 4 and infra_status == True:
                  for each_ack_result in ack_result:
                     if each_ack_result:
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
                        webhook_json_inner_payload["org"] = org_json
                        webhook_json_inner_payload["venue"] = venue_json
                        webhook_json_inner_payload["infra"] = infra_json
                        webhook_json_inner_payload["alarm_id"] = each_ack_result[9]
                        webhook_json_inner_payload["display_name"] = display_name
                        alert_code = each_ack_result[15]
                        metadata = each_ack_result[19]
                        description_generated = events_data_processor.generate_alerts_description(alert_code, metadata)
                        webhook_json_inner_payload["description"] = description_generated
                        webhook_json_inner_payload["severity"] = "minor" if each_ack_result[14] == 0 else "major" if each_ack_result[14] == 1 else "critical"
                        webhook_json_inner_payload["status"] = "inactive"
                        webhook_json["payload"] = webhook_json_inner_payload
                        # response = await events_data_processor.webhook_trigger(each_ack_result[2], webhook_json)
                        self.send_webhook_payload(each_ack_result[2], webhook_json)

         # if interface_params is not None and len(interface_params) > 0:
            # logger.debug("Executing interface query")
            # print("interface query is ", interface_query)
            # print("interface params is", interface_params)

            # self.database_manager.bulk_store_to_database(interface_query, interface_params)

         # if realtime_connected_params is not None and len(realtime_connected_params) > 0:
            # logger.debug("Executing realtime connected ue query")
            # self.database_manager.bulk_store_to_database(realtime_connected_query, realtime_connected_params)
         # if realtime_disconnected_params is not None and len(realtime_disconnected_params) > 0:
            # logger.debug("Executing realtime disconnected ue query")
            # self.database_manager.bulk_store_to_database(realtime_disconnected_query, realtime_disconnected_params)

         # if _connected_UEs_params is not None and len(_connected_UEs_params) > 0:
            # logger.debug("Executing history connected ue query")
            # self.database_manager.single_store_to_database(_connected_UEs_query, _connected_UEs_params)
         # if _disconnected_UEs_params is not None and len(_disconnected_UEs_params) > 0:
            # logger.debug("Executing history disconnected ue query")
            # self.database_manager.single_store_to_database(_disconnected_UEs_query, _disconnected_UEs_params)

         # if connected_UEs_params is not None and len(connected_UEs_params) > 0:
         #    logger.debug("Executing history connected ue query")
         #    self.database_manager.bulk_store_to_database(connected_UEs_query, connected_UEs_params)
         # if disconnected_UEs_params is not None and len(disconnected_UEs_params) > 0:
         #    logger.debug("Executing history disconnected ue query")
         #    self.database_manager.bulk_store_to_database(disconnected_UEs_query, disconnected_UEs_params)

         self.database_client.connection.commit()
         
         # if len(connected_devices_details) > 0:
         #    event_payload_connected = { 
         #       "system" : { 
         #          "id" : "" , 
         #          "host" : "" 
         #       } , 
         #       "payload" : {
         #          "payload":{}, 
         #          "serial":device_serial, 
         #          "timestamp":payload.get('state').get('unit').get('localtime'),
         #          "type": "pipeline.client.join", 
         #          "org_id": infra_metadata.get("org_id"), 
         #          "venue_id": infra_metadata.get("venue_id")
         #       }
         #    }
         #    event_payload_connected["payload"]["payload"] = connected_devices_details
         #    self.kafka_manager.send_to_kafka(KAFKA_AP_EVENTS_TOPIC, json.dumps(event_payload_connected).encode('utf-8'))

         # if len(disconnected_devices_details) > 0:
         #    event_payload_disconnected = { 
         #       "system" : { 
         #          "id" : "" , 
         #          "host" : "" 
         #       } , 
         #       "payload" : {
         #          "payload":{}, 
         #          "serial":device_serial, 
         #          "timestamp":payload.get('state').get('unit').get('localtime'),
         #          "type": "pipeline.client.leave", 
         #          "org_id": infra_metadata.get("org_id"), 
         #          "venue_id": infra_metadata.get("venue_id")
         #       }
         #    }
         #    event_payload_disconnected["payload"]["payload"] = disconnected_devices_details
         #    self.kafka_manager.send_to_kafka(KAFKA_AP_EVENTS_TOPIC, json.dumps(event_payload_disconnected).encode('utf-8'))

         logger.info(f"State | Device_serial {device_serial} | Payload_timestamp {timestamp} | Insert success")
         
         """
         # opensearch_document = self.generate_opensearch_document(infra_metadata, total_connected_ue, timestamp, device_serial)
         # logger.debug(f"State | Device_serial {device_serial} | Payload_timestamp {timestamp} | Opensearch Document {opensearch_document}")
         # self.opensearch_manager.send_document(opensearch_document, index_name)
         """         
         # self.kafka_manager.kafka_consumer.commit()
         second_t = datetime.now()
         logger.debug(f"Difff after db insert--------------------------------------------------- {second_t - first_t}")
         # print("=-------------------------", second_t)
      except CustomException as cusErr:
         logger.error(f"State | CustomError {cusErr}")
      except KeyError as kErr:
         logger.error(f"State | Device_serial {device_serial} | Payload_timestamp {timestamp} | KeyError {kErr}")
      except Exception as Err:
         logger.error(f"State | Device_serial {device_serial} | Payload_timestamp {timestamp} | Error {Err}")
      finally:
         return True

   def process_payload_cgw(self, message):
      state_payload = json.loads(message.get("payload","{}"))
      state_payload_params = {"payload":state_payload.get("params")}
      return state_payload_params