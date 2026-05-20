import os
import orjson
import json
import re
import pytz
from datetime import datetime
from typing import Any

from src.services import query_generator_service
from src.services.infrastructure_service import InfrastructureService
from src.services.webhooks_service import WebhooksService
from src.services.websocket_service import WebsocketService
from src.services.kafka_service import KafkaService
from src.services.redis_service import RedisService
from src.services.database_service import DatabaseService
from src.utils import datetime_utils
from src.utils.exceptions import CustomException
from src.utils.logger import LoggerService
from src.config.supported_events import alert_code_json

logger = LoggerService().get_logger(__name__, "/state/stateModule")
is_cgw_enabled = True if os.environ.get("CGW_MODE") is not None and os.environ.get("CGW_MODE").lower() == 'true' else False


class StateService(CustomException):
    def __init__(
        self,
        database_client: DatabaseService,
        redis_client: RedisService,
        kafka_client: KafkaService,
        infra_service: InfrastructureService,
        webhooks_service: WebhooksService,
        websocket_service: WebsocketService
    ):
        self.database_client = database_client
        self.redis_client = redis_client
        self.kafka_client = kafka_client
        self.infra_service = infra_service
        self.webhooks_service = webhooks_service
        self.websocket_service = websocket_service
        

    def get_num_radios(
        self, 
        state: dict
    ) -> int:
        return len(state.get("radios", []))

    def get_device_speed(
        self, 
        state: dict,
        infra_category: int
    ) -> int:
        """
        Extract device speed based on device type:
        - For APs (category 1): Get WAN port speed
        - For switches (category 2): Get uplink port speed
        """
        try:
            is_switch = infra_category and int(infra_category) == 2
            speed = None
            
            if is_switch:
                # For switches, get speed from uplink port
                uplink_interface = state.get("uplink_interface", "")
                if uplink_interface:
                    link_state_json = state.get("link-state", {})
                    speed = link_state_json.get("upstream", {}).get(uplink_interface, {}).get("speed")
            else:
                # For APs, get WAN port speed
                payload_wan = state.get("link-state", {}).get("upstream", {}).get("WAN", {})
                speed = payload_wan.get("speed")
                
            return int(speed) if speed is not None else None    
        except (ValueError, TypeError) as e:
            logger.debug(f"Error extracting device speed: {e}")
            return None
        except Exception as e:
            logger.error(f"Unexpected error extracting device speed: {e}")
            return None
        
        return None

    def get_num_interfaces(
        self, 
        state: dict
    ) -> int:
        return len(state.get("interfaces", []))

    def get_num_ssids(
        self, 
        state: dict
    ) -> int:
        num_ssids = 0
        for each_interface in state.get("interfaces", []):
            num_ssids += len(each_interface.get("ssids", []))
        return num_ssids

    def get_num_wireless_clients(
        self, 
        state: dict
    ) -> int:
        num_wireless_connected_clients = 0
        for each_interface in state.get("interfaces", []):
            each_ssid = each_interface.get("ssids", [])
            for each_ssid in each_ssid:
                num_wireless_connected_clients += len(each_ssid.get("associations", []))
        return num_wireless_connected_clients

    def get_infra_private_ip(
        self, 
        state: dict, 
        infra_metadata: dict
    ) -> str:
        if infra_metadata.get("infra_category") is not None and int(infra_metadata.get("infra_category")) == 1:
            ipv4_array = state.get("interfaces",[{}])[0].get("ipv4",{}).get("addresses",[])
        elif infra_metadata.get("infra_category") is not None and int(infra_metadata.get("infra_category")) == 2:
            ipv4_array = []
            for each_interface in state.get("interfaces",[]):
                location = each_interface.get("location") or ""
                if location.lower() == "/svi/1":
                    ipv4_array = each_interface.get("ipv4",{}).get("addresses",[])
                    break
        else:
            ipv4_array = []
        return ipv4_array[0].split("/")[0] if len(ipv4_array) > 0  else ""
    
    def get_delta_uptime(
        self, 
        uptime: int, 
        last_cached_uptime: int
    ) -> int:
        if int(last_cached_uptime) <= int(uptime):
            uptime_delta_value = int(uptime) - int(last_cached_uptime)
        else:
            uptime_delta_value = uptime
        return uptime_delta_value
    
    def get_radios_details(
        self, 
        state: dict
    ) -> tuple:
        radios = state.get("radios",[])
        null_radio_json = {
            "channel":None,
            "channel_width": None,
            "tx_power": None
        }
        
        radios_details = {}
        if radios and len(radios) > 0:
            for each_radio in radios:
                each_radio_band = each_radio.get("band",['No band'])[0]
                each_radio_channel = each_radio.get("channel")
                each_radio_channel_width = each_radio.get("channel_width")
                each_radio_tx_power = each_radio.get("tx_power")
                radios_details[each_radio_band.lower()] = json.dumps({"channel": each_radio_channel, "channel_width": each_radio_channel_width, "tx_power": each_radio_tx_power})
        return radios_details, null_radio_json


    def send_reboot_event(
        self, 
        infra_metadata: dict,
        device_serial: str,
        payload_epoch: int = None,
    ):
        logger.debug("Fetching last reboot reason from Redis")
        reboot_reason = self.redis_client.get_hash(device_serial + "_stats", "reboot_reason")
        if not reboot_reason:
            logger.debug("No reboot reason found in Redis. Fetching last reboot reason from database")
            reboot_reason_query = f"""
                SELECT 
                    last_reboot_reason
                FROM public.\"Infrastructure\"
                WHERE mac_address = %s AND 
                is_active = %s
            """
            reboot_reason_params = (device_serial, True,)
            query_result = self.database_client.get_database_data(reboot_reason_query, reboot_reason_params)
            reboot_reason = query_result[0][0] if query_result and len(query_result) > 0 and query_result[0][0] is not None else "Unknown"
            self.redis_client.set_hash(device_serial + "_stats", "reboot_reason", reboot_reason)
        logger.debug(f"Reboot reason: {reboot_reason}")
        # logger.debug("Fetching last reboot reason from Infrastructure table")
        # reboot_reason_query = f"""
        #     SELECT 
        #         last_reboot_reason 
        #     FROM public.\"Infrastructure\"
        #     WHERE mac_address = %s AND 
        #     is_active = %s
        # """
        # reboot_reason_params = (device_serial, True,)
        # query_result = self.database_client.get_database_data(reboot_reason_query, reboot_reason_params)
        # reboot_reason = query_result[0][0] if query_result and len(query_result) > 0 and query_result[0][0] is not None else "Unknown"

        if not is_cgw_enabled:
            reboot_payload_to_send = {
                "system": {},
                "payload": {
                    "payload": {
                        "site_id": infra_metadata.get("site_venue_id"),
                        "infra_category_name": 'Switch' if infra_metadata.get("infra_category") is not None and int(infra_metadata.get("infra_category")) == 2 else 'AP',
                        "reason": reboot_reason
                    },
                    "serial": device_serial,
                    "timestamp": payload_epoch,
                    "type": "pipeline.unit.boot-up"
                }
            }
            self.kafka_client.send_to_kafka("device_event_queue", json.dumps(reboot_payload_to_send).encode('utf-8'), device_serial)
        else:
            reboot_payload_to_send = {
                "type": "infrastructure_realtime_event_message",
                "event_type": "pipeline.unit.boot-up",
                "timestamp": payload_epoch,
                "payload": json.dumps({
                    "method": "event",
                    "params": {
                        "serial": device_serial,
                        "data": {
                            "event": [
                                str(payload_epoch), 
                                { 
                                    "type": "pipeline.unit.boot-up", 
                                    "payload": {
                                        "site_id": infra_metadata.get("site_venue_id"),
                                        "infra_category_name": 'Switch' if infra_metadata.get("infra_category") is not None and int(infra_metadata.get("infra_category")) == 2 else 'AP',
                                        "reason": reboot_reason
                                        }, 
                                    "cloud-header": {}, 
                                    "timestamp": payload_epoch
                                }
                            ]
                        }
                    }
                })
            }
            self.kafka_client.send_to_kafka("infra_realtime", json.dumps(reboot_payload_to_send).encode('utf-8'), device_serial)

    def _extract_peer_data(self, peer: dict, is_switch: bool) -> dict:
        """Extract and format peer data based on device type."""
        modified_peer = {}
        
        system_name = (peer.get("lldp-remote-port-info", {}).get("lldp-remote-sys-name") or peer.get("name")) if is_switch else peer.get("name")
        if system_name:
            modified_peer["system_name"] = system_name
        
        system_description = (peer.get("lldp-remote-port-info", {}).get("lldp-remote-sys-descr") or peer.get("description")) if is_switch else peer.get("description")
        if system_description:
            modified_peer["system_description"] = system_description
        
        chassis_id = peer.get("mac")
        if chassis_id:
            modified_peer["chassis_id"] = chassis_id
        
        if is_switch:
            mgmt_ip = peer.get("lldp-remote-port-info", {}).get("lldp-remote-port-mgmt-address") or peer.get("management_ips")
            mgmt_ip = mgmt_ip if isinstance(mgmt_ip, list) else [mgmt_ip]
        else:
            mgmt_ip = peer.get("management_ips") if isinstance(peer.get("management_ips"), list) else [peer.get("management_ips")]
        
        if mgmt_ip:
            modified_peer["management_ips"] = mgmt_ip
        
        port_id_description = (peer.get("lldp-remote-port-info", {}).get("lldp-remote-port-id") or peer.get("port")) if is_switch else peer.get("port", {}).get("descr")
        if port_id_description:
            modified_peer["port_id_description"] = port_id_description
        
        return modified_peer

    def create_modified_lldp_peers_json(self, lldp_peers_json: dict, is_switch: bool) -> dict:
        """Create modified LLDP peers JSON for switch or AP."""
        if not lldp_peers_json:
            return {}
            
        try:
            modified_lldp_peers_json = {}
            
            for direction, interfaces in lldp_peers_json.items():
                modified_direction = {}
                
                for interface_name, interface_data in interfaces.items():
                    modified_interface_data = []
                    
                    for peer in interface_data:
                        modified_peer = self._extract_peer_data(peer, is_switch)
                        if modified_peer:
                            modified_interface_data.append(modified_peer)
                    
                    if modified_interface_data:
                        modified_direction[interface_name] = modified_interface_data
                
                modified_lldp_peers_json[direction] = modified_direction
            
            return modified_lldp_peers_json
            
        except Exception as e:
            device_type = "switch" if is_switch else "ap"
            logger.error(f"State | create_{device_type}_modified_lldp_peers_json | Error: {e}")
            return {}

    def extract_device_mapping_from_lldp(self, lldp_peers_json: dict, infra_mac_address: str, timestamp, uplink_interface: str = None, infra_category: int = None) -> list:
        """Extract device mapping data from LLDP peers for insertion into device_mapping table.
        
        Args:
            lldp_peers_json: LLDP peers data from state message
            infra_mac_address: MAC address of the infrastructure device
            timestamp: Timestamp from the state message
            uplink_interface: Uplink interface name for switches (if applicable)
            infra_category: Infrastructure category (1=AP, 2=Switch)
            
        Returns:
            List of tuples containing device mapping data for database insertion
        """
        device_mappings = []
        
        if not lldp_peers_json or not infra_mac_address:
            return device_mappings
            
        try:
            # Determine uplink port based on device type
            is_switch = infra_category and int(infra_category) == 2
            uplink_port = None
            
            if is_switch and uplink_interface:
                # For switches, use the provided uplink_interface
                uplink_port = uplink_interface.lower()
            elif not is_switch:
                # For APs, WAN port is the uplink port
                uplink_port = "wan"
                
            # Process all directions (upstream, downstream, etc.)
            for _, interfaces in lldp_peers_json.items():
                # Process all interfaces for each direction
                for interface_name, interface_data in interfaces.items():
                    # Process all peers connected to each interface
                    for peer in interface_data:
                        device_mac = peer.get("mac")
                        
                        if device_mac:
                            # Normalize MAC address: lowercase and remove colons
                            device_mac = device_mac.lower().replace(':', '')
                            interface_name = interface_name.lower()
                            
                            # Determine if this is an uplink port
                            is_uplink_port = uplink_port is not None and interface_name == uplink_port
                            
                            # Create device mapping entry
                            device_mapping = (
                                device_mac,          # device_mac
                                infra_mac_address,   # connected_to_mac  
                                interface_name,      # port
                                timestamp,           # timestamp from state message
                                is_uplink_port       # is_uplink_port
                            )
                            device_mappings.append(device_mapping)
                            
        except Exception as e:
            logger.error(f"State | extract_device_mapping_from_lldp | Error extracting device mappings: {e}")
            
        return device_mappings
    
    def convert_load_to_float_list(self, load: list) -> list:
        """Convert load values to float."""
        try:
            return [float(value) for value in load]
        except (ValueError, TypeError) as e:
            logger.error(f"Error converting load values to float: {e}")
            return []
    
    def is_alarm_disabled(self, infra_id: int, org_id: int, alert_code: str) -> bool:
        """Check if a specific alarm type is disabled for the given infrastructure and organization."""
        try:
            alarm_config_query = """
                SELECT disabled_alarms 
                FROM alarm_config 
                WHERE infra_id = %s AND org_id = %s
            """
            alarm_config_params = [infra_id, org_id]
            
            query_result = self.database_client.get_database_data(alarm_config_query, alarm_config_params)
            
            if query_result and len(query_result) > 0 and query_result[0][0] is not None:
                disabled_alarms = query_result[0][0]
                return alert_code in disabled_alarms
            
            return False  # If no config found, alarm is enabled by default
            
        except Exception as e:
            logger.error(f"Error checking alarm configuration for infra_id {infra_id}, org_id {org_id}: {e}")
            return False  # If error occurs, alarm is enabled by default

    # Function to parse state json from payload
    def process_infra_stats(
        self, 
        payload: dict, 
        infra_metadata: dict, 
        infra_cached_stats: dict
    ) -> tuple:
        try:
            state = payload.get('state')
            device_serial = payload.get('serial').lower()
            
            logger.debug(f"State | device: {device_serial} | processing infra stats")
            stats_history_table_name = "infra_stats_history"
            stats_realtime_table_name = "infra_stats_realtime"
            payload_epoch = payload.get('state').get('unit').get('localtime')
            timestamp = datetime_utils.epoch_to_utc(payload.get('state').get('unit').get('localtime'))
            device_serial = payload.get('serial').lower()
            radios = state.get("radios",[])

            link_state_json = state.get("link-state",{})
            lldp_peers_json = state.get("lldp-peers",{})         
                     
            org_id = infra_metadata.get("org_id")
            venue_id = infra_metadata.get("venue_id")
            infra_id = infra_metadata.get("infra_id")
            infra_category = infra_metadata.get("infra_category")

            is_switch = infra_category and int(infra_category) == 2
            modified_lldp_peers_json = self.create_modified_lldp_peers_json(lldp_peers_json, is_switch)
            
            # Extract device mapping data from LLDP peers
            uplink_interface = state.get("uplink_interface", "") if is_switch else None
            device_mapping_data = self.extract_device_mapping_from_lldp(lldp_peers_json, device_serial, timestamp, uplink_interface, infra_category)
            device_mapping_query = None
            device_mapping_params = None
            
            if device_mapping_data:
                device_mapping_query = """
                    INSERT INTO device_mapping (device_mac, connected_to_mac, port, timestamp, is_uplink_port) 
                    VALUES %s
                    ON CONFLICT (device_mac, connected_to_mac, port)
                    DO UPDATE SET timestamp = EXCLUDED.timestamp, is_uplink_port = EXCLUDED.is_uplink_port
                """
                device_mapping_params = device_mapping_data

            # infrastructure history status
            load = state.get("unit",{}).get("load",[])
            load = self.convert_load_to_float_list(load)
            memory = json.dumps(state.get("unit",{}).get("memory",{}))
            uptime = state.get("unit", {}).get("uptime",0)
            cpu_load = self.convert_load_to_float_list(state.get("unit",{}).get("cpu_load",[]))
            temperature = self.convert_load_to_float_list(state.get("unit",{}).get("temperature",[]))
            
            num_radios = self.get_num_radios(state)
            num_interfaces = self.get_num_interfaces(state)
            num_ssids = self.get_num_ssids(state)
            num_wireless_clients = self.get_num_wireless_clients(state)
            ipv4_address = self.get_infra_private_ip(state, infra_metadata)
            uptime_delta = self.get_delta_uptime(uptime, infra_cached_stats.get("uptime", "0"))
            
            # Extract device speed (WAN for APs, uplink for switches)
            speed = self.get_device_speed(state, infra_category)
            
            stats_history_query_keys = ["timestamp", "org_id", "venue_id", "infra_id", "infra_category", "device_serial", "private_ip", "load", "memory", "uptime", "uptime_delta", "cpu_load", "temperature", "num_radios", "num_interfaces", "num_ssids", "num_wireless_connected_clients"]

            stats_history_query_params = {
                "timestamp": timestamp,
                "org_id": org_id,
                "venue_id": venue_id,
                "infra_id": infra_id,
                "infra_category": infra_category,
                "device_serial": device_serial,
                "private_ip": ipv4_address,
                "load": load,
                "memory": memory,
                "uptime": uptime,
                "uptime_delta": uptime_delta,
                "cpu_load": cpu_load,
                "temperature": temperature,
                "num_radios": num_radios,
                "num_interfaces": num_interfaces,
                "num_ssids": num_ssids,
                "num_wireless_connected_clients": num_wireless_clients,
            }
            
            stats_history_query, stats_history_params = query_generator_service.generate_insert_query(stats_history_table_name, stats_history_query_keys, stats_history_query_params)
            
            # infrastructure realtime status
            # for direction in link_state_json:
            #     interfaces = link_state_json.get(direction, {})
            #     for interface_name, interface_data in list(interfaces.items()):
            #         interface_data.pop('counters', None)
            #         interface_data.pop('delta_counters', None)
            


            stats_realtime_query = f"""
                INSERT INTO {stats_realtime_table_name} (
                    timestamp,
                    org_id,
                    venue_id,
                    infra_id,
                    infra_category,
                    device_serial,
                    temperature,
                    link_state_json,
                    lldp_peers_json,
                    modified_lldp_peers_json,
                    speed
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (org_id, venue_id, device_serial)
                DO UPDATE SET
                    infra_id             = EXCLUDED.infra_id,
                    infra_category       = EXCLUDED.infra_category,
                    timestamp            = EXCLUDED.timestamp,
                    temperature          = EXCLUDED.temperature,
                    link_state_json      = EXCLUDED.link_state_json,
                    lldp_peers_json      = EXCLUDED.lldp_peers_json,
                    modified_lldp_peers_json = EXCLUDED.modified_lldp_peers_json,
                    speed                = EXCLUDED.speed
            """

            stats_realtime_params = [
                timestamp,
                org_id,
                venue_id,
                infra_id,
                infra_category,
                device_serial,
                temperature[0] if temperature and len(temperature) > 0 else None,
                json.dumps(link_state_json),
                json.dumps(state.get("lldp-peers", {})),
                json.dumps(modified_lldp_peers_json),
                speed
            ]

            # # Check if record exists
            # check_query = f"""
            #     SELECT 1 
            #     FROM infra_stats_realtime
            #     WHERE device_serial = %s AND 
            #         org_id = %s AND 
            #         venue_id = %s  
            #     """
            # check_params = [device_serial, org_id, venue_id]
            # result = self.database_client.get_database_data(check_query, check_params)
            
            # if result and len(result) > 0:
            #     stats_realtime_query = f"""
            #         UPDATE {stats_realtime_table_name}
            #         SET org_id = %s,
            #             venue_id= %s,
            #             infra_id = %s,
            #             infra_category = %s,
            #             timestamp = %s,
            #             temperature = %s,
            #             link_state_json = %s,
            #             lldp_peers_json = %s,
            #             modified_lldp_peers_json = %s
            #         WHERE device_serial = %s AND 
            #             org_id = %s AND 
            #             venue_id = %s
            #     """
            #     stats_realtime_params = [
            #         org_id,
            #         venue_id,
            #         infra_id,
            #         infra_category,
            #         timestamp,
            #         temperature[0] if temperature and len(temperature) > 0 else None,
            #         json.dumps(link_state_json),
            #         json.dumps(state.get("lldp-peers", {})),
            #         json.dumps(modified_lldp_peers_json),
            #         device_serial,
            #         org_id,
            #         venue_id
            #     ]
            # else:
            #     stats_realtime_query_keys = ["timestamp", "org_id", "venue_id", "infra_id", "infra_category", "device_serial", "temperature", "link_state_json", "lldp_peers_json", "modified_lldp_peers_json"]
            #     stats_realtime_query_params = {
            #         "timestamp": timestamp,
            #         "org_id": org_id,
            #         "venue_id": venue_id,
            #         "infra_id": infra_id,
            #         "infra_category": infra_category,
            #         "device_serial": device_serial,
            #         "temperature": temperature[0] if temperature and len(temperature) > 0 else None,
            #         "link_state_json": json.dumps(link_state_json),
            #         "lldp_peers_json": json.dumps(state.get("lldp-peers", {})),
            #         "modified_lldp_peers_json": json.dumps(modified_lldp_peers_json)
            #     }
                
            #     stats_realtime_query, stats_realtime_params = query_generator_service.generate_insert_query(stats_realtime_table_name, stats_realtime_query_keys, stats_realtime_query_params)
            
            # Update infrastructure table
            stats_cache = {
                "uptime": uptime,
                "memory": memory,
                "load": json.dumps(load),
                "cpu_load": json.dumps(cpu_load),
                "radios": json.dumps(radios),
                "ipv4": ipv4_address
            }
            
            self.redis_client.set_multivalue_hash(str(device_serial) + "_stats", stats_cache)
            radios_details_json, null_radio_json = self.get_radios_details(state)
            ipv4_address = None if len(ipv4_address) == 0 else ipv4_address

            update_infrastructure_query = f"""
                UPDATE public.\"Infrastructure\" 
                SET private_ip = %s, 
                    radio_2g = radio_2g || %s, 
                    radio_5g = radio_5g || %s, 
                    radio_6g = radio_6g || %s, 
                    uptime_reported = %s 
                WHERE mac_address = %s AND 
                    is_active = true
            """
            
            update_infrastructure_params = (
                ipv4_address, 
                radios_details_json.get('2g',json.dumps(null_radio_json)), 
                radios_details_json.get("5g",json.dumps(null_radio_json)), 
                radios_details_json.get("6g",json.dumps(null_radio_json)), 
                uptime, 
                device_serial
            ) 

            is_uptime_reset = True if int(uptime) < int(infra_cached_stats.get("uptime", "0")) else False
            if is_uptime_reset:
                logger.info(f"Device_serial {device_serial} | Payload_timestamp {timestamp} | Uptime has been reset from {infra_cached_stats.get('uptime', '0')} to {uptime}")
                self.send_reboot_event(infra_metadata, device_serial, payload_epoch)
            
            return [stats_history_query, stats_history_params, stats_realtime_query, stats_realtime_params, update_infrastructure_query, update_infrastructure_params, device_mapping_query, device_mapping_params]    
        except KeyError as kErr:
            logger.error(f"State | Device_serial {device_serial} | Payload_timestamp {timestamp} | process_infra_stats | keyError {kErr}")
        except Exception as Err:
            logger.error(f"State | Device_serial {device_serial} | Payload_timestamp {timestamp} | process_infra_stats | Error {Err}")

    def process_infra_ssid_stats(
        self, 
        payload: dict, 
        infra_metadata: dict
    ) -> tuple:
        try:
            state = payload.get('state')
            mac_address = payload.get('serial').lower()
            timestamp = datetime_utils.epoch_to_utc(payload.get('state').get('unit').get('localtime'))

            logger.debug(f"State | device: {mac_address} | processing SSID stats")
            infra_ssid_history_table_name = "infra_ssid_stats_history"
            interfaces = state['interfaces']
            org_id = infra_metadata.get("org_id")
            venue_id = infra_metadata.get("venue_id")
            infra_id = infra_metadata.get("infra_id")
            infra_category = infra_metadata.get("infra_category")

            if infra_category and int(infra_category) == 2:
                logger.debug("Infrastructure currently being processed is not an AP. Aborting the process.")
                return [None, None]

            ssid_history_query_keys = ["org_id", "venue_id", "infra_id", "mac_address", "timestamp", "ssid", "bssid", "band", "cloud_id", "delta_tx", "delta_rx", "tx_dropped", "tx_error", "tx_packets", "tx_failed", "tx_retries", "rx_dropped", "rx_error", "rx_packets", "collisions"]

            ssid_history_query = f"INSERT INTO {infra_ssid_history_table_name} ("
            ssid_history_query = ssid_history_query + ", ".join(ssid_history_query_keys) + f") VALUES %s"
            ssid_history_params = []
            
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
                    )
                    ssid_history_params.append(tuple(ssid_query_value),)
            return [ssid_history_query, ssid_history_params]
        except KeyError as kErr:
            logger.error(f"State | Device_serial {mac_address} | Payload_timestamp {timestamp} | process_infra_ssid_stats | keyError {kErr}")
        except Exception as Err:
            logger.error(f"State | Device_serial {mac_address} | Payload_timestamp {timestamp} | process_infra_ssid_stats | Error {Err}")

    def process_switch_port_statistics(
        self, 
        payload: dict, 
        infra_metadata: dict,
        infra_cached_stats: dict
    ) -> tuple:
        try:
            state = payload.get('state')
            mac_address = payload.get('serial').lower()
            timestamp = datetime_utils.epoch_to_utc(payload.get('state').get('unit').get('localtime'))            
            uplink_interface = payload.get("state", {}).get("uplink_interface", "")

            logger.debug(f"State | device: {mac_address} | processing switch port stats")

            switch_port_history_table_name = "switch_port_stats_history"
            switch_port_realtime_table_name = "switch_port_stats_realtime"
            org_id = infra_metadata.get("org_id")
            venue_id = infra_metadata.get("venue_id")
            infra_id = infra_metadata.get("infra_id")
            infra_category = infra_metadata.get("infra_category")
            if infra_category and int(infra_category) == 1:
                logger.debug(f"State | device: {mac_address} | skipping switch port stats — not a switch")
                return [None, None, None, None, None, None]
            
            infra_cached_statistics = self.redis_client.get_hash_all(str(mac_address) + "_port_statistics")

            port_history_query_keys = ["org_id", "venue_id", "infra_id", "mac_address", "timestamp", "port", "poe", "tx_bytes", "rx_bytes", "delta_tx", "delta_rx", "tx_dropped", "tx_error", "tx_packets", "rx_dropped", "rx_error", "rx_packets", "collisions", "delta_tx_packets", "delta_rx_packets", "loop_detection_json", "is_uplink_port"]
            
            port_history_query = f"INSERT INTO {switch_port_history_table_name} ("
            port_history_query = port_history_query + ", ".join(port_history_query_keys) + f") VALUES %s"
            port_history_params = []
            store_to_cache = {}

            delta_tx = 0
            delta_rx = 0
            link_state_json = state.get("link-state",{}).get("upstream",{})
            lldp_peers_json = state.get("lldp-peers", {}).get("upstream", {})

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
                    port_history_params.append(tuple(port_query_value),)
            if len(store_to_cache) > 0: 
                self.redis_client.set_multivalue_hash(str(mac_address) + "_port_statistics", store_to_cache)


            port_realtime_query_keys = ["device_mac", "switch_mac", "timestamp", "port", "out_power", "out_current", "speed"]

            port_realtime_query = f"INSERT INTO {switch_port_realtime_table_name} ("
            port_realtime_query = port_realtime_query + ", ".join(port_realtime_query_keys) + f") VALUES %s"
            
            port_realtime_params = []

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
                        port_realtime_params.append(tuple(lldp_peer_query_value),)
            delete_last_port_status_query = f"""delete from {switch_port_realtime_table_name} where timestamp < %s and switch_mac = %s"""
            delete_last_port_status_params = (timestamp, mac_address)
            
            return [port_history_query, port_history_params, port_realtime_query, port_realtime_params, delete_last_port_status_query, delete_last_port_status_params]
        except KeyError as kErr:
            logger.error(f"Interfaces | Device_serial {mac_address} | Payload_timestamp {timestamp} | InterfaceJson | keyError {kErr}")
        except Exception as Err:
            logger.error(f"Interfaces | Device_serial {mac_address} | Payload_timestamp {timestamp} | InterfaceJson | Error {Err}")

    def process_ap_port_statistics(
        self, 
        payload: dict, 
        infra_metadata: dict
    ) -> tuple:
        try:
            state = payload.get('state')
            mac_address = payload.get('serial').lower()
            timestamp = datetime_utils.epoch_to_utc(payload.get('state').get('unit').get('localtime'))            

            logger.debug(f"State | device: {mac_address} | processing AP port stats")

            ap_port_history_table_name = "ap_port_stats_history"
            org_id = infra_metadata.get("org_id")
            venue_id = infra_metadata.get("venue_id")
            infra_id = infra_metadata.get("infra_id")
            infra_category = infra_metadata.get("infra_category")
            if infra_category and int(infra_category) != 1:
                logger.debug("Infrastructure currently being processed is not an AP. Aborting the process.")
                return [None, None]

            link_state_json = state.get("link-state", {})
            ports = link_state_json.get("downstream", {})
            wan_port = link_state_json.get("upstream", {})

            if wan_port and len(wan_port) > 0:
                for each_wan_port in wan_port:
                    ports[each_wan_port] = wan_port[each_wan_port]

            port_history_query_keys = ["org_id", "venue_id", "infra_id", "mac_address", "timestamp", "port", "delta_tx", "tx_dropped", "tx_error", "delta_tx_packets", "delta_rx", "rx_dropped", "rx_error", "delta_rx_packets", "collisions"]
            
            port_history_query = f"INSERT INTO {ap_port_history_table_name} ("
            port_history_query = port_history_query + ", ".join(port_history_query_keys) + f") VALUES %s"
            port_history_params = []

            for each_port in ports:
                delta_tx_dropped = ports.get(each_port, {}).get("delta_counters", {}).get("tx_dropped", 0)
                delta_tx_error = ports.get(each_port, {}).get("delta_counters", {}).get("tx_errors", 0)
                delta_tx_bytes = ports.get(each_port, {}).get("delta_counters", {}).get("tx_bytes", 0)
                delta_tx_packets = ports.get(each_port, {}).get("delta_counters", {}).get("tx_packets", 0)
                delta_rx_dropped = ports.get(each_port, {}).get("delta_counters", {}).get("rx_dropped", 0)
                delta_rx_error = ports.get(each_port, {}).get("delta_counters", {}).get("rx_errors", 0)
                delta_rx_bytes = ports.get(each_port, {}).get("delta_counters", {}).get("rx_bytes", 0)
                delta_rx_packets = ports.get(each_port, {}).get("delta_counters", {}).get("rx_packets", 0)
                collisions = ports.get(each_port, {}).get("delta_counters", {}).get("collisions", 0)
                port_query_value = (
                    org_id,
                    venue_id,
                    infra_id,
                    mac_address,
                    timestamp,
                    each_port.lower(),
                    delta_tx_bytes,
                    delta_tx_dropped,
                    delta_tx_error,
                    delta_tx_packets,
                    delta_rx_bytes,
                    delta_rx_dropped,
                    delta_rx_error,
                    delta_rx_packets,
                    collisions
                )
                port_history_params.append(tuple(port_query_value),)

            return port_history_query, port_history_params
        except KeyError as kErr:
            logger.error(f"process_ap_port_statistics | Device_serial {mac_address} | Payload_timestamp {timestamp} | keyError {kErr}")
        except Exception as Err:
            logger.error(f"process_ap_port_statistics | Device_serial {mac_address} | Payload_timestamp {timestamp} | Error {Err}")

    def process_alerts(
        self, 
        payload: dict, 
        infra_metadata: dict,
        venue_metadata: dict
    ) -> tuple:
        try:
            device_serial = payload.get('serial', '').lower()
            logger.debug(f"State | device: {device_serial} | processing alerts")

            # Early validation and exit
            if not infra_metadata.get("infra_id"):
                logger.warning("No infra id found. Aborting alert check")
                return [None, None], [None, None], [None, None]

            state = payload.get('state')
            device_serial = payload.get("serial").lower()

            venue_state = venue_metadata.get('state')
            
            if not venue_state or int(venue_state) != 4:
                logger.warning(f"State alerts | Device {device_serial} is not in live venue {infra_metadata.get('venue_id')}. Aborting alert processing.")
                return [None, None], [None, None], [None, None]
            
            payload_timestamp = datetime_utils.epoch_to_utc(payload.get('state').get('unit').get('localtime'))
            
            # Initialize result containers
            alert_raise_params = []
            alert_ack_params = []
            alert_ack_params_with_description = []
            
            # Common constants
            alerts_table = "alerts"
            alert_keys = ["org_id", "venue_id", "alert_type", "affected_entities", "description", "created_at", "updated_at", "alert_impact", "alert_code", "infra_id", "display_name", "metadata_payload", "alert_status"]
            alert_raise_query = f"INSERT INTO {alerts_table} ({', '.join(alert_keys)}) VALUES %s returning *"
            alert_ack_query = f"UPDATE {alerts_table} set alert_status = %s, updated_at = %s, is_active = %s where infra_id = %s and alert_type = %s and alert_code = %s and is_active = %s returning *"
            alert_ack_query_with_description = f"UPDATE {alerts_table} set alert_status = %s, updated_at = %s, is_active = %s where infra_id = %s and alert_type = %s and alert_code = %s and metadata_payload = %s and is_active = %s returning *"
            
            # Extract common metadata once
            org_id = infra_metadata.get("org_id")
            venue_id = infra_metadata.get("venue_id")
            infra_id = infra_metadata.get("infra_id")
            infra_name = infra_metadata.get("infra_name")
            infra_category = infra_metadata.get("infra_category")
            infra_type = 'switch' if infra_category and int(infra_category) == 2 else 'AP'
            infra_category_name = 'Switch' if infra_category and int(infra_category) == 2 else 'AP'
            infra_type_id = infra_metadata.get("infra_type_id")
            
            # Pre-build common affected_entities to avoid repetition
            affected_entities = [{
                "infra_id": infra_id,
                "infra_name": infra_name,
                "infra_category": infra_type.lower()
            }]
            affected_entities_json = json.dumps(affected_entities)
            
            # Parse payload data once
            unit_data = state.get("unit", {})
            payload_load = unit_data.get("cpu_load", [])
            payload_memory = unit_data.get("memory", {})
            load_per = payload_load[0] if payload_load else None
            payload_temperature = unit_data.get("temperature")[0] if unit_data.get("temperature") else None
            
            # Calculate memory percentage with error handling
            memory_total = payload_memory.get("total", 0)
            memory_free = payload_memory.get("free", 0)
            used_mem_per = 0
            if memory_total and memory_total > 0:
                used_mem_per = int(int(memory_total) - int(memory_free)) * 100 / int(memory_total)

            # Extract speed once
            payload_wan = state.get("link-state", {}).get("upstream", {}).get("WAN", {})
            speed = int(payload_wan.get("speed")) if payload_wan.get("speed") is not None else None

            # Batch Redis calls for alarm history
            redis_keys_to_check = [
                ("CPU_alarms", infra_id),
                ("Memory_alarms", infra_id), 
                ("Speed_alarms", infra_id)
            ]
            
            # Get alarm history states in batch (if Redis supports pipeline)
            is_cpu_alarm_history = self.redis_client.is_set_member("CPU_alarms", infra_id)
            is_memory_alarm_history = self.redis_client.is_set_member("Memory_alarms", infra_id)
            is_speed_alarm_history = self.redis_client.is_set_member("Speed_alarms", infra_id)
            is_temperature_throttling_alarm_history = self.redis_client.is_set_member("Temperature_throttling_alarms", infra_id)
            is_temperature_danger_alarm_history = self.redis_client.is_set_member("Temperature_danger_alarms", infra_id)
            is_timestamp_drift_alarm_history = self.redis_client.is_set_member("Timestamp_drift_alarms", infra_id)

            infra_temp_threshold = self.redis_client.get_hash_all(f"hw:{infra_type_id}:metadata")

            # Helper function to create alert parameters
            def create_alert_params(alert_code, display_name, alert_impact, metadata=None):
                return [
                    org_id, venue_id, "alarm", affected_entities_json, None,
                    payload_timestamp, payload_timestamp, alert_impact, alert_code,
                    infra_id, display_name, json.dumps(metadata or {}), 'open'
                ]

            def create_ack_params(alert_code, display_name, metadata=None):
                if metadata:
                    return ['acknowledge', payload_timestamp, False, infra_id, 'alarm', alert_code, json.dumps(metadata), True, display_name]
                else:
                    return ['acknowledge', payload_timestamp, False, infra_id, 'alarm', alert_code, True, display_name]

            # DNS Health Check Processing
            healthcheck_data = state.get("healthcheck")
            if healthcheck_data:
                up0v0_data = healthcheck_data.get("data", {}).get("interfaces", {}).get("up0v0", {})
                healthcheck_hosts = []
                if up0v0_data.get("dns") == False:
                    warnings = up0v0_data.get("warning", [])
                    healthcheck_hosts = [warning.split(" ")[1] for warning in warnings if len(warning.split(" ")) > 1]
                    
                hosts_in_redis = self.redis_client.get_set_members(device_serial + "_dns_unreachable")
                hosts_to_acknowledge = [host for host in hosts_in_redis if host not in healthcheck_hosts]
                
                # Process new DNS unreachable alerts
                for host in healthcheck_hosts:
                    if not self.redis_client.is_set_member(device_serial + "_dns_unreachable", host):
                        logger.debug(f"Raising dns unreachable alarm for host {host}")
                        metadata = {"ip_address": host}
                        alert_params = create_alert_params("alr_8", 'DNS server is unreachable', 1, metadata)
                        alert_raise_params.append(tuple(alert_params))
                        self.redis_client.add_set(device_serial + "_dns_unreachable", host)
                        self.websocket_service.push_notification_payload(device_serial, infra_metadata, {
                            "alert_code": "alr_8", "alert_impact": 1, "timestamp": payload_timestamp, "ip_address": host
                        })
                
                # Acknowledge resolved DNS alerts
                for host in hosts_to_acknowledge:
                    if self.redis_client.is_set_member(device_serial + "_dns_unreachable", host):
                        logger.debug(f"ACK for dns unreachable alarm for host {host}")
                        metadata = {"ip_address": host}
                        ack_params = create_ack_params("alr_8", 'DNS unreachable', metadata)
                        alert_ack_params_with_description.append(tuple(ack_params))
                        self.redis_client.delete_set(device_serial + "_dns_unreachable", host)

            # Temperature Alert Processing (threshold: 75%)
            if payload_temperature is not None:
                logger.debug(f"State | device: {device_serial} | alert check | temp: {payload_temperature} | threshold: {infra_temp_threshold}")
                if infra_temp_threshold is not None:
                    minimum_threshold = int(infra_temp_threshold.get("minimumThreshold")) if infra_temp_threshold.get("minimumThreshold") is not None else None
                    throttling_threshold = int(infra_temp_threshold.get("throttlingThreshold")) if infra_temp_threshold.get("throttlingThreshold") is not None else None
                    danger_threshold = int(infra_temp_threshold.get("dangerThreshold")) if infra_temp_threshold.get("dangerThreshold") is not None else None

                    # Determine temperature status
                    is_danger_condition = False
                    is_throttling_condition = False
                    high_temperature_alert_display_name = f"High temperature reported by {infra_type}"
                    low_temperature_alert_display_name = f"Low temperature reported by {infra_type}"
                    throttle_temp_alert_display_name = f"Throttle temperature reported by {infra_type}"

                    # Check danger conditions: temp > danger_threshold OR temp < minimum_threshold
                    if danger_threshold is not None and payload_temperature > danger_threshold:
                        is_danger_condition = True
                        display_name = high_temperature_alert_display_name
                        description = f"The temperature of {infra_type} has exceeded the danger threshold"
                    elif minimum_threshold is not None and payload_temperature < minimum_threshold:
                        is_danger_condition = True
                        display_name = low_temperature_alert_display_name
                        description = f"The temperature of {infra_type} has fallen below minimum threshold"

                    # Check throttling condition: temp > throttling_threshold AND (no danger_threshold OR temp <= danger_threshold)
                    if (throttling_threshold is not None and payload_temperature > throttling_threshold):
                        if danger_threshold is None:
                            is_throttling_condition = True
                            display_name = throttle_temp_alert_display_name
                            description = f"The temperature of {infra_type} has exceeded the throttling threshold"
                        elif payload_temperature <= danger_threshold:
                            is_throttling_condition = True
                            display_name = throttle_temp_alert_display_name
                            description = f"The temperature of {infra_type} has exceeded the throttling threshold"

                    # RAISE ALARMS LOGIC
                    # 1. If danger condition exists, raise danger alarm (priority over throttling)
                    if is_danger_condition and not is_temperature_danger_alarm_history:
                        logger.debug(f"Raising Temperature danger alarm. Current Temperature: {payload_temperature}")
                        metadata = {"infra_category_name": infra_category_name, "infra_name": infra_name, "infra_id": infra_id, "current_temperature": payload_temperature, "minimum_threshold_temperature": minimum_threshold, "throttling_threshold_temperature": throttling_threshold, "danger_threshold_temperature": danger_threshold, "description": description}
                        alert_params = create_alert_params("alr_13", display_name, 2, metadata)
                        alert_raise_params.append(tuple(alert_params))
                        self.redis_client.add_set("Temperature_danger_alarms", infra_id)
                        self.websocket_service.push_notification_payload(device_serial, infra_metadata, {
                            "alert_code": "alr_13", "alert_impact": 2, "timestamp": payload_timestamp
                        })
                    
                    # 2. If throttling condition exists and no danger alarm active, raise throttling alarm
                    elif is_throttling_condition and not is_temperature_throttling_alarm_history and not is_temperature_danger_alarm_history:
                        logger.debug(f"Raising Temperature throttling alarm. Current Temperature: {payload_temperature}")
                        metadata = {"infra_category_name": infra_category_name, "infra_name": infra_name, "infra_id": infra_id, "current_temperature": payload_temperature, "minimum_threshold_temperature": minimum_threshold, "throttling_threshold_temperature": throttling_threshold, "danger_threshold_temperature": danger_threshold}
                        alert_params = create_alert_params("alr_12", display_name, 1, metadata)
                        alert_raise_params.append(tuple(alert_params))
                        self.redis_client.add_set("Temperature_throttling_alarms", infra_id)
                        self.websocket_service.push_notification_payload(device_serial, infra_metadata, {
                            "alert_code": "alr_12", "alert_impact": 1, "timestamp": payload_timestamp
                        })
                    
                    # 3. Special case: temp comes from danger to throttling range - raise throttling and clear danger
                    elif is_throttling_condition and is_temperature_danger_alarm_history and not is_temperature_throttling_alarm_history:
                        # Clear danger alarm first
                        logger.debug(f"ACK for Temperature danger alarm (moving to throttling range). Current Temperature: {payload_temperature}")
                        ack_params = create_ack_params("alr_13", display_name)
                        alert_ack_params.append(tuple(ack_params))
                        self.redis_client.delete_set("Temperature_danger_alarms", infra_id)
                        
                        # Raise throttling alarm
                        logger.debug(f"Raising Temperature throttling alarm. Current Temperature: {payload_temperature}")
                        metadata = {"infra_category_name": infra_category_name, "infra_name": infra_name, "infra_id": infra_id, "current_temperature": payload_temperature, "minimum_threshold_temperature": minimum_threshold, "throttling_threshold_temperature": throttling_threshold, "danger_threshold_temperature": danger_threshold}
                        alert_params = create_alert_params("alr_12", display_name, 1, metadata)
                        alert_raise_params.append(tuple(alert_params))
                        self.redis_client.add_set("Temperature_throttling_alarms", infra_id)
                        self.websocket_service.push_notification_payload(device_serial, infra_metadata, {
                            "alert_code": "alr_12", "alert_impact": 1, "timestamp": payload_timestamp
                        })
                    
                    # ACK ALARMS LOGIC
                    # 4. Clear danger alarm if condition is resolved
                    if not is_danger_condition and is_temperature_danger_alarm_history:
                        logger.debug(f"ACK for Temperature danger alarm. Current Temperature: {payload_temperature}")
                        display_name = high_temperature_alert_display_name if payload_temperature > danger_threshold else low_temperature_alert_display_name
                        ack_params = create_ack_params("alr_13", display_name)
                        alert_ack_params.append(tuple(ack_params))
                        self.redis_client.delete_set("Temperature_danger_alarms", infra_id)
                    
                    # 5. Clear throttling alarm if condition is resolved (and no danger condition)
                    if not is_throttling_condition and is_temperature_throttling_alarm_history and not is_danger_condition:
                        logger.debug(f"ACK for Temperature throttling alarm. Current Temperature: {payload_temperature}")
                        display_name = throttle_temp_alert_display_name
                        ack_params = create_ack_params("alr_12", display_name)
                        alert_ack_params.append(tuple(ack_params))
                        self.redis_client.delete_set("Temperature_throttling_alarms", infra_id)
                    
                    # if throttling_threshold is not None and payload_temperature > throttling_threshold and not is_temperature_throttling_alarm_history:
                    #     logger.debug(f"Raising Temperature throttling alarm. Current Temperature: {payload_temperature}")
                    #     metadata = {"infra_category_name": infra_category_name, "infra_name": infra_name, "infra_id": infra_id}
                    #     alert_params = create_alert_params("alr_12", 'Temperature throttling by AP', 1, metadata)
                    #     alert_raise_params.append(tuple(alert_params))
                    #     self.redis_client.add_set("Temperature_throttling_alarms", infra_id)
                    #     self.websocket_service.push_notification_payload(device_serial, infra_metadata, {
                    #         "alert_code": "alr_12", "alert_impact": 1, "timestamp": payload_timestamp
                    #     })
                    # if danger_threshold is not None and payload_temperature > danger_threshold and not is_temperature_danger_alarm_history:
                    #     logger.debug(f"Raising Temperature danger alarm. Current Temperature: {payload_temperature}")
                    #     metadata = {"infra_category_name": infra_category_name, "infra_name": infra_name, "infra_id": infra_id}
                    #     alert_params = create_alert_params("alr_13", 'Temperature danger by AP', 1, metadata)
                    #     alert_raise_params.append(tuple(alert_params))
                    #     self.redis_client.add_set("Temperature_danger_alarms", infra_id)
                    #     self.websocket_service.push_notification_payload(device_serial, infra_metadata, {
                    #         "alert_code": "alr_13", "alert_impact": 2, "timestamp": payload_timestamp
                    #     })
                    # if throttling_threshold is not None and payload_temperature < throttling_threshold and is_temperature_throttling_alarm_history:
                    #     logger.debug(f"ACK for Temperature throttling alarm. Current Temperature: {payload_temperature}")
                    #     ack_params = create_ack_params("alr_12", "Temperature throttling by AP")
                    #     alert_ack_params.append(tuple(ack_params))
                    #     self.redis_client.delete_set("Temperature_throttling_alarms", infra_id)
                    # if danger_threshold is not None and payload_temperature < danger_threshold and payload_temperature > throttling_threshold and is_temperature_danger_alarm_history:
                    #     logger.debug(f"ACK for Temperature danger alarm. Current Temperature: {payload_temperature}")
                    #     ack_params = create_ack_params("alr_13", "Temperature danger by AP")
                    #     alert_ack_params.append(tuple(ack_params))
                    #     self.redis_client.delete_set("Temperature_danger_alarms", infra_id)
                    # if minimum_threshold is not None and payload_temperature < minimum_threshold:
                    #     if is_temperature_danger_alarm_history:
                    #         logger.debug(f"ACK for Temperature danger alarm. Current Temperature: {payload_temperature}")
                    #         ack_params = create_ack_params("alr_13", "Temperature danger by AP")
                    #         alert_ack_params.append(tuple(ack_params))
                    #         self.redis_client.delete_set("Temperature_danger_alarms", infra_id)
                    #     if is_temperature_throttling_alarm_history:
                    #         logger.debug(f"ACK for Temperature throttling alarm. Current Temperature: {payload_temperature}")
                    #         ack_params = create_ack_params("alr_12", "Temperature throttling by AP")
                    #         alert_ack_params.append(tuple(ack_params))
                    #         self.redis_client.delete_set("Temperature_throttling_alarms", infra_id)

            # Memory Alert Processing (threshold: 75%)
            if used_mem_per > 75:
                if not is_memory_alarm_history:
                    logger.debug(f"Raising High Memory usage alarm. Current Memory usage: {used_mem_per}")
                    metadata = {"infra_category_name": infra_category_name, "infra_name": infra_name, "infra_id": infra_id}
                    alert_params = create_alert_params("alr_3", f'High Memory usage by {infra_category_name}', 1, metadata)
                    alert_raise_params.append(tuple(alert_params))
                    self.redis_client.add_set("Memory_alarms", infra_id)
                    self.websocket_service.push_notification_payload(device_serial, infra_metadata, {
                        "alert_code": "alr_3", "alert_impact": 1, "timestamp": payload_timestamp
                    })
            elif is_memory_alarm_history and used_mem_per <= 75:
                logger.debug(f"ACK for High Memory usage alarm. Current Memory usage: {used_mem_per}")
                ack_params = create_ack_params("alr_3", f'High Memory usage by {infra_category_name}')
                alert_ack_params.append(tuple(ack_params))
                self.redis_client.delete_set("Memory_alarms", infra_id)

            # CPU Alert Processing (threshold: 75%)
            if load_per is not None and load_per > 75:
                if not is_cpu_alarm_history:
                    logger.debug(f"Raising High CPU usage alarm. Current CPU usage: {load_per}")
                    metadata = {"infra_category_name": infra_category_name, "infra_name": infra_name, "infra_id": infra_id}
                    alert_params = create_alert_params("alr_2", f'High CPU usage by {infra_category_name}', 1, metadata)
                    alert_raise_params.append(tuple(alert_params))
                    self.redis_client.add_set("CPU_alarms", infra_id)
                    self.websocket_service.push_notification_payload(device_serial, infra_metadata, {
                        "alert_code": "alr_2", "alert_impact": 1, "timestamp": payload_timestamp
                    })
            elif load_per is not None and is_cpu_alarm_history and load_per <= 75:
                logger.debug(f"ACK for High CPU usage alarm. Current CPU usage: {load_per}")
                ack_params = create_ack_params("alr_2", f'High CPU usage by {infra_category_name}')
                alert_ack_params.append(tuple(ack_params))
                self.redis_client.delete_set("CPU_alarms", infra_id)

            # Speed Alert Processing (threshold: 1000)
            # Check if speed alarm is disabled before processing
            is_speed_alarm_disabled = self.is_alarm_disabled(infra_id, org_id, "alr_4")
            logger.debug(f"State | device: {device_serial} | alert check | speed: {speed} | infra_id: {infra_id} | alarm_disabled: {is_speed_alarm_disabled}")
            
            if speed is not None and speed < 1000 and not is_speed_alarm_disabled:
                if not is_speed_alarm_history:
                    logger.debug(f"Raising alarm for degraded uplink speed. Current Uplink speed: {speed}")
                    metadata = {"infra_category_name": infra_category_name, "infra_name": infra_name, "infra_id": infra_id, "port_speed": speed}
                    alert_params = create_alert_params("alr_4", 'Uplink negotiated less than 1 Gbps', 1, metadata)
                    alert_raise_params.append(tuple(alert_params))
                    self.redis_client.add_set("Speed_alarms", infra_id)
                    self.websocket_service.push_notification_payload(device_serial, infra_metadata, {
                        "alert_code": "alr_4", "alert_impact": 1, "timestamp": payload_timestamp
                    })
            elif speed is not None and is_speed_alarm_history and speed >= 1000:
                logger.debug(f"ACK for degraded uplink speed. Current Uplink speed: {speed}")
                ack_params = create_ack_params("alr_4", 'Uplink negotiated less than 1 Gbps')
                alert_ack_params.append(tuple(ack_params))
                self.redis_client.delete_set("Speed_alarms", infra_id)

            # AAA Stats Processing
            payload_aaa_stats = state.get("aaa-stats", [])
            if payload_aaa_stats:
                aaa_no_response_threshold = 0
                aaa_rtt_avg_threshold = 250
                
                for aaa_stat in payload_aaa_stats:
                    aaa_server = aaa_stat.get("aaa_server")
                    aaa_port = aaa_stat.get("aaa_port")
                    aaa_no_response = aaa_stat.get("aaa_no_response", 0)
                    aaa_rtt_avg = aaa_stat.get("aaa_rtt_avg", 0)
                    
                    if not aaa_server or aaa_port is None or aaa_server.startswith("https://"):
                        continue
                        
                    # Create Redis keys once
                    no_response_key = f"{aaa_server}_{aaa_port}_aaa-no-response"
                    rtt_avg_key = f"{aaa_server}_{aaa_port}_aaa-rtt-avg"
                    stats_hash_key = f"{device_serial}_stats"
                    
                    is_active_aaa_no_response = self.redis_client.get_hash(stats_hash_key, no_response_key)
                    is_active_aaa_rtt_avg = self.redis_client.get_hash(stats_hash_key, rtt_avg_key)

                    # AAA No Response Alert
                    if aaa_no_response > aaa_no_response_threshold:
                        if not is_active_aaa_no_response:
                            logger.debug(f"Raising alarm for aaa server didn't respond. Current clients with aaa no response: {aaa_no_response}")
                            metadata = {"aaa_server": aaa_server, "aaa_port": aaa_port}
                            alert_params = create_alert_params("alr_6", 'AAA server not responding', 1, metadata)
                            alert_raise_params.append(tuple(alert_params))
                            self.redis_client.set_hash(stats_hash_key, no_response_key, 1)
                            self.websocket_service.push_notification_payload(device_serial, infra_metadata, {
                                "alert_code": "alr_6", "alert_impact": 1, "timestamp": payload_timestamp, "aaa_server": aaa_server
                            })
                    elif is_active_aaa_no_response and aaa_no_response == 0:
                        logger.debug(f"ACK for aaa server didn't respond. Current clients with aaa no response: {aaa_no_response}")
                        metadata = {"aaa_server": aaa_server, "aaa_port": aaa_port}
                        ack_params = create_ack_params("alr_6", 'AAA server not responding', metadata)
                        alert_ack_params_with_description.append(tuple(ack_params))
                        self.redis_client.del_sub_hash(stats_hash_key, no_response_key)

                    # AAA RTT Average Alert
                    if aaa_rtt_avg > aaa_rtt_avg_threshold:
                        if not is_active_aaa_rtt_avg:
                            logger.debug(f"Raising alarm for high avg aaa server rtt. Current avg aaa server rtt: {aaa_rtt_avg}")
                            metadata = {"aaa_server": aaa_server, "aaa_port": aaa_port}
                            alert_params = create_alert_params("alr_7", 'AAA server slow response', 0, metadata)
                            alert_raise_params.append(tuple(alert_params))
                            self.redis_client.set_hash(stats_hash_key, rtt_avg_key, 1)
                            self.websocket_service.push_notification_payload(device_serial, infra_metadata, {
                                "alert_code": "alr_7", "alert_impact": 0, "timestamp": payload_timestamp, "aaa_server": aaa_server
                            })
                    elif is_active_aaa_rtt_avg and aaa_rtt_avg <= aaa_rtt_avg_threshold:
                        logger.debug(f"ACK for high avg aaa server rtt. Current avg aaa server rtt: {aaa_rtt_avg}")
                        metadata = {"aaa_server": aaa_server, "aaa_port": aaa_port}
                        ack_params = create_ack_params("alr_7", 'AAA server slow response', metadata)
                        alert_ack_params_with_description.append(tuple(ack_params))
                        self.redis_client.del_sub_hash(stats_hash_key, rtt_avg_key)

            # Payload Timestamp Drift Alert (raise > 3 days, clear < 2 days)
            if payload_timestamp is not None:
                drift_seconds = abs((datetime.now(pytz.UTC) - payload_timestamp).total_seconds())
                drift_days = drift_seconds / 86400
                if drift_days > 3 and not is_timestamp_drift_alarm_history:
                    logger.debug(f"Raising clock not synced alarm. Drift: {drift_days:.2f} days")
                    metadata = {
                        "infra_category_name": infra_category_name,
                        "infra_name": infra_name,
                        "infra_id": infra_id,
                        "drift_days": round(drift_days, 2),
                        "payload_timestamp": str(payload_timestamp),
                    }
                    alert_params = create_alert_params("alr_16", "Clock not synced", 1, metadata)
                    alert_raise_params.append(tuple(alert_params))
                    self.redis_client.add_set("Timestamp_drift_alarms", infra_id)
                elif drift_days < 2 and is_timestamp_drift_alarm_history:
                    logger.debug(f"ACK for clock not synced alarm. Drift: {drift_days:.2f} days")
                    ack_params = create_ack_params("alr_16", "Clock not synced")
                    alert_ack_params.append(tuple(ack_params))
                    self.redis_client.delete_set("Timestamp_drift_alarms", infra_id)

            return [alert_raise_query, alert_raise_params], [alert_ack_query, alert_ack_params], [alert_ack_query_with_description, alert_ack_params_with_description]
            
        except KeyError as kErr:
            logger.error(f"State alerts | Payload_timestamp {payload_timestamp} | KeyError {kErr}")
            return [None, None], [None, None], [None, None]
        except Exception as Err:
            logger.error(f"State Alerts | Payload_timestamp {payload_timestamp} | Error {Err}")
            return [None, None], [None, None], [None, None]

    def process_alert_raise_batch(
        self, 
        alert_raise_query: str, 
        alert_raise_params: list, 
        infra_context: dict, 
        query_result: dict
    ) -> None:
        """Process alert raise operations in batch."""
        if not alert_raise_params or not self._should_process_alerts(infra_context):
            return
            
        logger.debug("Executing alert raise query")
        
        # Create display_name mapping for batch processing
        display_name_map = {params[-5]: params[-3] for params in alert_raise_params}
        
        try:
            inserted_rows = self.database_client.bulk_store_to_database(alert_raise_query, alert_raise_params)
            self.database_client.connection.commit()
            if inserted_rows:
                self._process_alert_webhooks(inserted_rows, query_result, display_name_map, "active")
        except Exception as e:
            logger.error(f"Failed to process alert raise batch: {e}")

    def process_alert_ack_batch(
        self, 
        alert_ack_query: str, 
        alert_ack_params: list, 
        infra_context: dict, 
        query_result: dict, 
        with_description: bool = False
    ) -> None:
        """Process alert acknowledgment operations in batch."""
        if not alert_ack_params or not self._should_process_alerts(infra_context):
            return
            
        logger.debug(f"Executing alert ack query {'with description' if with_description else ''}")
        
        for params in alert_ack_params:
            display_name = params[-1]
            query_params = params[:-1]
            
            try:
                ack_result = self._execute_alerts_transaction(alert_ack_query, query_params)
                if ack_result:
                    self._process_alert_webhooks(ack_result, query_result, display_name, "inactive")
            except Exception as e:
                logger.error(f"Failed to process alert ack: {e}")

    def _should_process_alerts(
        self, infra_context: dict
    ) -> bool:
        """Check if alerts should be processed based on infrastructure context."""
        return (infra_context and infra_context.get('is_infra_enabled') and infra_context.get('infra_org_type_id') != 4)
      
    def _get_severity_string(
        self, 
        impact_level: int
    ) -> str:
        """Convert impact level to severity string."""
        severity_mapping = {0: "minor", 1: "major", 2: "critical"}
        return severity_mapping.get(impact_level, "unknown")

    def _generate_alerts_description(
        self, 
        alert_code: str, 
        metadata: dict
    ) -> str:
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
                            logger.warning("No org found")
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
            if alert_code == "alr_13":
                description_template = metadata.get("description", "")
            else:
                description_template = alert_code_json.get(alert_code, {}).get("description", "")

            if metadata.get("network_names") is not None:
                metadata["networks"] = ", ".join(metadata["network_names"])

            for key, value in metadata.items():
                placeholder = f"<{key}>"
                description_template = description_template.replace(placeholder, str(value))

            return description_template
    
    def _process_alert_webhooks(
        self, 
        alert_rows: list, 
        query_result: dict, 
        display_name_map: dict, 
        status: str = "active"
    ) -> None:
        """Process webhook notifications for alerts with batch processing."""
        if not alert_rows or not query_result:
            return
        
        for alert_row in alert_rows:
            if alert_row:
                display_name = display_name_map.get(alert_row[15], "Unknown") if isinstance(display_name_map, dict) else display_name_map
                # webhook_json = self._create_webhook_payload(alert_row, query_result, display_name, status)
                webhook_json = self._build_webhook_payload_structure(
                    "alarm",
                    str(alert_row[6] if status == "active" else alert_row[7]),
                    org_id=query_result[6],
                    org_name=query_result[7],
                    venue_id=query_result[4],
                    venue_name=query_result[5],
                    infra_id=query_result[0],
                    infra_name=query_result[3],
                    infra_category=query_result[2],
                    infra_mac=query_result[1],
                    infra_model=query_result[8],
                    alarm_id=alert_row[9],
                    display_name=display_name,
                    description=self._generate_alerts_description(alert_row[15], alert_row[19]),
                    severity=self._get_severity_string(alert_row[14]),
                    status=status,
                )
                if webhook_json:
                    try:
                        self.webhooks_service.send_webhook_payload(alert_row[2], webhook_json)
                    except Exception as e:
                        logger.error(f"Failed to send webhook for alert {alert_row[15]}: {e}")      

    def _build_webhook_payload_structure(
        self, 
        webhook_type: str, 
        timestamp: str, 
        **kwargs: Any
    ) -> dict:
        """Build standardized webhook payload structure."""
        webhook_json = {"type": webhook_type, "timestamp": timestamp, "payload": {}}

        # Define known structure fields to avoid adding them to payload root
        structure_fields = {
            "org_id",
            "org_name",
            "venue_id",
            "venue_name",
            "infra_id",
            "infra_name",
            "infra_category",
            "infra_mac",
            "infra_model",
        }

        # Add org data if org_id is provided
        if kwargs.get("org_id") is not None:
            org_data = {"id": kwargs.get("org_id")}
            if kwargs.get("org_name") is not None:
                org_data["name"] = kwargs.get("org_name")
            webhook_json["payload"]["org"] = org_data

        # Add venue data if venue_id is provided
        if kwargs.get("venue_id") is not None:
            venue_data = {"id": kwargs.get("venue_id")}
            if kwargs.get("venue_name") is not None:
                venue_data["name"] = kwargs.get("venue_name")
            webhook_json["payload"]["venue"] = venue_data

        # Add infra data if infra_id is provided
        if kwargs.get("infra_id") is not None:
            infra_data = {"id": kwargs.get("infra_id")}

            if kwargs.get("infra_name") is not None:
                infra_data["name"] = kwargs.get("infra_name")

            if kwargs.get("infra_category") is not None:
                infra_type = "ap" if kwargs.get("infra_category") == 1 else "switch"
                infra_data["type"] = infra_type

            if kwargs.get("infra_mac") is not None:
                infra_data["mac"] = kwargs.get("infra_mac")

            if kwargs.get("infra_model") is not None:
                infra_data["model"] = kwargs.get("infra_model")

            webhook_json["payload"]["infra"] = infra_data

        # Add all other fields dynamically to the payload root
        for key, value in kwargs.items():
            if key not in structure_fields and value is not None:
                webhook_json["payload"][key] = value

        return webhook_json

    def _execute_alerts_transaction(
        self, 
        alert_ack_query: str, 
        alert_ack_params: list
    ) -> list:
        try:
            with self.database_client.connection.cursor() as cursor:
                # logger.debug(f"alert ack query: {cursor.mogrify(alert_ack_query, alert_ack_params)}")
                logger.debug(f"Executing alert ack query: {alert_ack_query} with params: {alert_ack_params}")
                cursor.execute(alert_ack_query, alert_ack_params)
                updated_row = cursor.fetchall()

                logger.debug(f"Updated rows: {updated_row}")

                if not updated_row:
                    raise Exception("No rows updated. Check the query and parameters.")

                columns = [
                    "ingestion_timestamp",
                    "id",
                    "org_id",
                    "venue_id",
                    "alert_type",
                    "description",
                    "created_at",
                    "updated_at",
                    "alert_status",
                    "alert_id",
                    "auth0_id",
                    "affected_entities",
                    "affected_venues",
                    "affected_infras",
                    "alert_impact",
                    "alert_code",
                    "infra_id",
                    "display_name",
                    "is_active",
                    "metadata_payload",
                ]

                column_indices = {
                    desc[0]: idx for idx, desc in enumerate(cursor.description)
                }
                insert_query = f"""INSERT INTO closed_alerts ({", ".join(columns)}) VALUES ({", ".join(["%s"] * len(columns))}) on conflict (id) do update set is_active = excluded.is_active"""

                for row in updated_row:
                    insert_params = tuple(json.dumps(row[column_indices[col]]) if isinstance(row[column_indices[col]], (dict, list)) and col not in ["affected_venues", "affected_infras"] else row[column_indices[col]] for col in columns)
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
