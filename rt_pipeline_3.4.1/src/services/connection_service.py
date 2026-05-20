import json
from typing import Dict, Any, Tuple, List
from datetime import datetime

from src.services.venue_service import VenueService
from src.services.webhooks_service import WebhooksService
from src.services.websocket_service import WebsocketService
from src.utils import datetime_utils
from src.utils.logger import LoggerService
logger = LoggerService().get_logger(__name__, "/connection/connectionModule")
from src.services.kafka_service import KafkaService
from src.services.redis_service import RedisService
from src.services.database_service import DatabaseService
from src.services.infrastructure_service import InfrastructureService
from src.services import query_generator_service
from src.consumers.kafka.notification import NotificationDataProcessor
from src.utils.exceptions import CustomException
from src.config.kafka_config import INFRA_PAYLOAD_CATEGORY, INFRA_PAYLOAD_TOPIC, KAFKA_AP_EVENTS_TOPIC


class PayloadValidator:
    """Handles validation of different types of payloads"""
    
    REQUIRED_FIELDS = {
        'base_controller': {
            'payload': 'Payload JSON not found in controller message'
        },
        'ping_controller': {
            'serialNumber': 'Serial number missing in ping message',
            'timestamp': 'Timestamp missing in ping message'
        },
        'disconnection_controller': {
            'serialNumber': 'Serial number missing in disconnection message',
            'timestamp': 'Timestamp missing in disconnection message'
        },
        'capabilities_controller': {
            'serial': 'Serial number missing in capabilities message',
            'timestamp': 'Timestamp missing in capabilities message'
        },
        'base_cgw': {
            'type': 'Message type missing in CGW message',
            'infra_group_infra': 'Infrastructure group info missing in CGW message',
            'timestamp': 'Timestamp missing in CGW message'
        },
        'disconnection_cgw': {
            'device_serial': 'Device serial missing in CGW disconnection message',
            'timestamp': 'Timestamp missing in CGW disconnection message'
        },
        'capabilities_cgw': {
            'device_serial': 'Device serial missing in CGW capabilities message', 
            'timestamp': 'Timestamp missing in CGW capabilities message'
        }
    }

    FIELD_NAME_MAPPING = {
        'infra_group_infra': 'device_serial',
        'serialNumber': 'device_serial', 
        'serial': 'device_serial',
        'type': 'payload_type'
    }
    
    @staticmethod
    def validate_payload(
        payload: Dict[str, Any],
        payload_type: str,
    ) -> None:
        required_fields = PayloadValidator.REQUIRED_FIELDS[payload_type]
        for field, error_message in required_fields.items():
            if not payload.get(field):
                raise CustomException(f"{error_message}")


class ConnectionService:
    def __init__(
        self,
        database_client: DatabaseService, 
        redis_client: RedisService, 
        kafka_client: KafkaService, 
        infra_service: InfrastructureService,
        webhooks_service: WebhooksService,
        websocket_service: WebsocketService,
        venue_service: VenueService
    ) -> None:
        self.database_client = database_client
        self.redis_client = redis_client
        self.kafka_client = kafka_client
        self.infra_service = infra_service
        self.webhooks_service = webhooks_service
        self.websocket_service = websocket_service
        self.venue_service = venue_service

        self.notification_data_processor = NotificationDataProcessor(
            self.database_client,
            self.redis_client,
            self.kafka_client,
            self.infra_service,
            self.webhooks_service,
            self.websocket_service,
            self.venue_service
        )


    def _normalize_dhcp_vsi(
        self,
        dhcp_payload: Dict[str, Any],
    ) -> Dict[str, Any]:
        dhcp_value = dhcp_payload.get("value")
        if dhcp_value is not None and dhcp_value.startswith(("0x", "0X")):
            dhcp_value = dhcp_value[2:]
            dhcp_payload["value"] = dhcp_value
        return dhcp_payload


    def _normalize_public_ip(
        self,
        ip_string: str,
    ) -> str:
        try:
            if ip_string is None:
                return ""

            ip_parts = ip_string.split("@")
            ip_with_port = ip_parts[1] if len(ip_parts) > 1 else ""
            ip_with_port_parts = ip_with_port.split(":")
            public_ip = ip_with_port_parts[0] if len(ip_with_port_parts) > 1 else ""
            return public_ip
        except Exception as err:
            logger.error(f"Unable to parse the public IP: {err}")
            return ""


    def _store_bssids(
        self,
        wifi_mac_addresses: List[Dict[str, Any]],
        infra_metadata: Dict[str, Any],
    ) -> None:
        bssid_query = f"""INSERT INTO infra_bssid_mapping (org_id, venue_id, infra_id, mac_address, bssids_2g, bssids_5g, bssids_6g)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (mac_address) 
                DO UPDATE SET 
                   org_id = excluded.org_id,
                   venue_id = excluded.venue_id,
                   infra_id = excluded.infra_id,
                   bssids_2g = excluded.bssids_2g,
                   bssids_5g = excluded.bssids_5g,
                   bssids_6g = excluded.bssids_6g
             """

        band_mapping = {
            "2G": [],
            "5G": [],
            "6G": []
        }
        for i in wifi_mac_addresses:
            band = i.get("band", [])[0][0]
            bssids = i.get("bssids", [])
            if band in band_mapping:
                band_mapping[band] = bssids
        
        bssid_params = (infra_metadata.get("org_id"), infra_metadata.get("venue_id"), infra_metadata.get("infra_id"), infra_metadata.get("device_serial"), band_mapping["2G"], band_mapping["5G"], band_mapping["6G"])
        return [bssid_query, bssid_params]


    def _extract_connection_payload_cgw(
        self,
        payload: Dict[str, Any],
    ) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        payload_type = payload.get("type")
        # Map topology topic event types to connection event types
        if payload_type == "topomap_infra_join":
            payload_type = "infra_join"
        elif payload_type == "topomap_infra_leave":
            payload_type = "infra_leave"
        connection_details: Dict[str, Any] = {}
        device_serial = payload.get("infra_group_infra").replace("-","").lower()
        payload_epoch = payload.get("timestamp")
        timestamp = datetime_utils.epoch_to_utc(payload_epoch)

        if payload_type == "infra_join":
            cert_details = payload.get("certificate_metadata")
            connection_payload_params = (payload.get("connect_message_payload") or {}).get("params", {})

            wifi_mac_addresses = connection_payload_params.get("wifi-macaddresses", {}).get("wifi-macaddresses", [])
            dhcp_vsi_object = self._normalize_dhcp_vsi(connection_payload_params.get("dhcp-vsi", {}).get("up0v0", {}))
            dhcp_vsi_object = json.dumps(dhcp_vsi_object)
            
            connection_details["device_serial"] = device_serial
            connection_details["timestamp"] = timestamp
            connection_details["device_status"] = "connected"
            connection_details["reported_firmware_version"] = connection_payload_params.get("firmware")
            connection_details["public_ip"] = self._normalize_public_ip(device_serial + "@" + payload.get("infra_public_ip", ""))
            connection_details["payload_epoch"] = payload_epoch
            connection_details["dhcp_vsi_object"] = dhcp_vsi_object
            connection_details["wifi_mac_addresses"] = wifi_mac_addresses
            connection_details["reboot_reason"] = connection_payload_params.get("reason")            
            connection_details["payload_type"] = "infra_join"
            connection_details["cert_metadata"] = cert_details
            connection_details["tip_compatible_model"] = connection_payload_params.get("capabilities", {}).get("compatible")
            connection_details["power_budget"] = connection_payload_params.get("capabilities", {}).get("poe-capabilities", {}).get("power-budget")
        elif payload_type == "infra_leave" or payload_type == "cloud_disconnection":
            connection_details["device_serial"] = device_serial
            connection_details["timestamp"] = timestamp
            connection_details["device_status"] = "disconnected"
            connection_details["payload_epoch"] = payload_epoch
            connection_details["payload_type"] = "infra_leave" if payload_type == "infra_leave" else "cloud_disconnection"
        elif payload_type == "cloud_disconnect_mark":
            connection_details["device_serial"] = device_serial
            connection_details["timestamp"] = timestamp
            connection_details["device_status"] = "disconnected"
            connection_details["payload_epoch"] = payload_epoch
            connection_details["payload_type"] = "cloud_disconnect_mark"
            connection_details["org_id"] = payload.get("orgId")
            connection_details["venue_id"] = payload.get("venueId")
        elif payload_type == "cloud_connect_mark":
            connection_details["device_serial"] = device_serial
            connection_details["timestamp"] = timestamp
            connection_details["device_status"] = "connected"
            connection_details["payload_epoch"] = payload_epoch
            connection_details["payload_type"] = "cloud_connect_mark"
            connection_details["org_id"] = payload.get("orgId")
            connection_details["venue_id"] = payload.get("venueId")
        else:
            logger.error(f"Kafka_topic: connection | Not a valid connection payload")
        
        return None if not connection_details else connection_details


    def _extract_connection_payload_controller(
        self,
        payload: Dict[str, Any],
    ) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        payload = payload.get('payload', {})
        connection_details: Dict[str, Any] = {}

        if 'ping' in payload:
            ping_payload = payload["ping"]
            PayloadValidator.validate_payload(ping_payload, 'ping_controller')
            
            connection_details["device_serial"] = ping_payload.get("serialNumber").lower()
            connection_details["timestamp"] = datetime_utils.epoch_to_utc(ping_payload['timestamp'])
            connection_details["device_status"] = "connected"
            connection_details["reported_firmware_version"] = ping_payload.get("firmware")
            connection_details["public_ip"] = self._normalize_public_ip(ping_payload.get("connectionIp"))
            connection_details["payload_epoch"] = ping_payload.get("timestamp")
            connection_details["payload_type"] = "ping"
        elif 'disconnection' in payload or 'cloud_disconnection' in payload:
            disconnection_payload = payload["disconnection"] if 'disconnection' in payload else payload["cloud_disconnection"]
            PayloadValidator.validate_payload(disconnection_payload, 'disconnection_controller')
            
            connection_details["device_serial"] = disconnection_payload.get('serialNumber').lower()
            connection_details["timestamp"] = datetime_utils.epoch_to_utc(disconnection_payload['timestamp'])
            connection_details["device_status"] = "disconnected"
            connection_details["payload_epoch"] = disconnection_payload.get('timestamp')
            connection_details["payload_type"] = "disconnection" if "disconnection" in payload else "cloud_disconnection"
        elif 'capabilities' in payload:
            PayloadValidator.validate_payload(payload, 'capabilities_controller')
            
            wifi_mac_addresses = payload.get("wifi-macaddresses", {}).get("wifi-macaddresses", [])
            dhcp_vsi_object = self._normalize_dhcp_vsi(payload.get("dhcp-vsi", {}).get("up0v0", {}))
            dhcp_vsi_object = json.dumps(dhcp_vsi_object)
            
            connection_details["device_serial"] = payload.get('serial').lower()
            connection_details["timestamp"] = datetime_utils.epoch_to_utc(payload['timestamp'])
            connection_details["device_status"] = "connected"
            connection_details["reported_firmware_version"] = payload.get("firmware")
            connection_details["public_ip"] = self._normalize_public_ip(payload.get("connectionIp"))
            connection_details["payload_epoch"] = payload.get("timestamp")
            connection_details["dhcp_vsi_object"] = dhcp_vsi_object
            connection_details["wifi_mac_addresses"] = wifi_mac_addresses
            connection_details["reboot_reason"] = payload.get("reason")
            connection_details["payload_type"] = "capabilities"
            connection_details["cert_metadata"] = payload.get("certificate_metadata")
            connection_details["tip_compatible_model"] = payload.get("capabilities", {}).get("compatible")
            connection_details["power_budget"] = payload.get("capabilities", {}).get("poe-capabilities", {}).get("power-budget")
        elif 'cloud_disconnect_mark' in payload:
            disconnect_mark_payload = payload["cloud_disconnect_mark"]
            connection_details["device_serial"] = disconnect_mark_payload.get('serialNumber').lower()
            connection_details["timestamp"] = datetime_utils.epoch_to_utc(disconnect_mark_payload['timestamp'])
            connection_details["device_status"] = "disconnected"
            connection_details["payload_epoch"] = disconnect_mark_payload.get('timestamp')
            connection_details["payload_type"] = "cloud_disconnect_mark"
            connection_details["org_id"] = disconnect_mark_payload.get("orgId")
            connection_details["venue_id"] = disconnect_mark_payload.get("venueId")
        elif 'cloud_connect_mark' in payload:
            connect_mark_payload = payload["cloud_connect_mark"]            
            connection_details["device_serial"] = connect_mark_payload.get('serialNumber').lower()
            connection_details["timestamp"] = datetime_utils.epoch_to_utc(connect_mark_payload['timestamp'])
            connection_details["device_status"] = "connected"
            connection_details["payload_epoch"] = connect_mark_payload.get("timestamp")
            connection_details["payload_type"] = "cloud_connect_mark"
            connection_details["org_id"] = connect_mark_payload.get("orgId")
            connection_details["venue_id"] = connect_mark_payload.get("venueId")
        else:
            logger.error(f"Kafka_topic: connection | Not a valid connection payload")
        return None if not connection_details else connection_details


    def _construct_event_payload(
        self,
        payload: Dict[str, Any],
    ) -> Dict[str, Any]:
        infra_type = payload.get("message").get("data").get("infraType")
        disconnect_description_string = f'The {infra_type} has lost connection to the Shasta Cloud'
        connect_description_string = f'The {infra_type} has established a connection to the Shasta Cloud'
        disconnect_display_name_string = f'Cloud has lost connection to the {infra_type}'
        # connect_display_name_string = f'Cloud has restored connection to the {infra_type}'
        event_type, category, description, impact, display_name = (f"pipeline.{infra_type.lower()}.up", 'alert_ack', connect_description_string, "low", disconnect_display_name_string) if payload.get("message",{}).get("data",{}).get("newStatus") == "connected" else (f"pipeline.{infra_type.lower()}.down", 'alert', disconnect_description_string, "medium", disconnect_display_name_string)
        serial = payload.get("message").get("data").get("serialNumber")
        timestamp = payload.get("message").get("data").get("payload_epoch")
        org_id = payload.get("message").get("data").get("orgId")
        venue_id = payload.get("message").get("data").get("venueId")
        infra_name = payload.get("message").get("data").get("infraName")
        infra_id = payload.get("message").get("data").get("infraItemId")
        inner_payload = payload.get("message").get("data").get("details")
        inner_payload["infra_id"] = infra_id
        inner_payload["infra_category_name"] = infra_type
        inner_payload["infra_name"] = infra_name
        event_payload = { 
            "system" : { 
                "id" : "" , 
                "host" : "" 
            } , 
            "payload" : {
                "payload":inner_payload, 
                "serial":serial, 
                "timestamp":timestamp,
                "type": event_type, 
                "alert_type": "N0", 
                "org_id":org_id, 
                "venue_id": venue_id, 
                "infra_name": infra_name,
                "description": description, 
                "display_name": display_name,
                "impact": impact, 
                "alert_id": infra_id, 
                "infra_id": infra_id, 
                "infra_category": infra_type.lower()
            }, 
            "category": category, 
            "alert_code": "alr_1"
        }
        return event_payload


    def process_payload(
        self,
        payload: Dict[str, Any],
        is_cgw_enabled: bool,
    ) -> bool:
        try:
            t_start = datetime.now()
            is_success = True
            payload_to_send: Dict[str, Any] = {} 
            connection_query = ""
            update_ue_query = ""
            update_infrastatus_query = ""
            update_poe_query = None
            connection_params: List[Any] = []
            update_ue_params: List[Any] = []
            update_infrastatus_params: Tuple[Any, ...] = ()
            update_poe_params = None

            redis_value: Dict[str, Any] = {}
            query_keys = ["org_id", "venue_id", "device_serial", "timestamp", "device_status"]
            
            connection_details = self._extract_connection_payload_cgw(payload) if is_cgw_enabled else self._extract_connection_payload_controller(payload)
            if not connection_details:
                logger.warning(f"Connection | Not a valid connection payload")
                return
            
            if connection_details.get("payload_type") == "cloud_disconnect_mark" or connection_details.get("payload_type") == "cloud_connect_mark":
                state_change_queryparts = query_generator_service.generate_insert_query("infra_connection_history", query_keys, connection_details)
                state_change_query = state_change_queryparts[0]
                state_change_params = state_change_queryparts[1]
                self.database_client.single_store_to_database(state_change_query, state_change_params)
                self.database_client.connection.commit()
                logger.info(f"Connection | Device_serial: {connection_details.get('device_serial')} | Payload_timestamp: {connection_details.get('timestamp')} | Insert success | Total time: {(datetime.now() - t_start).total_seconds()*1000:.2f}ms")
                return True
            
            device_serial = connection_details.get("device_serial")
            current_status = connection_details.get("device_status")
            
            infra_context = self.infra_service.get_infrastructure_context(device_serial, payload.get("cloud-header") if is_cgw_enabled else None)
            infra_metadata = infra_context.get("infra_metadata")
            device_cached_status = infra_context.get("last_recorded_status")
            device_cached_dhcp_vsi = infra_context.get("dhcp_vsi")

            # Stale infra_join: clear flag via infra update query, skip timeline + events
            is_stale_infra_join = connection_details.get("payload_type") == "infra_join" and bool(infra_metadata.get("is_stale"))
            if is_stale_infra_join:
                logger.info(f"Connection | device: {device_serial} | infra_join on stale infra — clearing stale flag, skipping timeline and events")

            infra_metadata["device_serial"] = device_serial
            connection_details["org_id"] = infra_metadata.get("org_id")
            connection_details["venue_id"] = infra_metadata.get("venue_id")

            if 'wifi_mac_addresses' in connection_details:
                bssid_query, bssid_params = self._store_bssids(connection_details.get("wifi_mac_addresses"), infra_metadata)
            else:
                bssid_query, bssid_params = None, None
            
            reported_dhcp_vsi = connection_details.get("dhcp_vsi_object") if "dhcp_vsi_object" in connection_details else device_cached_dhcp_vsi

            is_status_changed = True if device_cached_status != current_status else False
            #  connection_query, connection_params = query_generator_service.generate_insert_query("infra_connection_history", query_keys, connection_details)

            if current_status == "disconnected" and infra_metadata.get("infra_category") is not None and  int(infra_metadata.get("infra_category")) == 1:
                logger.debug(f"Updating UE status to disconnected for AP {device_serial} went down")
                update_ue_query = query_generator_service.disconnect_ap_client_query()            
                update_ue_params = (device_serial,)

            if current_status == "disconnected" and infra_metadata.get("infra_category") is not None and  int(infra_metadata.get("infra_category")) == 2:    
                logger.debug(f"Updating UE status to disconnected for switch {device_serial} went down")
                update_ue_query = query_generator_service.disconnect_switch_client_query()
                update_ue_params = (device_serial,)

            last_disconnected_at = connection_details.get("timestamp") if current_status == "disconnected" else None
            last_connected_at = connection_details.get("timestamp") if current_status == "connected" else None
            update_infrastatus_query = query_generator_service.update_infra_realtime_status_query(current_status, {"cert_metadata": connection_details.get("cert_metadata"), "reboot_reason": connection_details.get("reboot_reason"), "tip_infra_model": connection_details.get("tip_compatible_model")})
            # Build the common params first
            # common_params = (reported_dhcp_vsi, current_status, True, True, current_status, connection_details.get("timestamp"), last_disconnected_at, last_connected_at, current_status, device_serial, True, infra_metadata.get("org_id"), infra_metadata.get("venue_id"))
            common_params = (reported_dhcp_vsi, current_status, True, True, current_status, connection_details.get("timestamp"), last_disconnected_at, last_connected_at, current_status, device_serial, True)
            update_infrastatus_params = common_params
            if connection_details.get("tip_compatible_model"):
                update_infrastatus_params = (connection_details.get("tip_compatible_model"), *update_infrastatus_params)
            if connection_details.get("reboot_reason"):
                update_infrastatus_params = (connection_details.get("reboot_reason"), *update_infrastatus_params)
            if connection_details.get("cert_metadata"):
                update_infrastatus_params = (json.dumps(connection_details.get("cert_metadata")), *update_infrastatus_params)
            # Insert public_ip at the start if connected, else skip
            if current_status == "connected":
                update_infrastatus_params = (connection_details.get("public_ip"), *update_infrastatus_params)
            if 'power_budget' in connection_details:
                update_poe_query = f"""update infra_stats_realtime set total_poe = %s where infra_id = %s and venue_id = %s and org_id = %s"""
                update_poe_params = (connection_details.get("power_budget"), infra_metadata.get("infra_id"), infra_metadata.get("venue_id"), infra_metadata.get("org_id"))
            # DB operations
            t_db_operations = datetime.now()
            #  if connection_params is not None and len(connection_params) > 0:
            #     self.database_client.single_store_to_database(connection_query, connection_params)
            if update_ue_params is not None and len(update_ue_params) > 0:
                self.database_client.single_store_to_database(update_ue_query, update_ue_params)

            if update_infrastatus_params is not None and len(update_infrastatus_params) > 0:
                self.database_client.single_store_to_database(update_infrastatus_query, update_infrastatus_params)

            if bssid_params is not None and len(bssid_params) > 0:
                self.database_client.single_store_to_database(bssid_query, bssid_params)

            if update_poe_params:
                self.database_client.single_store_to_database(update_poe_query, update_poe_params)

            if is_status_changed and not is_stale_infra_join:
                state_change_query, state_change_params = query_generator_service.generate_insert_query("infra_connection_history", query_keys, connection_details)
                self.database_client.single_store_to_database(state_change_query, state_change_params)

            logger.debug(f"[TIMING] DB operations: {(datetime.now() - t_db_operations).total_seconds()*1000:.2f}ms")
            self.database_client.connection.commit()

            # Clear is_stale in Redis cache so subsequent requests reflect the updated state
            if is_stale_infra_join:
                self.redis_client.set_hash(str(device_serial), "is_stale", "false")

            redis_value["dhcp_vsi_object"] = reported_dhcp_vsi
            redis_value["infra_status"] = current_status
            # redis_value["infra_status_epoch"] = connection_details.get("payload_epoch")
            if connection_details.get("public_ip") is not None:
                redis_value["public_ip"] = connection_details.get("public_ip")
            if connection_details.get("reboot_reason"):
                redis_value["reboot_reason"] = connection_details.get("reboot_reason")
            if current_status == "disconnected":
                redis_value["ue_list"] = json.dumps([])

            # incoming_epoch = connection_details.get("payload_epoch")
            # cached_epoch_raw = self.redis_client.get_hash(str(device_serial) + "_stats", "infra_status_epoch")
            # try:
            #     cached_epoch = int(cached_epoch_raw) if cached_epoch_raw is not None and str(cached_epoch_raw) != "null" else None
            # except (ValueError, TypeError):
            #     cached_epoch = None
            # if cached_epoch is None or incoming_epoch is None or int(incoming_epoch) >= cached_epoch:
            #     self.redis_client.set_multivalue_hash(str(device_serial) + "_stats", redis_value)
            # else:
            #     logger.warning(
            #         f"Connection | device_serial: {device_serial} | "
            #         f"Redis infra_status write skipped — stale epoch | "
            #         f"incoming: {incoming_epoch} < cached: {cached_epoch}"
            #     )
            self.redis_client.set_multivalue_hash(str(device_serial) + "_stats", redis_value)
            
            infra_type = 'Switch' if infra_metadata.get("infra_category") is not None and int(infra_metadata.get("infra_category")) == 2 else 'AP'
            payload_to_send = {"id": "unknown", "message":{"category":"","data":{}}}
            payload_to_send["message"]["data"]["serialNumber"] = device_serial
            payload_to_send["message"]["data"]["oldStatus"] =  device_cached_status
            payload_to_send["message"]["data"]["newStatus"] = current_status
            payload_to_send["message"]["data"]["infraItemId"] = infra_metadata.get("infra_id")
            payload_to_send["message"]["data"]["orgId"] = infra_metadata.get("org_id")
            payload_to_send["message"]["data"]["venueId"] = infra_metadata.get("venue_id")
            payload_to_send["message"]["data"]["infraName"] = infra_metadata.get("infra_name")
            payload_to_send["message"]["data"]["infraType"] = infra_type
            payload_to_send["message"]["data"]["payloadTimestamp"] = str(connection_details.get("timestamp"))
            payload_to_send["message"]["data"]["payload_epoch"] = connection_details.get("payload_epoch")
            payload_to_send["message"]["data"]["details"] = {"cause": f"cloud detected false connected {infra_type.lower()}"} if connection_details.get("payload_type") == "cloud_disconnection" else {}
            payload_to_send["message"]["isStatusChanged"] = is_status_changed
            payload_to_send["message"]["reported_firmware"] = connection_details.get("reported_firmware_version")
            payload_to_send["message"]["tip_infra_model"] = connection_details.get("tip_compatible_model")
            payload_to_send["message"]["category"] = INFRA_PAYLOAD_CATEGORY
            if connection_details.get("reboot_reason"):
                payload_to_send["message"]["reboot_reason"] = connection_details.get("reboot_reason")

            if not is_stale_infra_join:
                self.kafka_client.send_to_kafka(INFRA_PAYLOAD_TOPIC, json.dumps(payload_to_send).encode('utf-8'), device_serial)

                if is_status_changed:
                    logger.debug(f"Infrastructure {device_serial} state changed from {device_cached_status} to {current_status}. Initiating event processing")
                    event_payload = self._construct_event_payload(payload_to_send)
                    self.notification_data_processor.process_payload(KAFKA_AP_EVENTS_TOPIC, event_payload)

            logger.info(f"Connection | Device_serial: {device_serial} | Payload_timestamp: {connection_details.get('timestamp')} | Insert success | Total time: {(datetime.now() - t_start).total_seconds()*1000:.2f}ms")
            return True
        except Exception as e:
            logger.error(f"Kafka_topic: connection | Error {e}")
            return False
