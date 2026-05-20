import os
import json
from datetime import datetime
from typing import Optional

from src.config.supported_events import ap_events_json, cloud_events_json
from src.services import query_generator_service
from src.services.webhooks_service import WebhooksService
from src.services.websocket_service import WebsocketService
from src.services.redis_service import RedisService
from src.services.database_service import DatabaseService
from src.services.radius_service import RadiusService
from src.utils import datetime_utils
from src.utils.logger import LoggerService
from src.utils.exceptions import CustomException
from src.core.vendor_lookup import LookupMAC

from src.utils.logger import LoggerService

logger = LoggerService().get_logger(__name__, "/events/eventsModule")

class UEEventConstants:
    """Constants for user equipment event processing"""

    # User device status constants
    STATUS_CONNECTED = "connected"
    STATUS_DISCONNECTED = "disconnected"
    STATUS_REJECTED = "rejected"
    STATUS_BANNED = "banned"
    STATUS_UNBANNED = "unbanned"

    # Event types that don't require realtime queries
    SKIP_REALTIME_EVENTS = {"client.key-mismatch", "client.hostapd-radius"}

    # Event types that skip validation
    SKIP_VALIDATION_EVENTS = {"client.banned.pipeline", "client.unbanned.pipeline"}

    # Ban/unban event types
    EVENT_BANNED = "client.banned.pipeline"
    EVENT_UNBANNED = "client.unbanned.pipeline"

    # Special event types that require only webhook processing
    WEBHOOK_ONLY_EVENTS = {"shasta.ping", "shasta.trace_route", "shasta.dns_lookup"}

    # Event types that trigger webhooks for device events
    DEVICE_WEBHOOK_EVENTS = {
        "wired.carrier-up",
        "wired.carrier-down",
        "stp.loop-detected",
        "stp.loop-cleared",
        "stp.state-change",
        "rstp.loop-detected",
        "rstp.loop-cleared",
        "rstp.state-change",
        "pipeline.unit.boot-up"
    }

    # Event types that require infrastructure name in payload
    INFRA_NAME_EVENTS = {
        "pipeline.unit.boot-up",
        "wired.carrier-up",
        "wired.carrier-down",
        "shasta.infra_disable",
    }

    # Client type constant
    CLIENT_TYPE_WIRELESS = "wireless"

    # Organization type constants
    VIRTUAL_WAREHOUSE_ORG_TYPE = 4

class ClientService(CustomException):
    def __init__(
        self, 
        database_client: DatabaseService, 
        redis_client: RedisService,
        webhooks_service: WebhooksService,
        websocket_service: WebsocketService
    ) -> None:
        self.database_client = database_client
        self.redis_client = redis_client
        self.webhooks_service = webhooks_service
        self.websocket_service = websocket_service

        self.vendor_manager = LookupMAC()
        self.radius_service = RadiusService()

    def _format_mac_address(
        self, 
        mac: str
    ) -> str:
        if not mac:
            return mac  # Return as-is if invalid format
        return ':'.join(mac[i:i+2] for i in range(0, len(mac), 2))  
  

    def _get_aaa_vlan_id(
        self,
        aaa_attributes_array: list
    ) -> Optional[str]:
        if aaa_attributes_array is None:
            return None
        aaa_attributes_array = json.loads(aaa_attributes_array)
        for each_json in aaa_attributes_array:
            if each_json.get("attr_name").lower() == "tunnel-private-group-id":
                return each_json.get("attr_decoded_value")
        return None

    def _process_aaa_attributes(
        self,
        aaa_attributes_array: list
    ) -> Optional[str]:
        if aaa_attributes_array is None:
            return None
        if len(aaa_attributes_array) > 0:
            for each_json in aaa_attributes_array:
                attr_id = int(each_json.get("attr")) if each_json.get("attr") is not None else each_json.get("attr")
                attr_hex_value = each_json.get("val","")
                attr_len = self.radius_service.get_attribute_length(attr_hex_value)
                attr_name, decoded_value, vendor = self.radius_service.parse_attribute(attr_id, attr_len, attr_hex_value)
                each_json["attr_name"] = attr_name
                each_json["attr_decoded_value"] = decoded_value
                each_json["vendor"] = vendor
        return json.dumps(aaa_attributes_array)


    def _get_client_last_recorded_stats(
        self, 
        client_mac: str, 
        org_id: int
    ) -> dict:
        response_json = {}
        logger.debug(f"Getting client last recorded stats for client: {client_mac} and org: {org_id}")
        dbquery = f"select ssid, band, channel from device_realtime_clients_new where mac = %s and org_id = %s"
        dbparams = (client_mac, org_id,)
        dbresult = self.database_client.get_database_data(dbquery, dbparams)
        if len(dbresult) > 0:
            response_json = {
                "ssid": dbresult[0][0],
                "band": dbresult[0][1],
                "channel": dbresult[0][2],
            }
        else:
            logger.debug(f"No client last recorded stats found for client: {client_mac} and org: {org_id} in realtime listing, getting from userdevice_events")
            dbquery1 = f"select ssid, band, channel from userdevice_events where mac = %s and event_type = 'client.join' and org_id = %s order by timestamp desc limit 1"
            dbparams1 = (client_mac, org_id,)
            dbresult1 = self.database_client.get_database_data(dbquery1, dbparams1)
            if len(dbresult1) > 0:
                response_json = {
                    "ssid": dbresult[0][0],
                    "band": dbresult[0][1],
                    "channel": dbresult[0][2],
                }
        return response_json

    def _get_userdevice_status(
        self, 
        event_type: str
    ) -> str:
        """Get userdevice status based on event type with optimized mapping."""
        event_type_lower = event_type.lower()

        if event_type_lower == "client.join":
            return UEEventConstants.STATUS_CONNECTED
        elif event_type_lower == "client.leave":
            return UEEventConstants.STATUS_DISCONNECTED
        elif event_type_lower == "client.migrate":
            return  UEEventConstants.STATUS_CONNECTED
        else:
            return UEEventConstants.STATUS_REJECTED

    def validate_userdevice_event(
        self, 
        event_details: dict
    ) -> tuple:
        realtime_table = os.environ.get("DEVICE_LATEST_CONNECTED_CLIENTS_TABLE")
        dbquery, dbparams = query_generator_service.get_client_last_statistics(event_details)
        dbresult = self.database_client.get_database_data(dbquery, dbparams)
        is_event_valid = True
        event_details["is_first_time_client"] = False
        if not dbresult:
            event_details["is_first_time_client"] = True
            logger.debug(f"Validating UE | mac: {event_details.get('mac')} | type: {event_details.get('event_type')} | device: {event_details.get('device_serial')} | no historical record")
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
            db_ipv4_addresses = dbresult[15]
            db_ipv6_addresses = dbresult[16]
            db_is_stale = dbresult[17]
            event_details["is_stale"] = bool(db_is_stale) if db_is_stale is not None else False

            new_vlan_id = None
            if event_details["vlan"] is not None and len(event_details["vlan"]) > 0:
                new_vlan_id = int(event_details["vlan"][0])
            if db_device_serial == event_details.get("device_serial"):
                if db_userdevice_status.lower() == "connected" and event_details.get("event_type").lower() == "client.join":
                    if (event_details.get("client_type") != "wired") and ((db_ssid.lower() != event_details.get("ssid").lower()) or (db_band.lower() != event_details.get("band").lower())):
                        logger.debug(f"Validating UE | mac: {event_details.get('mac')} | device: {db_device_serial} | join on same device → roaming | prev: status={db_userdevice_status} ssid={db_ssid} band={db_band} | new: ssid={event_details.get('ssid')} band={event_details.get('band')}")
                        event_details["event_type"] = "client.roaming.pipeline"
                        event_details["userdevice_status"] = "connected"
                        event_details["payload"] = json.dumps(
                            {
                                "source": "realtime",
                                "new_infra_id": event_details.get("infra_id"),
                                "old_infra_id": db_infra_id,
                                "old_band": db_band,
                                "new_band": event_details.get("band"),
                                "old_channel": db_channel,
                                "new_channel": event_details.get("channel"),
                                "old_signal": db_rssi,
                                "new_signal": event_details.get("rssi"),
                                "old_ssid": db_ssid,
                                "new_ssid": event_details.get("ssid"),
                                "old_aaa_server": db_aaa_server,
                                "new_aaa_server": event_details.get("aaa_server"),
                                "old_aaa_port": db_aaa_port,
                                "new_aaa_port": event_details.get("aaa_port"),
                                "old_aaa_rtt": db_aaa_rtt,
                                "new_aaa_rtt": event_details.get("aaa_rtt"),
                                "old_aaa_username": db_aaa_username,
                                "new_aaa_username": event_details.get("aaa_username"),
                                "old_aaa_replymsg": db_aaa_replymsg,
                                "new_aaa_replymsg": event_details.get("aaa_replymsg"),
                                "old_vlan_id": db_vlan_id,
                                "new_vlan_id": new_vlan_id,
                            }
                        )
                        event_details["ipv4_addresses"] = db_ipv4_addresses if event_details.get("ipv4_addresses") is None else event_details.get("ipv4_addresses")
                        event_details["ipv6_addresses"] = db_ipv6_addresses if event_details.get("ipv6_addresses") is None else event_details.get("ipv6_addresses")
                    else:
                        logger.debug(f"Validating UE | mac: {event_details.get('mac')} | device: {db_device_serial} | join on same device → reconnect | prev: status={db_userdevice_status} ssid={db_ssid} band={db_band}")
                        event_details["event_type"] = "client.reconnect.pipeline"
                        event_details["userdevice_status"] = "connected"
                        event_details["ipv4_addresses"] = db_ipv4_addresses if event_details.get("ipv4_addresses") is None else event_details.get("ipv4_addresses")
                        event_details["ipv6_addresses"] = db_ipv6_addresses if event_details.get("ipv6_addresses") is None else event_details.get("ipv6_addresses")                        
                elif (db_userdevice_status.lower() == "disconnected" and event_details.get("event_type").lower() == "client.leave"):
                    logger.debug(f"Validating UE | mac: {event_details.get('mac')} | device: {db_device_serial} | duplicate leave discarded | prev: status={db_userdevice_status}")
                    is_event_valid = False
                elif (db_userdevice_status.lower() == "connected" and event_details.get("event_type").lower() == "client.leave" and event_details.get("band") is not None and db_band.lower() != event_details.get("band").lower() and event_details.get("client_type") != "wired"):
                    logger.debug(f"Validating UE | mac: {event_details.get('mac')} | device: {db_device_serial} | leave on different band discarded | prev: band={db_band} | incoming: band={event_details.get('band')}")
                    is_event_valid = False
                else:
                    logger.debug(f"Validating UE | mac: {event_details.get('mac')} | device: {db_device_serial} | prev: status={db_userdevice_status} ssid={db_ssid} band={db_band} | incoming: {event_details.get('event_type')}")
            else:
                if (db_userdevice_status.lower() == "connected" and event_details.get("event_type").lower() == "client.join" and event_details.get("client_type") != "wired"):
                    logger.debug(f"Validating UE | mac: {event_details.get('mac')} | prev_device: {db_device_serial} | new_device: {event_details.get('device_serial')} | join on new device → roaming | prev: status={db_userdevice_status} ssid={db_ssid} band={db_band} | new: ssid={event_details.get('ssid')} band={event_details.get('band')}")
                    event_details["event_type"] = "client.roaming.pipeline"
                    event_details["userdevice_status"] = "connected"
                    event_details["payload"] = json.dumps(
                        {
                            "source": "realtime",
                            "new_infra_id": event_details.get("infra_id"),
                            "old_infra_id": db_infra_id,
                            "old_band": db_band,
                            "new_band": event_details.get("band"),
                            "old_channel": db_channel,
                            "new_channel": event_details.get("channel"),
                            "old_signal": db_rssi,
                            "new_signal": event_details.get("rssi"),
                            "old_ssid": db_ssid,
                            "new_ssid": event_details.get("ssid"),
                            "old_aaa_server": db_aaa_server,
                            "new_aaa_server": event_details.get("aaa_server"),
                            "old_aaa_port": db_aaa_port,
                            "new_aaa_port": event_details.get("aaa_port"),
                            "old_aaa_rtt": db_aaa_rtt,
                            "new_aaa_rtt": event_details.get("aaa_rtt"),
                            "old_aaa_username": db_aaa_username,
                            "new_aaa_username": event_details.get("aaa_username"),
                            "old_aaa_replymsg": db_aaa_replymsg,
                            "new_aaa_replymsg": event_details.get("aaa_replymsg"),
                            "old_vlan_id": db_vlan_id,
                            "new_vlan_id": new_vlan_id,
                        }
                    )
                    event_details["ipv4_addresses"] = db_ipv4_addresses if event_details.get("ipv4_addresses") is None else event_details.get("ipv4_addresses")
                    event_details["ipv6_addresses"] = db_ipv6_addresses if event_details.get("ipv6_addresses") is None else event_details.get("ipv6_addresses")
                elif (db_userdevice_status.lower() == "connected" and event_details.get("event_type").lower() == "client.leave"):
                    logger.debug(f"Validating UE | mac: {event_details.get('mac')} | device: {db_device_serial} | leave from different AP discarded | prev: status={db_userdevice_status} device={db_device_serial}")
                    is_event_valid = False
                elif (db_userdevice_status.lower() == "disconnected" and event_details.get("event_type").lower() == "client.leave"):
                    logger.debug(f"Validating UE | mac: {event_details.get('mac')} | device: {db_device_serial} | duplicate leave discarded | prev: status={db_userdevice_status}")
                    is_event_valid = False
        return event_details, is_event_valid

    def populate_client_leave_data(
        self, 
        inner_payload: dict, 
        payload: dict, 
        infra_metadata: dict
    ) -> None:
        """Populate missing data for client leave events."""
        ue_last_recorded_stats = self._get_client_last_recorded_stats(inner_payload.get("client"), infra_metadata.get("org_id"))

        if ue_last_recorded_stats:
            # Only set if not already present
            if not inner_payload.get("ssid"):
                inner_payload["ssid"] = ue_last_recorded_stats.get("ssid")
            if not payload.get("band"):
                inner_payload["band"] = ue_last_recorded_stats.get("band")
            if not inner_payload.get("channel"):
                inner_payload["channel"] = ue_last_recorded_stats.get("channel")

    def build_aaa_details(
        self, 
        inner_payload: dict, 
        event_type: str
    ) -> tuple:
        """Build AAA-related details with optimized processing."""
        is_hostapd_radius = event_type == "client.hostapd-radius"

        # Get AAA server and port with conditional logic
        aaa_server = inner_payload.get("server") if is_hostapd_radius else inner_payload.get("aaa_server")

        aaa_port_raw = inner_payload.get("port") if is_hostapd_radius else inner_payload.get("aaa_port")
        aaa_port = int(aaa_port_raw) if aaa_port_raw else None

        # Get AAA RTT
        aaa_rtt_raw = inner_payload.get("aaa_rtt")
        aaa_rtt = int(aaa_rtt_raw) if aaa_rtt_raw else None

        # Process AAA attributes
        aaa_attributes_raw = inner_payload.get("aaa_radius_attributes")
        processed_aaa_attributes = self._process_aaa_attributes(aaa_attributes_raw)
        aaa_vlan_id = self._get_aaa_vlan_id(processed_aaa_attributes)

        return {
            "aaa_server": aaa_server,
            "aaa_port": aaa_port,
            "aaa_rtt": aaa_rtt,
            "aaa_username": inner_payload.get("aaa_username"),
            "aaa_replymsg": inner_payload.get("aaa_replymsg"),
            "aaa_attributes": processed_aaa_attributes,
            "aaa_vlan_id": aaa_vlan_id,
        }

    def build_base_client_event_details(
        self, 
        payload: dict, 
        inner_payload: dict, 
        infra_metadata: dict, 
        event_metadata_json: dict, 
        timestamp: datetime, 
        event_type: str
    ) -> dict:
        """Build the base event details dictionary with optimized field population."""

        # Get cached values to avoid repeated dictionary access
        client_mac = inner_payload.get("client")
        device_serial = payload.get("serial")
        connection_type = inner_payload.get("connection_type").lower() if inner_payload.get("connection_type") else UEEventConstants.CLIENT_TYPE_WIRELESS

        # Build base event details
        event_details = {
            "vendor": self.vendor_manager.mac_lookup(client_mac),
            "userdevice_status": self._get_userdevice_status(event_type),
            "device_serial": device_serial,
            "timestamp": timestamp,
            "org_id": infra_metadata.get("org_id"),
            "venue_id": infra_metadata.get("venue_id"),
            "infra_id": infra_metadata.get("infra_id"),
            "mac": client_mac,
            "client_type": connection_type,
            "impact": event_metadata_json.get("impact"),
            "payload": [],
        }

        # Conditionally add SSID
        ssid = inner_payload.get("ssid")
        if ssid is not None:
            event_details["ssid"] = ssid

        # mpsk metadata
        mpsk_metadata = {}

        # Conditionally add pan ID
        pan_id = inner_payload.get("pan_id")
        if pan_id is not None:
            event_details["pan_id"] = pan_id
            mpsk_metadata["pan_id"] = pan_id

        # Conditionally add psk ID
        psk_id = inner_payload.get("psk_id")
        if psk_id is not None:
            event_details["psk_id"] = psk_id
            mpsk_metadata["psk_id"] = psk_id

        event_details["mpsk_metadata"] = json.dumps(mpsk_metadata)

        # Add network and connection details
        cloud_id = inner_payload.get("cloud-id")
        event_details.update(
            {
                "network_id": int(cloud_id) if cloud_id is not None and cloud_id != "" else None,
                "band": inner_payload.get("band"),
                "channel": inner_payload.get("channel"),
                "rssi": inner_payload.get("rssi"),
                "connected_time": inner_payload.get("connected_time", 0),
                "channel_width": inner_payload.get("chwidth"),
                "ipv4_addresses": [inner_payload.get("ipaddress")] if inner_payload.get("ipaddress") else None
            }
        )

        # Handle VLAN
        vlan_id = inner_payload.get("vlan_id")
        event_details["vlan"] = [vlan_id] if vlan_id is not None else None

        # Set event type
        event_details["event_type"] = inner_payload.get("sub_type") if event_type == "client.hostapd-radius" else event_type

        # Set disconnect reason for client.leave
        if inner_payload.get("disconnect_reason"):
            event_details["payload"] = json.dumps({"disconnect_reason": inner_payload.get("disconnect_reason")})

        if event_type == "client.migrate":
            source_payload = payload.get("source_payload")
            event_details["event_type"] = "client.roaming.pipeline"
            event_details["userdevice_status"] = "connected"
            event_details["payload"] = json.dumps(
                {
                    "source": "realtime_migrate",
                    "new_infra_id": event_details.get("infra_id"),
                    "old_infra_id": source_payload.get("parsed_cloud_header", {}).get("infra_id"),
                    "old_band": source_payload.get("band"),
                    "new_band": event_details.get("band"),
                    "old_channel": source_payload.get("channel"),
                    "new_channel": event_details.get("channel"),
                    "old_signal": source_payload.get("rssi"),
                    "new_signal": event_details.get("rssi"),
                    "old_ssid": source_payload.get("ssid"),
                    "new_ssid": event_details.get("ssid"),
                    "old_aaa_server": source_payload.get("aaa_server"),
                    "new_aaa_server": event_details.get("aaa_server"),
                    "old_aaa_port": source_payload.get("aaa_port"),
                    "new_aaa_port": event_details.get("aaa_port"),
                    "old_aaa_rtt": source_payload.get("aaa_rtt"),
                    "new_aaa_rtt": event_details.get("aaa_rtt"),
                    "old_aaa_username": source_payload.get("aaa_username"),
                    "new_aaa_username": event_details.get("aaa_username"),
                    "old_aaa_replymsg": source_payload.get("aaa_replymsg"),
                    "new_aaa_replymsg": event_details.get("aaa_replymsg"),
                    "old_vlan_id": source_payload.get("vlan_id"),
                    "new_vlan_id": event_details.get('vlan_id'),
                }
            )
        return event_details

    def _extract_client_ip(
        self, 
        inner_payload: dict
    ) -> Optional[str]:
        """Extract client IP address from event payload."""
        return str(inner_payload.get("ipaddress")).strip() if inner_payload.get("ipaddress") else None

    def _get_client_identity(
        self, 
        aaa_username: str, 
        client_mac: str
    ) -> str:
        """Get client identity with priority: AAA username > MAC address"""
        return aaa_username.strip() if aaa_username and aaa_username.strip() else client_mac

    def _get_last_client_ipv4(
        self, 
        identity: str, 
        org_id: int
    ) -> list:
        """Get last reported IPv4 addresses for a client identity from device_realtime_clients_new"""
        try:
            # Query using both aaa_username and mac to find the client
            query = f"""
                SELECT ipv4_addresses 
                FROM device_realtime_clients_new 
                WHERE (aaa_username = %s OR mac = %s) AND org_id = %s 
                ORDER BY timestamp DESC LIMIT 1
            """
            result = self.database_client.get_database_data(query, (identity, identity, org_id))
            if result and len(result) > 0:
                ipv4_addresses = result[0][0] or []
                return ipv4_addresses
            
            return []
            
        except Exception as e:
            logger.error(f"Error getting last IPv4 for identity {identity}: {e}")
            return []

    def process_client_ip_mapping(
        self,
        event_description: str,
        event_details: dict, 
        inner_payload: dict, 
        event_metadata_json: dict
    ) -> None:
        """Process client IPv4 mapping for client.join events using existing realtime table"""
        try:
            # Get required data
            client_mac = event_details.get("mac")
            org_id = event_details.get("org_id")
            venue_id = event_details.get("venue_id")
            network_id = event_details.get("network_id")
            aaa_username = event_details.get("aaa_username")
            event_type = event_metadata_json.get("event_type")
            topic = event_metadata_json.get("topic")
            
            # Validate required fields
            if not all([client_mac, org_id, venue_id]):
                logger.warning(f"IP mapping | mac: {client_mac} | org: {org_id} | venue: {venue_id} | skipped — missing required fields")
                return

            # Get current IPv4 from payload
            current_ipv4 = self._extract_client_ip(inner_payload)
            if not current_ipv4:
                return

            # Get client identity
            identity = self._get_client_identity(aaa_username, client_mac)
            
            # Get last reported IPv4 addresses from realtime table
            previous_ipv4s = self._get_last_client_ipv4(identity, org_id)
            inner_payload["old_ipaddress"] = previous_ipv4s[0] if previous_ipv4s else None
            inner_payload["new_ipaddress"] = current_ipv4
            inner_payload["identity"] = identity
            
            # Check if current IPv4 is different from previous ones
            if current_ipv4 not in previous_ipv4s:
                event_type = "pipeline.client.ip_change"
                event_details["display_name"] = "Client IP Change"
                event_description = f"Client {identity} IP address has been changed"
                # event_description = self.generate_events_description(
                # event_type,
                # ap_events_json.get(event_type, {}) if topic == "device_event_queue" else cloud_events_json.get(event_type, {}),
                # inner_payload
                # )
                org_id, webhook_json = (self.webhooks_service.generate_events_webhook_json_payload(event_details.get("venue_id"), event_details.get("device_serial"), event_details.get("timestamp"), event_type, inner_payload, topic, event_details.get("display_name"), event_details.get("impact"), None, None, None, event_description))

                if org_id and webhook_json:
                    self.webhooks_service.send_webhook_payload(org_id, webhook_json, event_type)
                    logger.info(f"IP mapping | mac: {client_mac} | identity: {identity} | ip changed: {previous_ipv4s} → {current_ipv4} | webhook sent")
                
        except Exception as e:
            logger.error(f"Error processing client IP mapping: {e}")

    def build_ban_event_details(
        self, 
        payload: dict, 
        inner_payload: dict, 
        timestamp: datetime, 
        event_metadata_json: dict, 
        event_type: str
    ) -> dict:

        # Get MAC address and format it
        raw_mac = payload.get("mac", "")
        formatted_mac = self._format_mac_address(raw_mac)

        # Determine user device status
        is_banned = event_type.lower() == "shasta.client.banned"
        userdevice_status = UEEventConstants.STATUS_BANNED if is_banned else UEEventConstants.STATUS_UNBANNED

        # Build base event details with required fields
        event_details = {
            "vendor": self.vendor_manager.mac_lookup(raw_mac),
            "userdevice_status": userdevice_status,
            "device_serial": None,  # Ban events don't have device serial
            "timestamp": timestamp,
            "org_id": payload.get("org_id"),
            "venue_id": None,  # Ban events don't have venue
            "infra_id": None,  # Ban events don't have infra
            "mac": formatted_mac,
            "impact": event_metadata_json.get("impact"),
            "payload": json.dumps(inner_payload),
            "event_type": UEEventConstants.EVENT_BANNED if is_banned else UEEventConstants.EVENT_UNBANNED
        }

        # Conditionally add SSID if present
        ssid = payload.get("ssid")
        if ssid is not None:
            event_details["ssid"] = ssid

        # Set network-related fields to None for ban events
        null_fields = [
            "band",
            "channel",
            "rssi",
            "vlan",
            "connected_time",
            "aaa_server",
            "aaa_port",
            "aaa_rtt",
            "aaa_username",
            "aaa_replymsg",
            "aaa_attributes",
        ]

        for field in null_fields:
            event_details[field] = None

        return event_details

    # def process_ue_events(
    #     self, 
    #     payload: dict, 
    #     infra_metadata: dict, 
    #     event_metadata_json: dict, 
    #     event_type: str
    # ) -> None:
    #     # Early validation and data extraction
    #     inner_payload = payload.get("payload", {})
    #     if not inner_payload.get("client"):
    #         logger.warning(f"UE Event | Missing client MAC in payload for event {event_type}")
    #         return
    #     timestamp = datetime_utils.epoch_to_utc(payload["timestamp"])

    #     # Handle client.leave events - populate missing data
    #     if event_type.lower() == "client.leave":
    #         self._populate_client_leave_data(inner_payload, payload, infra_metadata)

    #     # Build base event details
    #     event_details = self._build_base_client_event_details(payload, inner_payload, infra_metadata, event_metadata_json, timestamp, event_type)

    #     # Add AAA details
    #     aaa_details = self._build_aaa_details(inner_payload, event_type)
    #     event_details.update(aaa_details)
    #     # Validate event if required
    #     should_skip_validation = event_type in UEEventConstants.SKIP_VALIDATION_EVENTS
    #     should_skip_realtime = event_type in UEEventConstants.SKIP_REALTIME_EVENTS
        
    #     event_details, is_event_valid = ([event_details, True] if should_skip_validation else self.validate_userdevice_event(event_details))

    #     # Generate event query only if event is valid
    #     ue_event_querypart = ([None, None] if not is_event_valid else query_generator_service.client_event_query(event_details))
    #     # Generate database queries with optimized conditions
    #     ue_realtime_querypart = ([None, None] if should_skip_realtime else query_generator_service.client_realtime_query(event_details))

    #     # Process IP mapping for client.join events
    #     if is_event_valid and event_type.lower() == "client.join":
    #         self._process_client_ip_mapping(event_details, inner_payload, event_metadata_json)

    #     # Execute database operations with error handling
    #     ue_event_query, ue_event_params = ue_event_querypart
    #     realtime_ue_query, realtime_ue_params = ue_realtime_querypart

    #     # Execute event query
    #     if ue_event_params and len(ue_event_params) > 0:
    #         self.database_client.single_store_to_database(ue_event_query, ue_event_params)

    #     # Execute realtime query
    #     if is_event_valid and realtime_ue_params and len(realtime_ue_params) > 0:
    #         self.database_client.single_store_to_database(realtime_ue_query, realtime_ue_params)

    #     # Commit all changes
    #     self.database_client.connection.commit()

    #     # Send websocket notification only for valid events
    #     if is_event_valid:
    #         self.websocket_service.send_websocket_payload(event_details, infra_metadata)

    #     # # Process IP mapping for client.join events
    #     # if is_event_valid and event_type.lower() == "client.join":
    #     #     self._process_client_ip_mapping(event_details, inner_payload, event_metadata_json)

    #     logger.debug(f"UE Event | Type: {event_type} | Client: {event_details.get('mac')} | Valid: {is_event_valid} | Processed successfully")
