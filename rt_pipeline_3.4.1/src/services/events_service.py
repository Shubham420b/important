from datetime import datetime
import pytz
import os
import json
from typing import Optional

from src.services.client_service import ClientService
from src.services.kafka_service import KafkaService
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
from src.config.supported_events import ap_events_json, cloud_events_json, gw_logs_event_types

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


class EventsService(CustomException):
    def __init__(
        self, 
        database_client: DatabaseService, 
        redis_client: RedisService, 
        kafka_client: KafkaService,
        webhooks_service: WebhooksService,
        websocket_service: WebsocketService
    ) -> None:
        self.database_client = database_client
        self.redis_client = redis_client
        self.kafka_client = kafka_client
        self.webhooks_service = webhooks_service
        self.websocket_service = websocket_service
        
        self.vendor_manager = LookupMAC()
        self.radius_service = RadiusService()
        self.client_service = ClientService(
            self.database_client, 
            self.redis_client, 
            self.webhooks_service, 
            self.websocket_service
        )

    def generate_events_description(
        self,
        event_type: str,
        event_metadata_json: dict,
        metadata: dict
    ) -> str:
        # logger.debug(f"Generating events description for event type: {event_type}, metadata: {metadata} and event_metadata_json: {event_metadata_json}")
        description_template = event_metadata_json.get("description", "") if metadata.get("venue_event") is None or metadata.get("venue_event") == False else event_metadata_json.get("description1", "")

        if event_type == 'wired.carrier-up' or event_type == 'wired.carrier-down':
            metadata["name"] = metadata["name"][8:]

        for key, value in metadata.items():
            placeholder = f"<{key}>"
            description_template = description_template.replace(placeholder, str(value))
        
        if 'speed' not in metadata or 'duplex' not in metadata:
            description_template = description_template.replace(" (<speed> Mbps/<duplex>)", "")
        
        logger.debug(f"Event | type: {event_type} | metadata: {metadata} | event_json: {event_metadata_json}")
        return description_template

    def _format_mac_address(
        self, 
        mac: str
    ) -> str:
        if not mac:
            return mac  # Return as-is if invalid format
        return ':'.join(mac[i:i+2] for i in range(0, len(mac), 2))  
  
    def _is_gw_logs_event(
        self,
        payload: dict
    ) -> bool:
        return str(payload.get("type", "")).lower() in gw_logs_event_types
    
    def _process_gw_logs_event(
        self,
        payload: dict,
        infra_metadata: dict
    ) -> None:
        device_serial = payload.get("serial")
        query_key = ["timestamp", "device_serial", "org_id", "venue_id", "infra_id", "log_type", "event_type", "severity", "uuid", "log"]
        
        query_value = [
            payload.get("timestamp"),
            device_serial, 
            infra_metadata.get("org_id"), 
            infra_metadata.get("venue_id"), 
            infra_metadata.get("infra_id"), 
            payload.get("log_type"), 
            payload.get("type"), 
            payload.get("severity"), 
            payload.get("uuid"), 
            payload.get("log") if payload.get("type") == "log" else payload.get("loglines") if payload.get("type") == "crashlog" else payload.get("info") if payload.get("type") == "rebootlog" else None
        ]
        dbquery = f"insert into device_logs ({','.join(query_key)}) values ({','.join(['%s']*len(query_value))})"
        dbparams = tuple(query_value)
        self.database_client.single_store_to_database(dbquery, dbparams)
        self.database_client.connection.commit()
        logger.info(f"Device logs inserted successfully for device serial: {device_serial} for event type: {payload.get('type')}")

    def process_ue_events(
        self, 
        topic: str,
        payload: dict, 
        infra_metadata: dict, 
        event_metadata_json: dict, 
        event_type: str
    ) -> None:
        # Early validation and data extraction
        inner_payload = payload.get("payload", {})
        if not inner_payload.get("client"):
            logger.warning(f"UE Event | Missing client MAC in payload for event {event_type}")
            return
        timestamp = datetime_utils.epoch_to_utc(payload["timestamp"])

        # Handle client.leave events - populate missing data
        if event_type.lower() == "client.leave":
            self.client_service.populate_client_leave_data(inner_payload, payload, infra_metadata)

        # Build base event details
        event_details = self.client_service.build_base_client_event_details(payload, inner_payload, infra_metadata, event_metadata_json, timestamp, event_type)

        # Add AAA details
        aaa_details = self.client_service.build_aaa_details(inner_payload, event_type)
        event_details.update(aaa_details)
        # Validate event if required
        should_skip_validation = event_type in UEEventConstants.SKIP_VALIDATION_EVENTS
        should_skip_realtime = event_type in UEEventConstants.SKIP_REALTIME_EVENTS
        
        event_details, is_event_valid = ([event_details, True] if should_skip_validation else self.client_service.validate_userdevice_event(event_details))

        # Generate event query only if event is valid
        ue_event_querypart = ([None, None] if not is_event_valid else query_generator_service.client_event_query(event_details))
        # Generate database queries with optimized conditions
        ue_realtime_querypart = ([None, None] if should_skip_realtime else query_generator_service.client_realtime_query(event_details))

        # Process IP mapping for client.join events
        if is_event_valid and event_type.lower() == "client.join":
            event_description = self.generate_events_description(
            event_type, 
            ap_events_json.get(event_type, {}) if topic == "device_event_queue" else cloud_events_json.get(event_type, {}), 
            inner_payload
            )

            self.client_service.process_client_ip_mapping(event_description, event_details, inner_payload, event_metadata_json)
            if event_details.get("pan_id"):
                update_pan_query = "UPDATE pan SET last_login = %s WHERE pan_id = %s"
                update_pan_params = (event_details.get("timestamp"), event_details.get("pan_id"))
                self.database_client.single_store_to_database(update_pan_query, update_pan_params)
                self.database_client.connection.commit()
                logger.debug(f"PAN last_login updated | pan_id: {event_details.get('pan_id')}")

            if event_details.get("psk_id"):
                update_psk_query = "UPDATE pan_passphrases SET last_used_at = %s WHERE passphrase_id = %s"
                update_psk_params = (event_details.get("timestamp"), event_details.get("psk_id"))
                self.database_client.single_store_to_database(update_psk_query, update_psk_params)
                self.database_client.connection.commit()
                logger.debug(f"PSK last_used_at updated | psk_id: {event_details.get('psk_id')}")

        # Stale client.join: realtime query clears is_stale via ON CONFLICT update.
        # Skip timeline insert and websocket — transparent to customer during CGW restart window.
        is_stale_client_join = event_type.lower() == "client.join" and bool(event_details.get("is_stale"))
        if is_stale_client_join:
            logger.info(f"UE Event | client.join on stale client — skipping timeline and websocket | mac: {event_details.get('mac')} | device: {event_details.get('device_serial')}")

        # Execute database operations with error handling
        ue_event_query, ue_event_params = ue_event_querypart
        realtime_ue_query, realtime_ue_params = ue_realtime_querypart

        # Execute event query (timeline) — skip for stale client.join
        if not is_stale_client_join and ue_event_params and len(ue_event_params) > 0:
            self.database_client.single_store_to_database(ue_event_query, ue_event_params)

        # Execute realtime query — always runs, clears is_stale via ON CONFLICT
        if is_event_valid and realtime_ue_params and len(realtime_ue_params) > 0:
            self.database_client.single_store_to_database(realtime_ue_query, realtime_ue_params)

        # Commit all changes
        self.database_client.connection.commit()

        # Send websocket notification — skip for stale client.join
        if is_event_valid and not is_stale_client_join:
            self.websocket_service.send_websocket_payload(event_details, infra_metadata)

        logger.debug(f"UE Event | Type: {event_type} | Client: {event_details.get('mac')} | Valid: {is_event_valid} | Stale: {is_stale_client_join} | Processed successfully")


    def process_ue_ban_events(
        self, 
        payload: dict, 
        event_metadata_json: dict, 
        event_type: str
    ) -> None:
        # Early validation
        if not payload.get("mac"):
            logger.warning(f"UE Ban Event | Missing MAC address in payload for event {event_type}")
            return

        if not payload.get("org_id"):
            logger.warning(f"UE Ban Event | Missing org_id in payload for event {event_type}")
            return

        # Extract core data
        inner_payload = payload.get("payload", {})
        timestamp = datetime_utils.epoch_to_utc(payload["timestamp"])

        # Build event details
        event_details = self.client_service.build_ban_event_details(payload, inner_payload, timestamp, event_metadata_json, event_type)

        # Generate database query
        ue_event_querypart = query_generator_service.client_event_query(event_details)
        ue_event_query, ue_event_params = ue_event_querypart

        # Execute database operation
        if ue_event_params and len(ue_event_params) > 0:
            self.database_client.single_store_to_database(ue_event_query, ue_event_params)
            self.database_client.connection.commit()

            logger.debug(f"UE Ban Event | Type: {event_type} | MAC: {event_details.get('mac')} | Org: {event_details.get('org_id')} | Processed successfully")
        else:
            logger.warning(f"UE Ban Event | No valid parameters generated for event {event_type}")

    def _build_base_event_details(
        self, 
        payload: dict, 
        inner_payload: dict, 
        event_metadata_json: dict, 
        timestamp: datetime
    ) -> dict:
        """Build base event details dictionary for general events."""
        return {
            "timestamp": timestamp,
            "payload": json.dumps(inner_payload),
            "event_type": event_metadata_json.get("event_type"),
            "display_name": event_metadata_json.get("display_name"),
            "source": event_metadata_json.get("source"),
            "impact": event_metadata_json.get("impact"),
        }

    def _process_venue_events(
        self, 
        payload: dict, 
        event_details: dict
        ) -> tuple:
        """Process events for multiple venues with optimized venue data retrieval."""
        orgs = payload.get("orgs", [])
        if not orgs:
            return None, None

        # Collect all venue IDs efficiently
        venue_list = []
        for org_data in orgs:
            venue_list.extend(org_data.get("venues", []))

        if not venue_list:
            return None, None
        # Single database query for all venues
        venue_query = 'SELECT venue_id, name FROM "Venue" WHERE venue_id = ANY(%s)'
        venue_query_result = self.database_client.get_database_data(venue_query, (venue_list,))

        # Build venue event details efficiently
        venue_event_details = []
        base_payload = json.loads(event_details["payload"])

        for venue_id, venue_name in venue_query_result:
            venue_obj = event_details.copy()
            venue_obj["device_serial"] = None
            venue_obj["venue_id"] = venue_id

            # Update payload with venue info
            venue_payload = base_payload.copy()
            venue_payload.update({"venue_id": venue_id, "venue_name": venue_name})
            venue_obj["payload"] = json.dumps(venue_payload)

            venue_event_details.append(venue_obj)

        # Generate query for all venue events
        event_querypart = query_generator_service.events_query(venue_event_details, True)
        return event_querypart[0], event_querypart[1]

    def _should_trigger_webhook(
        self, 
        event_response: list, 
        topic: str, 
        event_type: str
    ) -> bool:
        """Determine if webhook should be triggered based on event type and topic."""
        if not event_response:
            return False

        cloud_webhook_condition = topic == "cloud_event_queue" and event_type != "shasta.infra_disable"
        # device_webhook_condition = topic == "device_event_queue" and event_type in UEEventConstants.DEVICE_WEBHOOK_EVENTS
        device_webhook_condition = topic in ("device_event_queue", "infra_realtime") and event_type in UEEventConstants.DEVICE_WEBHOOK_EVENTS

        return cloud_webhook_condition or device_webhook_condition

    def _process_webhook_only_event(
        self, 
        event_details: dict, 
        inner_payload: dict, 
        timestamp: datetime, 
        event_type: str, 
        topic: str, 
        firmware_version: str, 
        dhcp_vsi: str, 
        schedule_id: str
    ) -> bool:
        """Process events that only require webhook sending."""
        try:

            event_description = self.generate_events_description(
                event_type, 
                ap_events_json.get(event_type, {}) if topic in ("device_event_queue", "infra_realtime") else cloud_events_json.get(event_type, {}), 
                inner_payload
            )
            org_id, webhook_json = (self.webhooks_service.generate_events_webhook_json_payload(event_details.get("venue_id"), event_details.get("device_serial"), timestamp, event_type, inner_payload, topic, event_details.get("display_name"), event_details.get("impact"), firmware_version, dhcp_vsi, schedule_id, event_description))

            if org_id and webhook_json:
                self.webhooks_service.send_webhook_payload(org_id, webhook_json, event_type)
                return True
            return False

        except Exception as e:
            logger.error(f"Events | Webhook processing failed for {event_type}: {e}")
            return False

    def process_standard_events(
        self, 
        payload: dict,
        infra_context: dict,
        event_metadata_json: dict,
    ) -> None:
        # Extract core data
        inner_payload = payload.get("payload", {})
        timestamp = datetime_utils.epoch_to_utc(payload["timestamp"])
        event_type = event_metadata_json.get("event_type")
        topic = event_metadata_json.get("topic")

        if event_type in ('shasta.firmware_schedule_created', 'shasta.firmware_schedule_started', 'shasta.firmware_schedule_finished'):
            event_description = self.generate_events_description(
                event_type,
                # ap_events_json.get(event_type, {}) if topic == "device_event_queue" else cloud_events_json.get(event_type, {}),
                ap_events_json.get(event_type, {}) if topic in ("device_event_queue", "infra_realtime") else cloud_events_json.get(event_type, {}),
                inner_payload
            )

            org_id, webhook_json = self.webhooks_service.generate_schedule_webhook_json_payload(timestamp, event_type, inner_payload, topic, event_metadata_json.get("display_name"), event_metadata_json.get("impact"), event_description)
            if org_id and webhook_json:
               self.webhooks_service.send_webhook_payload(org_id, webhook_json, event_type)
            return

        # Build base event details
        event_details = self._build_base_event_details(payload, inner_payload, event_metadata_json, timestamp)

        # Extract optional parameters
        firmware_version = payload.get("firmware_version")
        schedule_id = payload.get("schedule_id")
        device_serial = payload.get("serial")
        dhcp_vsi = infra_context.get("dhcp_vsi")

        event_query = None
        event_params = None

        try:
            if payload.get("serial"):
                infra_metadata = infra_context.get("infra_metadata")
                # Process device-specific events
                event_details.update(
                    {
                        "org_id": infra_metadata.get("org_id"),
                        "venue_id": infra_metadata.get("venue_id"),
                        "device_serial": device_serial,
                    }
                )

                # Handle webhook-only events
                if event_type in UEEventConstants.WEBHOOK_ONLY_EVENTS:
                    self._process_webhook_only_event(event_details, inner_payload, timestamp, event_type, topic, firmware_version, dhcp_vsi, schedule_id)
                    return

                # Generate query for device events
                event_querypart = query_generator_service.events_query(event_details)
                event_query, event_params = event_querypart

            elif payload.get("orgs"):
                # Process venue/organization events
                dhcp_vsi = None
                event_query, event_params = self._process_venue_events(payload, event_details)

            # Execute database operations if we have valid parameters
            if event_params and len(event_params) > 0:
                event_response = self.database_client.bulk_store_to_database(event_query, event_params)
                self.database_client.connection.commit()

                if payload.get("serial"):
                    # Send websocket notifications
                    self.websocket_service.send_websocket_payload(event_details, infra_metadata)
                    notification_payload = {
                        "code": event_type,
                        "type": "event",
                        "impact": event_details.get("impact"),
                        "timestamp": timestamp,
                    }
                    self.websocket_service.push_notification_payload(device_serial, infra_metadata, notification_payload)
                # Process webhooks if required
                if self._should_trigger_webhook(event_response, topic, event_type):
                    for inserted_row in event_response:
                        if inserted_row:
                            try:
                                event_description = self.generate_events_description(
                                    event_type, 
                                    # ap_events_json.get(event_type, {}) if topic == "device_event_queue" else cloud_events_json.get(event_type, {}), 
                                    ap_events_json.get(event_type, {}) if topic in ("device_event_queue", "infra_realtime") else cloud_events_json.get(event_type, {}), 

                                    inner_payload
                                )                                
                                org_id, webhook_json = (self.webhooks_service.generate_events_webhook_json_payload(inserted_row[3], inserted_row[4], inserted_row[1], inserted_row[6], inserted_row[5], topic, inserted_row[7], inserted_row[9], firmware_version, dhcp_vsi, schedule_id, event_description))
                                if org_id and webhook_json:
                                    self.webhooks_service.send_webhook_payload(org_id, webhook_json, inserted_row[6])
                            except Exception as e:
                                logger.warning(f"Events | Webhook generation failed for row: {e}")

            logger.debug(f"Events | Type: {event_type} | Device: {device_serial} | Processed successfully")

        except Exception as e:
            logger.error(f"Events | Processing error for event {event_type}: {e}")
            try:
                self.database_client.connection.rollback()
            except Exception:
                pass
            raise
