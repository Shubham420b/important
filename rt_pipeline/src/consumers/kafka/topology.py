import json
import pytz
from datetime import datetime, timedelta
from typing import Dict, Any

from src.services import query_generator_service
from src.services.alerts_service import AlertsService
from src.services.client_service import ClientService
from src.services.tickets_service import TicketsService
from src.services.infrastructure_service import InfrastructureService
from src.services.kafka_service import KafkaService
from src.services.redis_service import RedisService
from src.services.database_service import DatabaseService
from src.services.webhooks_service import WebhooksService
from src.services.websocket_service import WebsocketService
from src.utils import datetime_utils
from src.utils.logger import LoggerService
from src.utils.exceptions import CustomException
from src.core.vendor_lookup import LookupMAC
from src.config.supported_events import ap_events_json, cloud_events_mapping, cloud_events_json
from src.services.client_service import UEEventConstants

logger = LoggerService().get_logger(__name__, "/topology/topologyModule")


class PayloadValidator:
    """Handles validation of different types of payloads"""

    REQUIRED_FIELDS = {
        "base_controller": {"payload": "Payload JSON not found in controller message"}
    }

    FIELD_NAME_MAPPING = {
        "type": "notification_type",
        "org_id": "organization_id",
        "venue_id": "venue_id",
        "severity": "severity",
        "message": "notification_message",
        "timestamp": "timestamp",
    }

    @staticmethod
    def validate_payload(payload: Dict[str, Any], payload_type: str) -> None:
        required_fields = PayloadValidator.REQUIRED_FIELDS[payload_type]
        for field, error_message in required_fields.items():
            if not payload.get(field):
                raise CustomException(f"{error_message}")


class TopologyDataProcessor(CustomException):
    def __init__(
        self,
        database_client: DatabaseService,
        redis_client: RedisService,
        kafka_client: KafkaService,
        infra_service: InfrastructureService,
        webhooks_service: WebhooksService,
        websocket_service: WebsocketService,
    ) -> None:
        self.database_client = database_client
        self.redis_client = redis_client
        self.kafka_client = kafka_client
        self.infra_service = infra_service
        self.webhooks_service = webhooks_service
        self.websocket_service = websocket_service
        
        # Initialize client service for UE event processing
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
        
        logger.debug(f"Event type: {event_type}, Event metadata: {metadata}, event_metadata_json: {event_metadata_json}, Events description template: {description_template}")
        return description_template


    def _parse_cloud_header(self, cloud_header_str: str) -> Dict[str, Any]:
        """Parse cloud-header string and extract org_id and venue_id"""
        try:
            if cloud_header_str:
                cloud_header = json.loads(cloud_header_str)
                return {
                    "org_id": cloud_header.get("shasta-org"),
                    "venue_id": cloud_header.get("shasta-venue"),
                    "infra_id": cloud_header.get("shasta-infra")
                }
        except (json.JSONDecodeError, TypeError) as e:
            logger.warning(f"Failed to parse cloud-header: {e}")
        return {"org_id": None, "venue_id": None, "infra_id": None}
    
    def _convert_topology_to_event_format(self, message: Dict[str, Any], device_serial: str, standardized_event_type: str) -> Dict[str, Any]:
        """Convert topology payload format to event payload format"""
        
        # Convert AAA data from topology format to event format
        aaa_data = message.get("aaa_data")
        converted_aaa = {}
        
        if aaa_data:
            converted_aaa = {
                "aaa_port": aaa_data.get("aaa_port"),
                "aaa_server": aaa_data.get("aaa_server"),
                "aaa_rtt": aaa_data.get("aaa_rtt"),
                "aaa_username": aaa_data.get("aaa_username"),
                "aaa_replymsg": aaa_data.get("aaa_replymsg"),
                "aaa_radius_attributes": aaa_data.get("aaa_radius_attributes", [])
            }
        
        # Build base payload structure
        converted_payload = {
            "client": message.get("client", "").replace("-", ":"),  # Convert MAC format
            "connection_type": message.get("connection_type", "wireless")
        }
        
        # Add port parameters based on connection type and event type        
        if message.get("type") == "client_migrate":
            port_params = {
                "ssid": message.get("ssid"),
                "band": message.get("band"),
                "channel": message.get("channel"),
                "channel_width": message.get("channel_width"),  # Note: different field name
                "rssi": message.get("rssi"),
                "vlan_id": message.get("vlan_id")
            }
        else:
            port_params = message.get("port_params", {})

        if message.get("type") == "client_migrate":
            source_data = message.get("source_data", {})
            source_payload = {
                "cloud_header": source_data.get("cloud-header", ""),
                "parsed_cloud_header": self._parse_cloud_header(source_data.get("cloud-header", "")),
                "connection_type": source_data.get("connection_type", "wireless"),
                "ssid": source_data.get("ssid"),
                "band": source_data.get("band"),
                "channel": source_data.get("channel"),
                "channel_width": source_data.get("channel_width"),
                "rssi": source_data.get("rssi"),
                "vlan_id": source_data.get("vlan_id"),
                "port_name": source_data.get("port_name"),
                "aaa_data": source_data.get("aaa_data", {}),
                "aaa_server": source_data.get("aaa_server"),
                "aaa_port": source_data.get("aaa_port"),
                "aaa_rtt": source_data.get("aaa_rtt"),
                "aaa_username": source_data.get("aaa_username"),
                "aaa_replymsg": source_data.get("aaa_replymsg"),
                "aaa_radius_attributes": source_data.get("aaa_radius_attributes", [])
            }
        else:
            source_payload = {}

        if message.get("connection_type") == "wireless":
            converted_payload.update({
                "ssid": port_params.get("ssid"),
                "band": port_params.get("band"),
                "channel": port_params.get("channel"),
                "chwidth": port_params.get("channel_width"),  # Note: different field name
                "rssi": port_params.get("rssi"),
                "vlan_id": port_params.get("vlan_id")
            })
        elif message.get("connection_type") == "wired":
            converted_payload.update({
                "port_name": port_params.get("port_name")
            })
        
        # Add AAA data if present
        if converted_aaa:
            converted_payload.update(converted_aaa)
        
        # Return the full event structure
        return {
            "type": standardized_event_type,
            "serial": device_serial,
            "timestamp": message.get("timestamp"),
            "topic": "topology",
            "event_type": standardized_event_type,
            "method": "cgw_event",
            "payload": converted_payload,
            "cloud-header": message.get("cloud-header"),
            "source_payload": source_payload
        }
    
    def _process_ue_events(
        self,
        topic: str,
        message: Dict[str, Any],
    ) -> None:
        """Process UE events (client_join, client_leave, client_migrate) similar to notification.py"""
        try:
            logger.info(f"Topology | Processing UE events {message}")
            
            # Extract basic event information
            event_type = message.get("type")
            if not event_type:
                logger.warning("Topology | Missing event type in message")
                return
            
            # Map event types to standard format
            event_type_mapping = {
                "client_join": "client.join",
                "client_leave": "client.leave", 
                "client_migrate": "client.migrate"
            }
            
            standardized_event_type = event_type_mapping.get(event_type)
            if not standardized_event_type:
                logger.warning(f"Topology | Unsupported event type: {event_type}")
                return
                        
            # Get infrastructure device serial from infra_group_infra or infra_group_infra_device
            device_serial = (message.get("infra_group_infra") or message.get("infra_group_infra_device", "")).lower()
            
            if not device_serial:
                logger.warning("Topology | Missing device serial in topology event")
                return
            device_serial = device_serial.replace("-", "")
            # Get infrastructure context
            infra_context = self.infra_service.get_infrastructure_context(device_serial)
            if infra_context is None:
                logger.debug(f"Topology | Infrastructure not supported for device: {device_serial}")
                return
            
            infra_metadata = infra_context.get("infra_metadata", {})
            infra_category = 'Switch' if infra_metadata.get("infra_category") is not None and int(infra_metadata.get("infra_category")) == 2 else 'AP'
            infra_type_id = int(infra_metadata.get("infra_type_id")) if infra_metadata.get("infra_type_id") else None
            infra_org_type_id = infra_context.get("infra_org_type_id")
            is_infra_enabled_in_system = infra_context.get("is_infra_enabled")
            
            # Filter out virtual warehouse events
            if infra_org_type_id == 4:
                logger.debug("Topology | Discarding event for virtual warehouse infrastructure")
                return
            
            # Filter out disabled infrastructure events
            if is_infra_enabled_in_system == False:
                logger.debug("Topology | Discarding event for disabled infrastructure")
                return
            
            # Convert timestamp
            timestamp = datetime_utils.epoch_to_utc(message.get("timestamp"))
            if not timestamp:
                logger.warning("Topology | Invalid or missing timestamp")
                return
            if message.get("connection_type") == "wired" and standardized_event_type.lower() in ["client.join", "client.leave"]  and infra_category == 'AP':
                logger.debug("Topology | Ignoring wired client join/leave events for AP")
                return
            # Convert topology payload to event format
            normalized_payload = self._convert_topology_to_event_format(message, device_serial, standardized_event_type)
            print("----------------------", normalized_payload)
            
            # Get event metadata for the standardized event type
            event_metadata_json = ap_events_json.get(standardized_event_type, {}).copy()
            if not event_metadata_json:
                logger.warning(f"Topology | No metadata found for event type: {standardized_event_type}")
                return
            
            # Update event metadata to indicate topology source
            event_metadata_json.update({
                "source": "AP",
                "topic": "topology",
                "event_type": standardized_event_type
            })
            
            logger.info(f"Topology | Processing {standardized_event_type} event for client {message.get('client')} on device {device_serial}")
                        
            # Early validation and data extraction
            inner_payload = normalized_payload.get("payload", {})
            if not inner_payload.get("client"):
                logger.warning(f"UE Event | Missing client MAC in payload for event {standardized_event_type}")
                return
            
            # Handle client.leave events - populate missing data
            if standardized_event_type.lower() == "client.leave":
                self.client_service.populate_client_leave_data(inner_payload, normalized_payload, infra_metadata)

            # Build base event details
            event_details = self.client_service.build_base_client_event_details(
                normalized_payload, inner_payload, infra_metadata, event_metadata_json, timestamp, standardized_event_type
            )

            # Add AAA details
            aaa_details = self.client_service.build_aaa_details(inner_payload, standardized_event_type)
            event_details.update(aaa_details)
            
            # Validate event if required
            should_skip_validation = standardized_event_type in UEEventConstants.SKIP_VALIDATION_EVENTS
            should_skip_realtime = standardized_event_type in UEEventConstants.SKIP_REALTIME_EVENTS
            
            event_details, is_event_valid = (
                [event_details, True] if should_skip_validation 
                else self.client_service.validate_userdevice_event(event_details)
            )

            # Generate event query only if event is valid
            ue_event_querypart = (
                [None, None] if not is_event_valid 
                else query_generator_service.client_event_query(event_details)
            )
            
            # Generate database queries with optimized conditions
            ue_realtime_querypart = (
                [None, None] if should_skip_realtime 
                else query_generator_service.client_realtime_query(event_details)
            )

            # Process IP mapping for client.join events
            if is_event_valid and standardized_event_type.lower() == "client.join":
                event_description = self.generate_events_description(
                event_type, 
                ap_events_json.get(event_type, {}) if topic == "device_event_queue" else cloud_events_json.get(event_type, {}), 
                inner_payload
                )
                self.client_service.process_client_ip_mapping(event_description, event_details, inner_payload, event_metadata_json)
                if event_details.get("pan_id"):
                    logger.debug("Updating PAN last_login timestamp")
                    update_pan_query = "UPDATE pan SET last_login = %s WHERE pan_id = %s"
                    update_pan_params = (event_details.get("timestamp"), event_details.get("pan_id"))
                    self.database_client.single_store_to_database(update_pan_query, update_pan_params)
                    self.database_client.connection.commit()
                    logger.debug(f"PAN last_login timestamp updated for PAN ID: {event_details.get('pan_id')}")

                if event_details.get("psk_id"):
                    logger.debug("Updating PSK last used at timestamp")
                    update_psk_query = "UPDATE pan_passphrases SET last_used_at = %s WHERE passphrase_id = %s"
                    update_psk_params = (event_details.get("timestamp"), event_details.get("psk_id"))
                    self.database_client.single_store_to_database(update_psk_query, update_psk_params)
                    self.database_client.connection.commit()
                    logger.debug(f"PSK last_used_at timestamp updated for PSK ID: {event_details.get('psk_id')}")


            # Execute database operations with error handling
            ue_event_query, ue_event_params = ue_event_querypart
            realtime_ue_query, realtime_ue_params = ue_realtime_querypart

            # Execute event query
            if ue_event_params and len(ue_event_params) > 0:
                self.database_client.single_store_to_database(ue_event_query, ue_event_params)

            # Execute realtime query
            if is_event_valid and realtime_ue_params and len(realtime_ue_params) > 0:
                self.database_client.single_store_to_database(realtime_ue_query, realtime_ue_params)

            # Commit all changes
            self.database_client.connection.commit()

            # Send websocket notification only for valid events
            if is_event_valid:
                self.websocket_service.send_websocket_payload(event_details, infra_metadata)

            logger.info(f"Topology | Successfully processed {standardized_event_type} event for client {message.get('client')}")
            logger.debug(f"UE Event | Type: {standardized_event_type} | Client: {event_details.get('mac')} | Valid: {is_event_valid} | Processed successfully")
            
        except CustomException as cus_err:
            logger.error(f"Topology | CustomError processing UE event: {cus_err}")
            self.database_client.connection.rollback()
        except KeyError as key_err:
            logger.error(f"Topology | KeyError processing UE event: {key_err}")
            self.database_client.connection.rollback()
        except Exception as err:
            logger.error(f"Topology | Error processing UE event: {err}")
            self.database_client.connection.rollback()
    
    def process_payload(
        self,
        topic: str,
        message: Dict[str, Any],
    ) -> None:
        try:
            logger.info(f"Topology | Processing payload {message} for topic: {topic}")
            self._process_ue_events(topic, message)
        except CustomException as cus_err:
            logger.error(f"Topology | CustomError processing UE event: {cus_err}")
        except KeyError as key_err:
            logger.error(f"Topology | KeyError processing UE event: {key_err}")
        except Exception as err:
            logger.error(f"Topology | Error processing UE event: {err}")
        finally:
            return True
        
        

