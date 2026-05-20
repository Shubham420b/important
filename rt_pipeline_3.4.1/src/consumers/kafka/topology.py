import json
import uuid
import pytz
from collections import OrderedDict
from datetime import datetime, timedelta
from typing import Dict, Any

from src.config.kafka_config import CGW_CNC_TOPIC

TOPOMAP_SKIP_SEQ_TYPES = {"infrastructure_group_topomap_graph"}
TOPOMAP_SEQ_STATE_MAXLEN = 10000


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
from src.services.venue_service import VenueService
from src.services.connection_service import ConnectionService
from src.utils import datetime_utils
from src.utils.logger import LoggerService
from src.utils.exceptions import CustomException
from src.core.vendor_lookup import LookupMAC
from src.config.supported_events import ap_events_json, cloud_events_mapping, cloud_events_json
from src.services.client_service import UEEventConstants
from src.consumers.kafka.shard_startup import ShardStartupDataProcessor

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
        venue_service: VenueService = None,
    ) -> None:
        self.database_client = database_client
        self.redis_client = redis_client
        self.kafka_client = kafka_client
        self.infra_service = infra_service
        self.webhooks_service = webhooks_service
        self.websocket_service = websocket_service
        self.venue_service = venue_service
        self._topo_last_seq: OrderedDict = OrderedDict()

        # Initialize client service for UE event processing
        self.client_service = ClientService(
            self.database_client,
            self.redis_client,
            self.webhooks_service,
            self.websocket_service
        )

        # Initialize connection service for CGW infra join/leave events from topology topic
        self.connection_service = ConnectionService(
            self.database_client,
            self.redis_client,
            self.kafka_client,
            self.infra_service,
            self.webhooks_service,
            self.websocket_service,
            self.venue_service
        )

        # Initialize shard startup processor for cgw_startup_group_notification events
        self.shard_startup_processor = ShardStartupDataProcessor(
            self.database_client,
            self.kafka_client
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
        
        # logger.debug(f"Event | type: {event_type} | metadata: {metadata} | event_json: {event_metadata_json}")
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
            "connection_type": message.get("connection_type", "wireless"),
            "ipaddress": message.get("ipaddress","")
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
                "vlan_id": port_params.get("vlan_id"),
                "cloud-id": port_params.get("network_id")
            })
        elif message.get("connection_type") == "wired":
            converted_payload.update({
                "port_name": port_params.get("port_name"),
                "vlan_id": port_params.get("vlan_id")
            })
        
        # Add AAA data if present
        if converted_aaa:
            converted_payload.update(converted_aaa)
        
        # Add disconnect reason if present for client.leave events
        if message.get("disconnect_reason"):
            converted_payload["disconnect_reason"] = message.get("disconnect_reason")

        # Add pan and psk id if present
        if message.get("pan_id"):
            converted_payload["pan_id"] = message.get("pan_id")
        if message.get("psk_id"):
            converted_payload["psk_id"] = message.get("psk_id")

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
            # if message.get("connection_type") == "wired" and standardized_event_type.lower() in ["client.join", "client.leave"]  and infra_category == 'AP':
            #     logger.debug("Topology | Ignoring wired client join/leave events for AP")
            #     return
            # Convert topology payload to event format
            normalized_payload = self._convert_topology_to_event_format(message, device_serial, standardized_event_type)
            logger.debug(f"Normalized topology payload: {normalized_payload}")
            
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

            logger.debug(f"Topology | Processing client event | type:{standardized_event_type} | device: {device_serial} | client: {message.get('client')}")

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
            
            # Handle switch data for wired clients on switches (only for topology events)
            is_wired_client_join = standardized_event_type.lower() == "client.join" and event_details.get("client_type") == "wired"
            is_wired_client_leave = standardized_event_type.lower() == "client.leave" and event_details.get("client_type") == "wired"
            if infra_category.lower() == "switch" and is_wired_client_join:
                event_details["switches"] = json.dumps([
                    {
                    "port": normalized_payload.get("payload", {}).get("port_name") if normalized_payload.get("payload", {}).get("port_name") else None,
                    "vlan": event_details["vlan"],
                    "infra_id": infra_metadata.get("infra_id"),
                    "mac_address": device_serial,
                    "last_connected": str(timestamp)
                    }
                ])
            
            if infra_category.lower() == "ap" and is_wired_client_join:
                event_details["port"] = normalized_payload.get("payload", {}).get("port_name")

            # Check if port name is not LAN* for wired client join/leave events for APs, if yes then skip processing as these are likely to be events from AP's  port which are not relevant for client events
            if infra_category.lower() == "ap" and (is_wired_client_join or is_wired_client_leave):
                port_name = normalized_payload.get("payload", {}).get("port_name", "")
                if not port_name.upper().startswith("LAN"):
                    logger.debug(f"Topology | Ignoring wired client join/leave event for AP with port name {port_name}")
                    return
                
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

                # Webhook for first-time connected client
                if event_details.get("is_first_time_client"):
                    try:
                        client_join_metadata = ap_events_json.get("client.join", {})
                        first_time_description = self.generate_events_description(
                            "client.join", client_join_metadata, inner_payload
                        )
                        wh_org_id, wh_payload = self.webhooks_service.generate_events_webhook_json_payload(
                            infra_metadata.get("venue_id"),
                            device_serial,
                            timestamp,
                            "client.join",
                            inner_payload,
                            "device_event_queue",
                            client_join_metadata.get("display_name", "Client Connected"),
                            client_join_metadata.get("impact", "Minor"),
                            None, None, None,
                            first_time_description,
                        )
                        if wh_org_id and wh_payload:
                            wh_payload["payload"]["client"] = {
                                "mac": event_details.get("mac"),
                                "vendor": event_details.get("vendor"),
                                "ssid": event_details.get("ssid"),
                                "band": event_details.get("band"),
                                "connection_type": event_details.get("client_type"),
                                "ipaddress": inner_payload.get("ipaddress"),
                            }
                            self.webhooks_service.send_webhook_payload(wh_org_id, wh_payload, "client.join")
                            logger.info(f"Topology | first-time client webhook sent | mac: {event_details.get('mac')} | device: {device_serial}")
                    except Exception as wh_err:
                        logger.error(f"Topology | failed to send first-time client webhook: {wh_err}")


            # Stale client.join: realtime query clears is_stale via ON CONFLICT update.
            # Skip timeline insert and websocket — transparent to customer during CGW restart window.
            is_stale_client_join = standardized_event_type.lower() == "client.join" and bool(event_details.get("is_stale"))
            if is_stale_client_join:
                logger.info(f"Topology | client.join on stale client — skipping timeline and websocket | mac: {event_details.get('mac')} | device: {device_serial}")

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

            logger.info(f"Topology | type: {standardized_event_type} | device: {device_serial} | client: {event_details.get('mac')} | valid: {is_event_valid} | stale: {is_stale_client_join} | processed")
            
        except CustomException as cus_err:
            logger.error(f"Topology | CustomError processing UE event: {cus_err}")
            self.database_client.connection.rollback()
        except KeyError as key_err:
            logger.error(f"Topology | KeyError processing UE event: {key_err}")
            self.database_client.connection.rollback()
        except Exception as err:
            logger.error(f"Topology | Error processing UE event: {err}")
            self.database_client.connection.rollback()
    
    def _process_infra_connection_events(
        self,
        message: Dict[str, Any],
    ) -> None:
        """Process topomap_infra_join and topomap_infra_leave events from topology topic (CGW mode)."""
        try:
            logger.info(f"Topology | Processing infra connection event: {message.get('type')} for {message.get('infra_group_infra')}")
            self.connection_service.process_payload(message, is_cgw_enabled=True)
        except CustomException as cus_err:
            logger.error(f"Topology | CustomError processing infra connection event: {cus_err}")
        except KeyError as key_err:
            logger.error(f"Topology | KeyError processing infra connection event: {key_err}")
        except Exception as err:
            logger.error(f"Topology | Error processing infra connection event: {err}")

    def _track_sequence(self, partition: int, infra_group_id: int, seq: int, msg_type: str) -> None:
        """Detect sequence gaps per (partition, infra_group_id) and trigger topomap regeneration."""
        if msg_type in TOPOMAP_SKIP_SEQ_TYPES:
            return

        key = (partition, infra_group_id)

        if key not in self._topo_last_seq:
            self._topo_last_seq[key] = seq
            if len(self._topo_last_seq) > TOPOMAP_SEQ_STATE_MAXLEN:
                self._topo_last_seq.popitem(last=False)
            return

        last = self._topo_last_seq[key]

        if seq == last + 1:
            self._topo_last_seq[key] = seq
        elif seq <= last:
            pass  # duplicate or replay
        else:
            logger.warning(
                f"Topology | SEQ GAP detected: partition={partition}, infra_group_id={infra_group_id}, "
                f"expected={last + 1}, got={seq}, missing={list(range(last + 1, seq))}"
            )
            self._topo_last_seq[key] = seq
            self._trigger_topomap_generate(partition, infra_group_id)

    def _trigger_topomap_generate(self, partition: int, infra_group_id: int) -> None:
        """Produce a topomap regeneration request to the CNC topic."""
        try:
            consumer = self.kafka_client.consumer
            member_id = consumer.memberid() if consumer else "unknown"
            payload = {
                "type": "infrastructure_group_topomap_generate",
                "infra_group_id": infra_group_id,
                "uuid": str(uuid.uuid4()),
                "consumer_metadata": {
                    "sender_partition": partition,
                    "sender_id": member_id
                }
            }
            self.kafka_client.send_to_kafka(
                CGW_CNC_TOPIC,
                json.dumps(payload),
                message_key=infra_group_id
            )
            logger.info(
                f"Topology | Topomap generate request sent: infra_group_id={infra_group_id}, "
                f"partition={partition}, uuid={payload['uuid']}"
            )
        except Exception as err:
            logger.error(f"Topology | Failed to send topomap generate request: {err}")

    def process_payload(
        self,
        topic: str,
        message: Dict[str, Any],
        partition: int = -1,
    ) -> None:
        try:
            event_type = message.get("type")
            if event_type in TOPOMAP_SKIP_SEQ_TYPES:
                logger.debug(f"Topology | topic: {topic} | type: {event_type} | infra_group_id: {message.get('infra_group_id')} | seq: {message.get('sequence_number')} | skipped")
            else:
                logger.info(f"Topology | topic: {topic} | type: {event_type} | infra_group_id: {message.get('infra_group_id')} | seq: {message.get('sequence_number')} | payload: {message}")

            infra_group_id = message.get("infra_group_id")
            seq = message.get("sequence_number")
            if infra_group_id is not None and seq is not None:
                self._track_sequence(partition, infra_group_id, seq, event_type)

            if event_type == "cgw_startup_group_notification":
                self.shard_startup_processor.process_payload(message)
            else:
                # NOTE: topomap_infra_join/leave temporarily moved back to connection consumer.
                # Will be re-enabled here in a future release.
                # if event_type in ("topomap_infra_join", "topomap_infra_leave"):
                #     self._process_infra_connection_events(message)
                # else:
                self._process_ue_events(topic, message)
        except CustomException as cus_err:
            logger.error(f"Topology | CustomError processing UE event: {cus_err}")
        except KeyError as key_err:
            logger.error(f"Topology | KeyError processing UE event: {key_err}")
        except Exception as err:
            logger.error(f"Topology | Error processing UE event: {err}")
        finally:
            return True
        
        

