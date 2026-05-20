import json
import os
import platform
import pytz
from datetime import datetime, timedelta
from typing import Dict, Any

from src.services import query_generator_service
from src.services.alerts_service import AlertsService
from src.services.events_service import EventsService
from src.services.tickets_service import TicketsService
from src.services.infrastructure_service import InfrastructureService
from src.services.kafka_service import KafkaService
from src.services.redis_service import RedisService
from src.services.database_service import DatabaseService
from src.services.webhooks_service import WebhooksService
from src.services.websocket_service import WebsocketService
from src.services.venue_service import VenueService
from src.utils import datetime_utils
from src.utils.logger import LoggerService
from src.utils.exceptions import CustomException
from src.core.vendor_lookup import LookupMAC
from src.config.supported_events import ap_events_json, cloud_events_mapping, cloud_events_json, gw_logs_event_types

logger = LoggerService().get_logger(__name__, '/notifications/notificationModule')

class PayloadValidator:
   """Handles validation of different types of payloads"""
    
   REQUIRED_FIELDS = {
      'base_controller': {
         'payload': 'Payload JSON not found in controller message'
         }
   }

   FIELD_NAME_MAPPING = {
      'type': 'notification_type',
      'org_id': 'organization_id',
      'venue_id': 'venue_id',
      'severity': 'severity',
      'message': 'notification_message',
      'timestamp': 'timestamp'
   }

   @staticmethod
   def validate_payload(payload: Dict[str, Any], payload_type: str) -> None:
      required_fields = PayloadValidator.REQUIRED_FIELDS[payload_type]
      for field, error_message in required_fields.items():
         if not payload.get(field):
            raise CustomException(f"{error_message}")

class NotificationConstants:
   TOPIC_DEVICE_EVENT_QUEUE = "device_event_queue"
   TOPIC_CLOUD_EVENT_QUEUE = "cloud_event_queue"
   TOPIC_INFRA_REALTIME = "infra_realtime"
   TOPIC_TOPOLOGY = "topology"
   TOPIC_TICKETS = "tickets"
   SOURCE_AP = "AP"
   SOURCE_CLOUD = "Cloud Web UI"

class EventProcessingRules:
   SKIP_FOR_AP_CATEGORY = {
      "wired.carrier-up",
      "wired.carrier-down"
   }
   
   # Infrastructure category constants
   INFRA_CATEGORY_AP = 1
   INFRA_CATEGORY_SWITCH = 2
   
   @staticmethod
   def should_skip_event(event_type: str, infra_category: int) -> bool:
      # Skip wired events for AP category devices
      if infra_category == EventProcessingRules.INFRA_CATEGORY_AP and event_type in EventProcessingRules.SKIP_FOR_AP_CATEGORY:
         return True
      
      return False
   
class NotificationDataProcessor(CustomException):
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
      
      self.events_service = EventsService(
         self.database_client, 
         self.redis_client, 
         self.kafka_client, 
         self.webhooks_service, 
         self.websocket_service
      )
      self.alerts_service = AlertsService(
         self.database_client, 
         self.redis_client, 
         self.kafka_client, 
         self.webhooks_service, 
         self.websocket_service
      )
      self.tickets_service = TicketsService(
         self.database_client, 
         self.redis_client, 
         self.kafka_client,
         self.webhooks_service
      )  
        
   def process_alerts(
      self,
      topic: str,
      message: Dict[str, Any],
   ) -> None:
      try:
         logger.debug(f"Alert | Parsing payload for alerts processing")
         payload = message
         alerts_table = "alerts"
         category = message.get("category")
         alert_code = message.get("alert_code", "")
         # payload = message.get("payload")
         device_serial = message.get("serial")
         payload_timestamp = datetime_utils.epoch_to_utc(message.get("timestamp"))
         infra_context = {}
         if device_serial:
            device_serial = device_serial.lower()
            infra_context = self.infra_service.get_infrastructure_context(device_serial)
            if infra_context is None:  # Infrastructure not supported
               return
         # Handle special case for N1 alerts with entity type 2
         if (payload.get("alert_type", "").lower() == "n1" and payload.get("entity_type") == 2):
            entity_id = payload.get("entity_id")
            query =f"""SELECT infra.mac_address as device_serial 
                     FROM public.\"Infrastructure\" infra 
                     WHERE infra_item_id = %s AND infra.is_active = true"""
            query_result = self.database_client.get_database_data(query, (entity_id,))
            
            if query_result:
               # device_serial = query_result[0][0].lower()
               infra_context = self.infra_service.get_infrastructure_context(query_result[0][0].lower())
               if infra_context is None:  # Infrastructure not supported
                  return
                              
         venue_metadata = self.venue_service.get_venue_metadata(infra_context.get('infra_metadata', {}).get('venue_id'))
         # Process based on category
         if category == 'alert':
            self.alerts_service.process_alert(payload, infra_context, alert_code, payload_timestamp, alerts_table, venue_metadata)
         elif category == 'alert_ack':
            self.alerts_service.process_alert_ack(payload, infra_context, alert_code, payload_timestamp, alerts_table)
         else:
            logger.warning(f"Alerts | Unsupported alert category: {category}")
            return
         
         # Commit all database changes
         self.database_client.connection.commit()
         logger.info(f"Alert | Type {payload.get('alert_type')} | Payload_timestamp {payload_timestamp} | Insert success")
         
      except CustomException as cus_err:
         logger.error(f"Alert | CustomError: {cus_err}")
      except KeyError as key_err:
         logger.error(f"Alert | Type {payload.get('alert_type')} | Payload_timestamp {payload_timestamp} | KeyError: {key_err}")
      except Exception as err:
         logger.error(f"Alert | Type {payload.get('alert_type')} | Payload_timestamp {payload_timestamp} | Error: {err}")

   def get_email_from_identity(self, identity_id):
      """
      Fetch user data from identity_id based on its format:
      - Numeric identity_ids (like "271"): Fetch user_name from api_key:{identity_id}, email is null
      - UUID format identity_ids (like "d2d32960-fc2c-11f0-bdbf-cdd7031d7b3e"): Fetch both email and user_name from identity:{identity_id}
      """
      if not identity_id:
         return {"email": None, "user_name": None}
      
      try:
         # Check if identity_id is numeric (contains only digits)
         if identity_id.isdigit():
            # For numeric IDs, fetch user_name from api_key:{identity_id}
            redis_key = f"api_key:{identity_id}"
            user_data = self.redis_client.get_hash_all(redis_key)
            
            return {
               "email": None,
               "user_name": user_data.get("user_name") if user_data else None
            }
         else:
            # For UUID format identity_id, fetch email and user_name from identity:{identity_id}
            redis_key = f"identity:{identity_id}"
            user_data = self.redis_client.get_hash_all(redis_key)
            
            return {
               "email": user_data.get("email") if user_data else None,
               "user_name": user_data.get("user_name") if user_data else None
            }
            
      except Exception as e:
         logger.error(f"Error fetching user data from Redis for identity_id {identity_id}: {e}")
         return {"email": None, "user_name": None} 
   
   def process_events(
      self,
      topic: str,
      message: Dict[str, Any],
   ) -> None:
      # Initialize variables for error logging
      source = 'AP' if topic in [NotificationConstants.TOPIC_DEVICE_EVENT_QUEUE, NotificationConstants.TOPIC_INFRA_REALTIME] else "Cloud Web UI"
      device_serial = None
      try:
         logger.debug(f"Events | Parsing payload for events processing")

         payload = message
         if not payload:
            raise CustomException("Missing payload in message")
            
         inner_payload = payload.get("payload", {})
         payload_type = payload.get("type", "")
         
         # Early validation of required fields
         if not payload_type:
            logger.error(f"Events | Event type not found")
            return
            # raise CustomException("Event type not found")
         is_gw_logs_event = self.events_service._is_gw_logs_event(payload)
         if is_gw_logs_event:
            device_serial = payload.get("serial")
            payload['timestamp'] = datetime_utils.epoch_to_utc(payload['timestamp'])
            infra_context = self.infra_service.get_infrastructure_context(device_serial)
            infra_metadata = self.infra_service.get_infra_metadata(device_serial)
            self.events_service._process_gw_logs_event(payload, infra_metadata)
            return
         
         # Parse timestamp and event type early for consistent error logging
         timestamp = datetime_utils.epoch_to_utc(payload['timestamp'])
         event_type = (payload_type.lower() if topic in [NotificationConstants.TOPIC_DEVICE_EVENT_QUEUE, NotificationConstants.TOPIC_INFRA_REALTIME] 
                      else cloud_events_mapping.get(str(payload_type), "").lower())
         
         identity_id = payload.get("identity_id")
         if identity_id and "configuration" in event_type:
            user_info = self.get_email_from_identity(identity_id)
            inner_payload["email"] = user_info.get("email", None)
            inner_payload["user_name"] = user_info.get("user_name", None)

         if not payload.get("serial") and not payload.get("orgs") and not payload.get("org_id") and event_type not in ('shasta.firmware_schedule_created', 'shasta.firmware_schedule_started', 'shasta.firmware_schedule_finished'):
            raise CustomException("Invalid event/schedule payload. No device_serial, org_id or org details found")
                  # Validate event type is supported
         event_metadata_json = (ap_events_json.get(event_type, {}) if topic in [NotificationConstants.TOPIC_DEVICE_EVENT_QUEUE, NotificationConstants.TOPIC_INFRA_REALTIME] else cloud_events_json.get(str(event_type), {}))
         if not event_metadata_json:
            logger.debug(f"Unsupported event type: {event_type}")
            return True
         
         # Prepare event metadata
         event_metadata_json.update({
            "source": source,
            "topic": topic,
            "event_type": event_type
         })

         # Initialize variables for all cases
         device_serial = None
         infra_context = {}
         infra_metadata = {}
         infra_stats = {}
         # Process events based on payload structure
         if payload.get("serial"):
            device_serial = payload["serial"] = payload.get("serial").lower()
            infra_context = self.infra_service.get_infrastructure_context(device_serial)
            infra_stats = infra_context.get("infra_stats", {})
            infra_metadata = infra_context.get("infra_metadata", {})
            infra_org_type_id = infra_context.get("infra_org_type_id")
            is_infra_enabled_in_system = infra_context.get("is_infra_enabled")

            inner_payload["infra_id"] = infra_metadata.get("infra_id")
            if event_type == 'pipeline.unit.boot-up' or event_type == 'wired.carrier-up' or event_type == 'wired.carrier-down' or event_type == 'shasta.infra_disable':
               inner_payload["infra_name"] = infra_metadata.get("infra_name")   
            
            # Check if event should be skipped based on infrastructure category
            infra_category = infra_metadata.get("infra_category")
            if infra_category is not None and EventProcessingRules.should_skip_event(event_type, int(infra_category)):
               logger.debug(f"Events | Skipping {event_type} event for infra_category {infra_category} (device: {device_serial})")
               return
            
            if infra_org_type_id == 4 and event_type != 'shasta.initialize':
               logger.debug("Infra is in virtual warehouse. Discarding event processing")
               return
            
            if is_infra_enabled_in_system == False and event_type != 'shasta.infra_disable':
               logger.debug("Infra is disabled. Discarding event processing")
               return
            
            if event_type == "shasta.infra_disable":
               inner_payload["is_enable"] = payload.get("is_enable")
               if payload.get("is_enabled") == False:
                  disconnect_clients_query = query_generator_service.disconnect_ap_client_query(payload.get("serial").lower()) if infra_metadata.get("infra_category") is not None and int(infra_metadata.get("infra_category")) == 1 else query_generator_service.disconnect_switch_client_query(payload.get("serial").lower())
                  disconnect_clients_params = (device_serial,)
                  
                  # disconnect_clients_querypart = query_generator_service.disconnect_client_query(payload.get("serial").lower())
                  infra_alerts_ack_querypart = query_generator_service.infra_alerts_ack_query(timestamp, infra_metadata)
                  self.database_client.single_store_to_database(disconnect_clients_query, disconnect_clients_params)
                  self.database_client.single_store_to_database(infra_alerts_ack_querypart[0], infra_alerts_ack_querypart[1])
                  
               self.redis_client.set_hash(device_serial, "enabled", str(payload.get("is_enable")).lower())
               event_metadata_json["display_name"], event_metadata_json["impact"] = ("Infrastructure Enabled", "Minor") if payload.get("is_enable") == True else ("Infrastructure Disabled", "Major")
         
         # Skip client.join and client.leave events in CGW mode
         is_cgw_mode = os.environ.get("CGW_MODE") is not None and os.environ.get("CGW_MODE").lower() == "true"
         if event_type == 'client.join' or event_type == 'client.leave' or event_type == 'client.key-mismatch' or event_type == 'client.hostapd-radius':
            if is_cgw_mode and (event_type == 'client.join' or event_type == 'client.leave'):
               logger.debug(f"Events | Skipping {event_type} event in CGW mode")
               return True
            self.events_service.process_ue_events(topic, payload, infra_metadata, event_metadata_json, event_type)
         elif event_type == 'shasta.client.banned' or event_type == 'shasta.client.unbanned':
            self.events_service.process_ue_ban_events(payload, event_metadata_json, event_type)
         else:
            self.events_service.process_standard_events(payload, infra_context, event_metadata_json)

         logger.info(f"Events {source} | Type {event_type} | Device_serial {device_serial or 'N/A'} | Payload_timestamp {timestamp} | Insert sucess")
      except CustomException as cusErr:
         logger.error(f"Events {source} | CustomError {cusErr}")
      except KeyError as kErr:
         logger.error(f"Events {source} | Type {event_type} | Device_serial {device_serial} | Payload_timestamp {timestamp} | KeyError {kErr}")
      except Exception as Err:
         logger.error(f"Events {source} | Type {event_type} | Device_serial {device_serial} | Payload_timestamp {timestamp} | Error {Err}")
      finally:
         return True

   def process_tickets(
      self,
      topic: str,
      message: Dict[str, Any],
   ) -> None:
      """Process ticket messages with optimized database queries and error handling."""
      try:
         logger.debug("Ticket | Parsing payload for tickets processing")
         
         # Early validation and message extraction
         if not message:
            logger.error("Ticket | Empty message received")
            return
         
         category = message.get("category")
         payload = message
         
         if category != "ticket":
            logger.warning(f"Tickets | Unsupported category: {category}")
            return

         if not payload:
            logger.error("Ticket | Missing payload")
            return

         # Optimize datetime processing with cached timezone
         payload_timestamp = datetime_utils.epoch_to_utc(payload.get('timestamp'))
         payload_timestamp_str = payload_timestamp.strftime("%Y-%m-%d %H:%M:%S")
         
         inner_payload = payload.get("payload", {})

         # Optimize datetime conversions for inner_payload
         if "created_at" in inner_payload:
            inner_payload["created_at"] = datetime_utils.epoch_to_utc(inner_payload["created_at"]).strftime("%Y-%m-%d %H:%M:%S")
         
         if "updated_at" in inner_payload:
            inner_payload["updated_at"] = datetime_utils.epoch_to_utc(inner_payload["updated_at"]).strftime("%Y-%m-%d %H:%M:%S")
         
         self.tickets_service.process_ticket(payload, inner_payload, payload_timestamp_str)

      except CustomException as cus_err:
         logger.error(f"Ticket | CustomError: {cus_err}")
      except KeyError as key_err:
         logger.error(f"Ticket | KeyError: {key_err}")
      except Exception as err:
         logger.error(f"Ticket | Unexpected error: {err}", exc_info=True)


   def normalize_payload(
      self,
      topic: str,
      message: Dict[str, Any],
   ) -> Dict[str, Any]:
      # Input validation
      if not isinstance(topic, str) or not topic.strip():
         logger.error("Invalid topic: must be a non-empty string")
         return {}

      if not isinstance(message, dict):
         logger.error("Invalid message: must be a dictionary")
         return {}

      response = {
         "payload": {}
      }

      try:
         if topic == NotificationConstants.TOPIC_INFRA_REALTIME:
            return self._normalize_infra_realtime(message, response)
         elif topic == NotificationConstants.TOPIC_DEVICE_EVENT_QUEUE:
            return self._normalize_device_event_queue(message, response)
         elif topic == NotificationConstants.TOPIC_CLOUD_EVENT_QUEUE:
            return self._normalize_cloud_event_queue(message, response)
         else:
            logger.warning(f"Unsupported topic: {topic}")
            return response

      except Exception as e:
         logger.error(f"Unexpected error normalizing payload for topic {topic}: {e}")
         return response

   def _normalize_infra_realtime(
      self,
      message: Dict[str, Any],
      response: Dict[str, Any]
   ) -> Dict[str, Any]:
      payload_str = message.get("payload")
      if not payload_str:
         logger.warning("Missing payload in infra_realtime message")
         return {}

      try:
         payload = json.loads(payload_str)
      except (json.JSONDecodeError, TypeError) as e:
         logger.error(f"Failed to parse JSON payload: {e}")
         return {}
      
      outer_event_type = message.get("event_type", "").lower()
      if outer_event_type in gw_logs_event_types:
         params = payload.get("params")
         response = params
         response["topic"] = "infra_realtime"
         response["payload_type"] = outer_event_type
         response["method"] = payload.get("method")
         response["serial"] = params.get("serial")
         response["type"] = outer_event_type
         response["severity"] = params.get("severity")
         response["uuid"] = params.get("uuid")
         response["timestamp"] = message.get("timestamp")
         response["log_type"] = gw_logs_event_types.get(outer_event_type)
         response["log"] = params.get("log") if outer_event_type == "log" else params.get("loglines") if outer_event_type == "crashlog" else params.get("info") if outer_event_type == "rebootlog" else None
         return response
      
      method = payload.get("method")
      params = payload.get("params", {})
      serial = params.get("serial","").lower()
      data = params.get("data", {})
      event = data.get("event")
      if event and isinstance(event, (list, tuple)) and len(event) >= 2:
         event_payload = event[1]
         if isinstance(event_payload, dict):
            response = event_payload
            response["topic"] = NotificationConstants.TOPIC_INFRA_REALTIME
            response["timestamp"] = message.get("timestamp")
            # response["timestamp"] = int(message.get("timestamp")//(1000)) if message.get("timestamp") else None
            response["payload_type"] = message.get("event_type")
            response["method"] = method
            response["serial"] = serial
            response["type"] = event_payload.get("type")
            if "cloud-header" in event_payload:
               response["cloud-header"] = event_payload.get("cloud-header")
               del event_payload["cloud-header"]
         else:
            logger.warning("Invalid event payload structure in infra_realtime message")
      return response

   def _normalize_device_event_queue(
      self,
      message: Dict[str, Any],
      response: Dict[str, Any]
   ) -> Dict[str, Any]:
      event_payload = message.get("payload", {})

      if event_payload.get("payload",{}).get("cloud-header"):
         event_payload["cloud-header"] = event_payload.get("payload",{}).get("cloud-header")
         del event_payload["payload"]["cloud-header"]

      if not isinstance(event_payload, dict):
         logger.warning("Invalid payload structure in device_event_queue message")
         return {}

      response = event_payload
      response["topic"] = NotificationConstants.TOPIC_DEVICE_EVENT_QUEUE
      response["payload_type"] = event_payload.get("type")
      response["method"] = "controller_event"
      response["category"] = message.get("category")
      response["alert_code"] = message.get("alert_code")
      return response

   def _normalize_cloud_event_queue(
      self,
      message: Dict[str, Any],
      response: Dict[str, Any]
   ) -> Dict[str, Any]:
      identity_id = message.get("id", "")
      event_payload  = message.get("message",{}).get("data",{}).get("payload",{})
      response = event_payload
      response["category"] = message.get("message",{}).get("category")
      response["alert_code"] = message.get("message",{}).get("alert_code")
      response["cloud-header"] = {}
      response["topic"] = NotificationConstants.TOPIC_CLOUD_EVENT_QUEUE
      response["payload_type"] = event_payload.get("type")
      response["method"] = "shasta_event"
      response["identity_id"] = identity_id
      return response

   def process_payload(
      self,
      topic: str,
      message: Dict[str, Any],
   ) -> None:
      try:         
         platform = "CGW" if os.environ.get("CGW_MODE") is not None and os.environ.get("CGW_MODE").lower() == "true" else "Controller"
         logger.info(f"Notification | topic: {topic} | type: {message.get('type')} | payload: {message}")
         # PayloadValidator.validate_payload(message, "base_controller")
         normalized_payload = self.normalize_payload(topic, message)
         self.process_alerts(topic, normalized_payload)
         self.process_tickets(topic, normalized_payload)
         self.process_events(topic, normalized_payload)
      except CustomException as cus_err:
         logger.error(f"Notification | CustomError processing UE event: {cus_err}")
      except KeyError as key_err:
         logger.error(f"Notification | KeyError processing UE event: {key_err}")
      except Exception as err:
         logger.error(f"Notification | Error processing UE event: {err}")
      finally:
         return True