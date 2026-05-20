import os
import pytz  
import orjson
import json
from datetime import datetime

from src.services.state_service import StateService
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
from src.config.supported_events import alert_code_json
from src.core.vendor_lookup import LookupMAC

logger = LoggerService().get_logger(__name__, '/state/stateModule')

channel_2g = json.loads(os.environ.get('BAND_CHANNELS_2G'))
channel_5g = json.loads(os.environ.get('BAND_CHANNELS_5G'))
index_name = os.environ.get("OPENSEARCH_REALTIME_INDEX")
development_env = os.environ.get("DEVELOPMENT_ENV")

class StatsDataProcessor(CustomException):
   def __init__(
      self,
      database_client: DatabaseService,
      redis_client: RedisService,
      kafka_client: KafkaService,
      infra_service: InfrastructureService,
      webhook_service: WebhooksService,
      websocket_service: WebsocketService,
      venue_service: VenueService
      ) -> None:
      self.database_client = database_client
      self.redis_client = redis_client
      self.kafka_client = kafka_client
      self.infra_service = infra_service
      self.webhook_service = webhook_service
      self.websocket_service = websocket_service
      self.venue_service = venue_service

      self.vendor_manager = LookupMAC()
      self.vendor_manager.load_vendor_list()
      
      self.state_service = StateService(
         self.database_client, 
         self.redis_client,
         self.kafka_client, 
         self.infra_service,
         self.webhook_service,
         self.websocket_service
      )
   
   def validate_kafka_message(
      self, 
      message: dict
   ) -> None:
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
   

   def _get_infrastructure_context(
      self, 
      device_serial: str, 
      infra_metadata: dict | None = None
   ) -> dict | None:
      """Get infrastructure context with validation, similar to notification.py pattern."""
      if not self.infra_service.is_infra_supported_by_cloud(device_serial):
         logger.debug(f"Infra {device_serial} is not supported by cloud, discarding processing")
         return None
         
      if infra_metadata is None:
         infra_metadata = self.infra_service.get_infra_metadata(device_serial)
      
      return {
         'device_serial': device_serial,
         'infra_metadata': infra_metadata,
         'is_infra_enabled': self.infra_service.is_infra_enabled(infra_metadata, device_serial),
         'infra_org_type_id': self.infra_service.get_org_type_id(infra_metadata, device_serial)
      }

   def _get_infrastructure_display_data(
      self, 
      device_serial: str
   ) -> dict | None:
      """Get infrastructure display data in single query for webhook generation."""
      meta_data_query = f"""
         SELECT infra_item_id as infra_id, 
                mac_address as device_serial, 
                infra_category as type,
                infra_display_name as infra_name, 
                infra.venue_id, 
                name as venue_name,
                infra.org_id,
                display_name as org_name,
                infra_type
         FROM public.\"Infrastructure\" infra
         JOIN public.\"Venue\" venue ON (infra.venue_id = venue.venue_id AND venue.is_active = true)
         JOIN public.\"Organization\" org ON (infra.org_id = org.org_id AND org.is_active = true)
         WHERE mac_address = %s AND infra.is_active = true
      """
      query_result = self.database_client.get_database_data(meta_data_query, (device_serial,))
      return query_result[0] if query_result else None


   def process_payload_cgw(
      self, 
      message: dict
   ) -> dict:
      event_type = message.get("event_type")
      if event_type != "state":
         logger.debug(f"State | Ignoring non-state event_type: {event_type}")
         return {}
      # state_payload = orjson.loads(message.get("payload","{}"))
      state_payload = message.get("payload", {})
      state_payload_params = {"payload":state_payload.get("params")}      
      return state_payload_params

   def process_payload(
      self, 
      message: dict
   ) -> bool:
      try:
         t_start = datetime.now()
         execution_start_time = datetime.now()
         _payload = message.get("payload", {})
         logger.info(f"State | topic: state | device: {_payload.get('serial', '').lower()} | event_type: {message.get('event_type')}")
         isSuccess = True
         self.validate_kafka_message(message)
         payload = message.get("payload",{})
         payload["serial"] = payload["serial"].lower()
         device_serial = payload.get('serial').lower()
         timestamp = datetime_utils.epoch_to_utc(payload.get("state").get("unit").get("localtime"))
         state = payload.get("state",{}) 
         infra_context = self.infra_service.get_infrastructure_context(device_serial)
         infra_metadata = infra_context.get("infra_metadata", {})
         infra_stats = infra_context.get("infra_stats", {})
         venue_metadata = self.venue_service.get_venue_metadata(infra_metadata.get('venue_id'))
         
         # Process infra stats
         stats_history_query, stats_history_params, stats_realtime_query, stats_realtime_params, update_infrastructure_query, update_infrastructure_params, device_mapping_query, device_mapping_params = self.state_service.process_infra_stats(payload, infra_metadata, infra_stats)

         # DB insert: infra stats
         if stats_history_params and len(stats_history_params) > 0:
            self.database_client.single_store_to_database(stats_history_query, stats_history_params)

         if stats_realtime_params and len(stats_realtime_params) > 0:
            self.database_client.single_store_to_database(stats_realtime_query, stats_realtime_params)

         if update_infrastructure_params and len(update_infrastructure_params) > 0:
            self.database_client.single_store_to_database(update_infrastructure_query, update_infrastructure_params)

         # Process device mapping from LLDP data
         if device_mapping_query and device_mapping_params and len(device_mapping_params) > 0:
            self.database_client.bulk_store_to_database(device_mapping_query, device_mapping_params)

         self.database_client.connection.commit()

         # Process SSID stats
         ssid_history_query, ssid_history_params = self.state_service.process_infra_ssid_stats(payload, infra_metadata)

         # DB insert: SSID
         if ssid_history_params and len(ssid_history_params) > 0:
            self.database_client.bulk_store_to_database(ssid_history_query, ssid_history_params)

         self.database_client.connection.commit()

         # Process port statistics
         port_history_query, port_history_params, port_realtime_query, port_realtime_params, delete_last_port_status_query, delete_last_port_status_params = self.state_service.process_switch_port_statistics(payload, infra_metadata, infra_stats)

         # DB insert: ports
         if port_history_params and len(port_history_params) > 0:
            self.database_client.bulk_store_to_database(port_history_query, port_history_params)

         if port_realtime_params and len(port_realtime_params) > 0:
            self.database_client.bulk_store_to_database(port_realtime_query, port_realtime_params)

         if delete_last_port_status_params and len(delete_last_port_status_params) > 0:
            self.database_client.single_store_to_database(delete_last_port_status_query, delete_last_port_status_params)

         self.database_client.connection.commit()

         # Process AP port statistics
         ap_port_history_query, ap_port_history_params = self.state_service.process_ap_port_statistics(payload, infra_metadata)

         # DB insert: AP ports
         if ap_port_history_params and len(ap_port_history_params) > 0:
            self.database_client.bulk_store_to_database(ap_port_history_query, ap_port_history_params)
         
         t_after_processing = datetime.now()
         logger.info(f"[TIMING] {device_serial} | After all processing: {(t_after_processing - t_start).total_seconds()*1000:.2f}ms")
         
         # DB commit
         t_after_db_insert = datetime.now()
         self.database_client.connection.commit()
         logger.info(f"[TIMING] {device_serial} | After DB insert & commit: {(t_after_db_insert - t_start).total_seconds()*1000:.2f}ms")

         # Process alerts
         alert_raise_query_parts, alert_ack_query_parts, alert_ack_query_with_description_parts = self.state_service.process_alerts(payload, infra_metadata, venue_metadata)
         alert_raise_query = alert_raise_query_parts[0]
         alert_raise_params = alert_raise_query_parts[1]
         alert_ack_query = alert_ack_query_parts[0]
         alert_ack_params = alert_ack_query_parts[1]
         alert_ack_query_with_description = alert_ack_query_with_description_parts[0]
         alert_ack_params_with_description = alert_ack_query_with_description_parts[1]
         
         self.database_client.connection.commit()

         # Process alerts with optimized service-oriented approach
         if device_serial is not None:
            # Get infrastructure context
            infra_context = self._get_infrastructure_context(device_serial, infra_metadata)
            if not infra_context:
               logger.warning(f"Infrastructure {device_serial} not supported or enabled")
               # return
            
            # Get infrastructure display data once for all webhook operations
            query_result = self._get_infrastructure_display_data(device_serial)
            if not query_result:
               logger.warning(f"No infrastructure display data found for {device_serial}")
               # return

            # Process alerts with optimized batch operations
            self.state_service.process_alert_raise_batch(alert_raise_query, alert_raise_params, infra_context, query_result)
            self.state_service.process_alert_ack_batch(alert_ack_query, alert_ack_params, infra_context, query_result)
            self.state_service.process_alert_ack_batch(alert_ack_query_with_description, alert_ack_params_with_description, infra_context, query_result, with_description=True)

         execution_end_time = datetime.now()
         logger.info(f"State | Device_serial {device_serial} | Payload_timestamp {timestamp} | Processing completed successfully")
         logger.info(f"[TIMING] {device_serial} | Total end-to-end: {(execution_end_time - t_start).total_seconds()*1000:.2f}ms")
         
      except CustomException as cusErr:
         logger.error(f"State | CustomError {cusErr}")
      except KeyError as kErr:
         logger.error(f"State | Device_serial {device_serial} | Payload_timestamp {timestamp} | KeyError {kErr}")
      except Exception as Err:
         logger.error(f"State | Device_serial {device_serial} | Payload_timestamp {timestamp} | Error {Err}")
      finally:
         return True
