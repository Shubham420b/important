"""
- @author:      Vashudev
- @project:     Shasta
- @codebase:    Telemetry Pipeline Codebase
- @language:    Python
"""
from typing import Dict, Any, Tuple, List

from src.services.venue_service import VenueService
from src.services.infrastructure_service import InfrastructureService
from src.services.webhooks_service import WebhooksService
from src.services.websocket_service import WebsocketService
from src.utils.logger import LoggerService
logger = LoggerService().get_logger(__name__, '/connection/connectionModule')
from src.services.kafka_service import KafkaService
from src.services.redis_service import RedisService
from src.services.database_service import DatabaseService
from src.services.connection_service import ConnectionService, PayloadValidator
from src.utils.exceptions import CustomException

class PayloadTransformer:
    
   @staticmethod
   def get_payload_type(payload: Dict[str, Any]) -> str:
      if 'payload' in payload:
         inner_payload = payload['payload']
         for key in inner_payload:
            if key in ['cloud_connect_mark', 'cloud_disconnect_mark']:
               return key
      
      return 'unknown'
    
   @staticmethod
   def transform_controller_to_cgw(payload: Dict[str, Any]) -> Dict[str, Any]:
      payload_type = PayloadTransformer.get_payload_type(payload)
      if payload_type == 'cloud_connect_mark' or payload_type == 'cloud_disconnect_mark':
         inner_payload = payload.get('payload', {}).get(payload_type, {})
         
         cgw_payload = {
               "type": payload_type,
               "infra_group_id": None,
               "cloud-header": {},
               "infra_group_infra": inner_payload.get('serialNumber', ''),
               "timestamp": inner_payload.get('timestamp'),
               "orgId": inner_payload.get('orgId'),
               "venueId": inner_payload.get('venueId')
         }
         
         return cgw_payload
      else:
         return payload

class ConnectionDataProcessor(CustomException):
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
      
      self.connection_service = ConnectionService(
         self.database_client, 
         self.redis_client, 
         self.kafka_client, 
         self.infra_service,
         self.webhooks_service,
         self.websocket_service,
         self.venue_service
      )
   
   def process_payload_controller(
      self, 
      message: Dict[str, Any]
   ) -> bool:
      try:
         logger.info(f"Connection | topic: infra_realtime | mode: controller | type: {message.get('payload', {}).keys()} | payload: {message}")

         PayloadValidator.validate_payload(message, 'base_controller')
         job_status = self.connection_service.process_payload(message, is_cgw_enabled = False)
      except CustomException as cus_err:
         logger.error(f"Connection | mode: controller | CustomError: {cus_err}")
      except KeyError as key_err:
         logger.error(f"Connection | mode: controller | KeyError: {key_err}")
      except Exception as err:
         logger.error(f"Connection | mode: controller | Error: {err}")
      finally:
         return True

   def process_payload_cgw(
      self, 
      message: Dict[str, Any]
   ) -> bool:
      try:
         logger.info(f"Connection | topic: infra_realtime | mode: cgw | type: {message.get('type')} | device: {message.get('infra_group_infra', '').replace('-','').lower()} | payload: {message}")

         message = PayloadTransformer.transform_controller_to_cgw(message)

         PayloadValidator.validate_payload(message, 'base_cgw')
         job_status = self.connection_service.process_payload(message, is_cgw_enabled = True)
      except CustomException as cus_err:
         logger.error(f"Connection | mode: cgw | CustomError: {cus_err}")
      except KeyError as key_err:
         logger.error(f"Connection | mode: cgw | KeyError: {key_err}")
      except Exception as err:
         logger.error(f"Connection | mode: cgw | Error: {err}")
      finally:
         return True