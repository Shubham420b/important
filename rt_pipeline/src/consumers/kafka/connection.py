"""
- @author:      Vashudev
- @project:     Shasta
- @codebase:    Telemetry Pipeline Codebase
- @language:    Python
"""
from datetime import datetime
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
         logger.info(f"Controller | Connection | Payload {message}")
         execution_start_time = datetime.now()
         
         PayloadValidator.validate_payload(message, 'base_controller')
         job_status = self.connection_service.process_payload(message, is_cgw_enabled = False)
         execution_end_time = datetime.now()
         execution_time = execution_end_time - execution_start_time
         logger.info(f"Total time taken to process payload: {execution_time}")
      except CustomException as cus_err:
         logger.error(f"Controller | Connection | CustomError processing payload: {cus_err}")
      except KeyError as key_err:
         logger.error(f"Controller | Connection | KeyError processing payload: {key_err}")
      except Exception as err:
         logger.error(f"Controller | Connection | Error processing payload: {err}")
      finally:
         return True

   def process_payload_cgw(
      self, 
      message: Dict[str, Any]
   ) -> bool:
      try:
         logger.info(f"CGW | Connection | Payload {message}")
         execution_start_time = datetime.now()
      
         PayloadValidator.validate_payload(message, 'base_cgw')
         job_status = self.connection_service.process_payload(message, is_cgw_enabled = True)
         execution_end_time = datetime.now()
         execution_time = execution_end_time - execution_start_time
         logger.info(f"Total time taken to process payload: {execution_time}")
      except CustomException as cus_err:
         logger.error(f"CGW | Connection | CustomError processing payload: {cus_err}")
      except KeyError as key_err:
         logger.error(f"CGW | Connection | KeyError processing payload: {key_err}")
      except Exception as err:
         logger.error(f"CGW | Connection | Error processing payload: {err}")
      finally:
         return True