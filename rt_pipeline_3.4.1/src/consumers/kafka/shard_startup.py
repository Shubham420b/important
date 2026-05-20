from typing import Dict, Any

from src.services.database_service import DatabaseService
from src.services.kafka_service import KafkaService
from src.services.shard_startup_service import ShardStartupService
from src.utils.logger import LoggerService
from src.utils.exceptions import CustomException

logger = LoggerService().get_logger(__name__, "/shard_startup/shardStartupModule")


class ShardStartupDataProcessor(CustomException):
    def __init__(self, database_client: DatabaseService, kafka_client: KafkaService) -> None:
        self.database_client = database_client
        self.kafka_client = kafka_client
        self.shard_startup_service = ShardStartupService(self.database_client, self.kafka_client)

    def process_payload(self, message: Dict[str, Any]) -> bool:
        try:
            logger.info(f"ShardStartup | topic: topology | type: {message.get('type')} | infra_group_id: {message.get('infra_group_id')} | payload: {message}")

            payload_type = message.get("type")
            if payload_type != "cgw_startup_group_notification":
                logger.warning(f"ShardStartup | Unexpected payload type: {payload_type}. Skipping.")
                return True

            infra_group_id = message.get("infra_group_id")
            if infra_group_id is None:
                logger.warning("ShardStartup | Missing infra_group_id in payload. Skipping.")
                return True

            self.shard_startup_service.process_shard_startup(infra_group_id)

        except CustomException as cus_err:
            logger.error(f"ShardStartup | CustomError processing payload: {cus_err}")
        except KeyError as key_err:
            logger.error(f"ShardStartup | KeyError processing payload: {key_err}")
        except Exception as err:
            logger.error(f"ShardStartup | Error processing payload: {err}")
        finally:
            return True
