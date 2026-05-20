"""
- @author:      Vashudev
- @project:     Shasta
- @codebase:    Telemetry Pipeline Codebase
- @language:    Python
"""

import os
import sys
import time
import json
import logging
from datetime import datetime
from confluent_kafka import KafkaException
import confluent_kafka
from confluent_kafka.error import KafkaError

from src.services.env_service import EnvService
env_service =  EnvService()
env_service.get_secrets()

from src.services.venue_service import VenueService
from src.services.infrastructure_service import InfrastructureService
from src.services.redis_service import RedisService
from src.services.webhooks_service import WebhooksService
from src.services.websocket_service import WebsocketService

if not os.path.exists('./logs'):
    os.mkdir('./logs')
if not os.path.exists('./logs/main'):
    os.mkdir('./logs/main')
if not os.path.exists('./logs/connection'):
    os.mkdir('./logs/connection')
if not os.path.exists('./logs/healthcheck'):
    os.mkdir('./logs/healthcheck')
if not os.path.exists('./logs/state'):
    os.mkdir('./logs/state')
if not os.path.exists('./logs/events'):
    os.mkdir('./logs/events')

from src.services.database_service import DatabaseService
from src.utils.logger import LoggerService
logger = LoggerService().get_logger(__name__, '/main/mainModule')

from src.services.kafka_service import KafkaService
from src.consumers.kafka.connection import ConnectionDataProcessor
from src.consumers.kafka.stats import StatsDataProcessor
from src.consumers.kafka.notification import NotificationDataProcessor
from src.consumers.kafka.topology import TopologyDataProcessor
# from src.config.kafka_config import INFRA_PAYLOAD_TOPIC, INFRA_PAYLOAD_CATEGORY, KAFKA_TOPICS_JSON, KAFKA_AP_EVENTS_TOPIC
from src.services.opentelemetry_service import TelemetryManager

is_cgw_enabled = True if os.environ.get("CGW_MODE") is not None and os.environ.get("CGW_MODE").lower() == 'true' else False

logger.info("Telemetry pipeline initialization started")
# from utils.db_schema import initiate_db_schema_setup

class CustomException(Exception):
    pass

class TelemetryPipeline:
    def __init__(self):
        try:
            self.database_client = DatabaseService()
            self.database_client.get_or_create_database_connection()
            
            self.redis_client = RedisService()
            self.redis_client.get_or_create_redis_connection()

            self.kafka_client = KafkaService()
            self.kafka_client.get_or_create_kafka_consumer()
            self.kafka_client.get_or_create_kafka_producer()
            self.kafka_topics_json = self.kafka_client.get_kafka_topics_json()
            # initiate_db_schema_setup()
            
            
            self.infra_service = InfrastructureService(
                self.database_client, 
                self.redis_client
            )
            self.venue_service = VenueService(
                self.database_client, 
                self.redis_client 
            )
            self.webhooks_service = WebhooksService(
                self.database_client, 
                self.redis_client, 
                self.kafka_client
            )
            self.websocket_service = WebsocketService(
                self.database_client, 
                self.redis_client, 
                self.kafka_client
            )
            self.connection_processor = ConnectionDataProcessor(
                self.database_client, 
                self.redis_client, 
                self.kafka_client,
                self.infra_service,
                self.webhooks_service,
                self.websocket_service,
                self.venue_service
            )
            self.stats_processor = StatsDataProcessor(
                self.database_client, 
                self.redis_client, 
                self.kafka_client,
                self.infra_service,
                self.webhooks_service,
                self.websocket_service,
                self.venue_service
            )
            self.notification_processor = NotificationDataProcessor(
                self.database_client, 
                self.redis_client, 
                self.kafka_client,
                self.infra_service,
                self.webhooks_service,
                self.websocket_service,
                self.venue_service
            )
            self.topology_processor = TopologyDataProcessor(
                self.database_client,
                self.redis_client,
                self.kafka_client,
                self.infra_service,
                self.webhooks_service,
                self.websocket_service
            )

            # Initialize telemetry manager (singleton)
            print("getting telemetry manager instance")
            self.telemetry = TelemetryManager.get_instance()
            print("setting completed")
            self.telemetry.set_kafka_client(self.kafka_client)  # Set Kafka client in telemetry manager
            
            self.logger = logging.getLogger('consumer')
        except KeyError as keyErr:
            logger.exception(f"Constructor KeyNotFound Error: {keyErr} ")
            sys.exit(1)
        except Exception as err:
            logger.exception(f"Constructor Error: {err}")
            sys.exit(1)

    def topic_filter_layer(self, topic, message):
        start_time = time.time()
        job_status = False
        
        # Record message consumption
        self.telemetry.record_message_consumed()
        
        try:
            if (topic == self.kafka_topics_json['KAFKA_CONNECTION_TOPIC']):
                job_status = self.connection_processor.process_payload_controller(message) if not is_cgw_enabled else self.connection_processor.process_payload_cgw(message)

            if (topic == self.kafka_topics_json['KAFKA_STATE_TOPIC']):
                message = self.stats_processor.process_payload_cgw(message) if is_cgw_enabled else message
                # loop = asyncio.get_event_loop()
                # job_status = loop.run_until_complete(stats_ETL.process_payload(message))
                job_status = self.stats_processor.process_payload(message)
            
            if (topic == self.kafka_topics_json['KAFKA_AP_EVENTS_TOPIC'] or topic == self.kafka_topics_json['KAFKA_CLOUD_EVENTS_TOPIC']):
                # loop = asyncio.get_event_loop()
                # job_status = loop.run_until_complete(events_ETL.process_payload(topic, message))
                job_status = self.notification_processor.process_payload(topic, message)
            
            if (topic == self.kafka_topics_json['KAFKA_CLIENT_EVENTS_TOPIC']):
                print("inside client events topic")
                # message, topic = self.notification_processor.process_payload_cgw(topic, message)
                # loop = asyncio.get_event_loop()
                # job_status = loop.run_until_complete(events_ETL.process_payload(topic, message))
                job_status = self.topology_processor.process_payload(topic, message)
                # job_status = self.notification_processor.process_payload(topic, message)
            
            if job_status is True:
                self.kafka_client.consumer.commit()
                
            # Record processing time
            processing_time = time.time() - start_time
            self.telemetry.record_processing_time(processing_time)
            
            # Check and reset metrics if needed
            print("==================================================================checking and resetting metrics if needed")
            self.telemetry.check_and_reset_metrics()
                    
        except Exception as e:
            logger.exception(f"Error in topic_filter_layer: {e}")

    def start_pipeline(self):
        try:
            logger.debug("Kafka consumer initialized and ready to consume messages")
            while True:
                # Poll for messages with error handling
                kafka_payload = self.kafka_client.consumer.poll(0)
                if kafka_payload is None:
                    time.sleep(5)
                    continue
                if kafka_payload.value() is None or len(kafka_payload.value()) == 0 or kafka_payload.value == {}:
                    continue
                if kafka_payload.error():
                    # Handle topic-related errors gracefully
                    error_code = kafka_payload.error().code()
                    if error_code == KafkaError.UNKNOWN_TOPIC_OR_PART:
                        logger.error(f"Topic {kafka_payload.topic()} not available on kafka - Consumer could not be started for this topic")
                        continue
                    else:
                        raise KafkaException(kafka_payload.error())
                topic = kafka_payload.topic()
                try:
                    message = json.loads(kafka_payload.value())
                    self.topic_filter_layer(topic, message)
                except ValueError as valErr:
                    logger.exception(f"Value error occurred while processing Kafka payload: {valErr}")
                except Exception as payloadErr:
                    logger.exception(f"Unanticipated error occurred while processing Kafka payload: {payloadErr}")
        except Exception as topicException:
            logger.exception(f"Exception occurred while performing Kafka topic operation: {topicException}")

    def dummyTest(self, topic, message):
        try:
            self.topic_filter_layer(topic, message)
        except Exception as topicException:
            logger.exception(f"Kafka Topic Error {topicException}")

    def __del__(self):
        logger.info("Terminating script and releasing database resources")

if __name__ == "__main__":  # Main Function Call
    telemetryObject = TelemetryPipeline()
    logger.info("Initialization is completed. Starting telemetry pipeline.....")
    logger.info(r"""
    ___________    .__                         __                  __________.__              .__  .__               
    \__    ___/___ |  |   ____   _____   _____/  |________ ___.__. \______   \__|_____   ____ |  | |__| ____   ____  
    |    |_/ __ \|  | _/ __ \ /     \_/ __ \   __\_  __ <   |  |  |     ___/  \____ \_/ __ \|  | |  |/    \_/ __ \ 
    |    |\  ___/|  |_\  ___/|  Y Y  \  ___/|  |  |  | \/\___  |  |    |   |  |  |_> >  ___/|  |_|  |   |  \  ___/ 
    |____| \___  >____/\___  >__|_|  /\___  >__|  |__|   / ____|  |____|   |__|   __/ \___  >____/__|___|  /\___  >
                \/          \/      \/     \/             \/                   |__|        \/             \/     \/ 
    """)
    if is_cgw_enabled:
        logger.info("CGW setup running.")
    else:
        logger.info("controller setup running")
    telemetryObject.start_pipeline()

    # # For local testing
    # from testcase.state import state
    # while True:
    # telemetryObject.dummyTest("state", state)
        # time.sleep(3)

    # for i in range(1,10):
    # from testcase.alerts import *
    # telemetryObject.dummyTest("cloud_event_queue", alert_ack1)
    # while True:
    #     telemetryObject.dummyTest(state)
    #     time.sleep(5)


