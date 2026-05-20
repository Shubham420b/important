import os
import sys
from typing import Dict, List, Any
from confluent_kafka import Consumer, Producer, TopicPartition, KafkaError

from src.services.opentelemetry_service import TelemetryManager
from src.utils.logger import LoggerService
from src.config.kafka_config import KAFKA_CONSUMER_CONFIG, KAFKA_PRODUCER_CONFIG, KAFKA_TOPICS_JSON_CGW, KAFKA_TOPICS_JSON_CONTROLLER, KAFKA_TYPE

logger = LoggerService().get_logger(__name__, '/main/mainModule')

is_cgw_enabled = True if os.environ.get("CGW_MODE") is not None and os.environ.get("CGW_MODE").lower() == 'true' else False
class Singleton(type):
    """
    A metaclass for singleton purpose. Every singleton class should inherit from this class by 'metaclass=Singleton'.
    """
    _instances = {}

    def __call__(cls, *args, **kwargs):
        if cls not in cls._instances:
            cls._instances[cls] = super(Singleton, cls).__call__(*args, **kwargs)
        return cls._instances[cls]


class KafkaService(metaclass=Singleton):
    """
    A singleton service class for managing Kafka producer and consumer connections.
    Provides methods for producing and consuming messages from Kafka topics.
    """
    def __init__(
        self
    ) -> None:
        self.consumer: Consumer | None = None
        self.producer: Producer | None = None
        self._is_consumer_connected: bool = False
        self._is_producer_connected: bool = False
        self.telemetry = TelemetryManager.get_instance()
        
    def get_or_create_kafka_consumer(
        self
    ) -> None:
        """Get or create a Kafka consumer instance"""
        if not self.consumer or not self._is_consumer_connected:
            self._initiate_kafka_consumer()
    
    def get_or_create_kafka_producer(
        self
    ) -> None:
        """Get or create a Kafka producer instance"""
        if not self.producer or not self._is_producer_connected:
            self._initiate_kafka_producer()
    
    def get_kafka_topics_json(
        self
    ) -> Dict[str, str]:
        """Get Kafka topics JSON"""
        if is_cgw_enabled:
            return KAFKA_TOPICS_JSON_CGW
        else:
            return KAFKA_TOPICS_JSON_CONTROLLER

    def _print_assignment(
        self, 
        consumer: Consumer, 
        partitions: List[TopicPartition]
    ) -> None:
        """Callback for consumer partition assignment"""
        logger.debug(f"Kafka consumer assignment: {partitions}")
    
    def _producer_acknowledgement(
        self, 
        err: KafkaError | None, 
        msg: Any
    ) -> None:
        """Callback for producer message delivery"""
        if err is not None:
            logger.error(f"Kafka ACK | Kafka message delivery failed for topic: {msg.topic()}, message: {str(msg)}, error: {str(err)}")
            self.telemetry.record_kafka_produce_error()
        else:
            logger.debug(f"Kafka ACK | Kafka message successfully produced to topic: {msg.topic()}")
            self.telemetry.record_kafka_produced_message()

    def _parse_kafka_topics(
        self
    ) -> List[str]:
        """Parse Kafka topics from configuration"""
        kafka_topics_json = self.get_kafka_topics_json()
        logger.debug(f"Constructing Kafka topic string from environment variable: {kafka_topics_json}")
        kafka_topics_list: List[str] = []
        if len(kafka_topics_json) > 0:
            for each_topic in kafka_topics_json:
                kafka_topics_list.append(kafka_topics_json[each_topic])
            return kafka_topics_list
        else:
            logger.error("Kafka topic list is empty or missing in configuration")
            sys.exit(1)

    def _initiate_kafka_consumer(
        self
    ) -> None:
        """Initialize Kafka consumer connection"""
        logger.debug(f"Kafka consumer initialization: Deployment type set to {KAFKA_TYPE.upper()}")
        try:
            self.consumer = Consumer(KAFKA_CONSUMER_CONFIG)
            kafka_topics_list = self._parse_kafka_topics()
            self.consumer.subscribe(kafka_topics_list, on_assign=self._print_assignment)
            self._is_consumer_connected = True
            self.telemetry.update_kafka_consumer_status(True)
            logger.info(f"Kafka consumer successfully connected and subscribed to {len(kafka_topics_list)} topics: {kafka_topics_list}")
        except Exception as kafkaConnectError:
            self._is_consumer_connected = False
            self.telemetry.update_kafka_consumer_status(False)
            self.telemetry.record_kafka_consume_error()
            logger.error(f"Kafka consumer initialization failed: {kafkaConnectError}")
            raise
    
    def _initiate_kafka_producer(
        self
    ) -> None:
        """Initialize Kafka producer connection"""
        logger.debug(f"Kafka producer initialization: Deployment type set to {KAFKA_TYPE.upper()}")
        try:
            self.producer = Producer(KAFKA_PRODUCER_CONFIG)
            self._is_producer_connected = True
            self.telemetry.update_kafka_producer_status(True)
            logger.info("Kafka producer successfully connected to brokers")
        except Exception as kafkaConnectError:
            self._is_producer_connected = False
            self.telemetry.update_kafka_producer_status(False)
            self.telemetry.record_kafka_produce_error()
            logger.error(f"Kafka producer initialization failed: {kafkaConnectError}")
            raise
    
    def send_to_kafka(
        self, 
        topic: str, 
        payload: str, 
        message_key: int | None = None
    ) -> bool:
        """Send a message to a Kafka topic"""
        # logger.debug(f"Producing Kafka message to topic {topic} with value {payload}")
        try:
            if not self.producer or not self._is_producer_connected:
                self._initiate_kafka_producer()
            
            self.producer.produce(topic, payload, key=str(message_key) if message_key is not None else "", callback=self._producer_acknowledgement)
            self.producer.poll(0)
            return True
        except Exception as kafkaConnectError:
            logger.error(f"Kafka message delivery failed for topic: {topic}, message: {str(payload)}, error: {str(kafkaConnectError)}")            
            self.telemetry.record_kafka_produce_error()
            return False

    def _close_connections(
        self
    ) -> None:
        """Close all Kafka connections"""
        try:
            if self.consumer:
                self.consumer.close()
                self._is_consumer_connected = False
                self.telemetry.update_kafka_consumer_status(False)
            if self.producer:
                self.producer.flush()
                self._is_producer_connected = False
                self.telemetry.update_kafka_producer_status(False)
            logger.info("Kafka connections closed successfully")
        except Exception as e:
            logger.error(f"Error closing Kafka connections: {e}")
            self.telemetry.record_kafka_consume_error()
            self.telemetry.record_kafka_produce_error()

    def __del__(
        self
    ) -> None:
        """Cleanup method to ensure connections are closed when the object is destroyed"""
        self._close_connections()
