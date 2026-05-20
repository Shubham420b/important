import time
import os
import logging
from typing import Any, Iterable
import confluent_kafka
from opentelemetry import metrics
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.metrics import Observation, CallbackOptions

from src.config.kafka_config import KAFKA_TOPICS_JSON_CONTROLLER, KAFKA_TOPICS_JSON_CGW
from src.utils.logger import LoggerService

logger = LoggerService().get_logger(__name__, "/main/mainModule")

is_cgw_enabled = True if os.environ.get("CGW_MODE") is not None and os.environ.get("CGW_MODE").lower() == 'true' else False

class TelemetryManager:
    """Singleton class for managing OpenTelemetry metrics across the application."""
    _instance = None
    _initialized = False
    
    def __new__(cls):
        if cls._instance is None:
            cls._instance = super(TelemetryManager, cls).__new__(cls)
        return cls._instance
    
    def __init__(
        self
    ) -> None:
        # Only initialize once to prevent multiple setup calls
        if TelemetryManager._initialized:
            logger.debug("TelemetryManager already initialized, skipping setup")
            return
            
        logger.debug("Initializing TelemetryManager (Singleton)")
        self.connection_status = False
        self.setup_telemetry()
        self.reset_counters()
        self.topic_partitions_data = []  # Store topic partition data for lag calculation
        self.kafka_client = None  # Will be set by the pipeline
        TelemetryManager._initialized = True
        logger.debug(f"TelemetryManager initialized. Connection status: {self.connection_status}")

    @classmethod
    def get_instance(cls):
        """Get the singleton instance of TelemetryManager."""
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    def setup_telemetry(
        self
    ) -> None:
        """Initialize OpenTelemetry configuration and metrics."""
        try:
            logger.debug("Setting up OpenTelemetry configuration")
            otel_endpoint = os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT")
            logger.debug(f"OTEL_EXPORTER_OTLP_ENDPOINT: {otel_endpoint}")
            
            if metrics.get_meter_provider() is not None:
                logger.info("MeterProvider already exists, reusing existing configuration")
                self.connection_status = True
            else:
                logger.debug("Creating new MeterProvider")
                resource = Resource.create({"service.name": "telemetry-pipeline"})
                logger.debug(f"Created resource: {resource}")
                
                otlp_exporter = OTLPMetricExporter(
                    endpoint=otel_endpoint,
                    insecure=False,
                    timeout=30
                )
                logger.debug("Created OTLP exporter")
                
                metric_reader = PeriodicExportingMetricReader(
                    exporter=otlp_exporter,
                    export_interval_millis=300000,
                    export_timeout_millis=30000
                )
                logger.debug("Created PeriodicExportingMetricReader with 300s interval")
                
                provider = MeterProvider(resource=resource, metric_readers=[metric_reader])
                metrics.set_meter_provider(provider)
                logger.debug("Set meter provider")
                self.connection_status = True

            self.meter = metrics.get_meter(__name__)
            logger.debug("Created meter instance")
            
            # Kafka metrics
            self.kafka_consumer_status = self.meter.create_observable_gauge(
                name="kafka_consumer_connection_status",
                description="Current Kafka consumer connection status (1=connected, 0=disconnected)",
                callbacks=[self._get_kafka_consumer_status]
            )
            self.kafka_producer_status = self.meter.create_observable_gauge(
                name="kafka_producer_connection_status",
                description="Current Kafka producer connection status (1=connected, 0=disconnected)",
                callbacks=[self._get_kafka_producer_status]
            )            
            self.messages_consumed_counter = self.meter.create_counter(
                name="kafka_messages_consumed_total",
                description="Total number of Kafka messages consumed in the last 5 minutes"
            )
            self.kafka_produced_messages_counter = self.meter.create_counter(
                name="kafka_produced_messages_total",
                description="Total number of messages produced to Kafka in the last 5 minutes"
            )            
            self.consumption_throughput = self.meter.create_histogram(
                name="kafka_consumption_throughput",
                description="Kafka message consumption throughput in messages per second"
            )
            self.processing_throughput = self.meter.create_histogram(
                name="message_processing_throughput",
                description="Message processing throughput in messages per second"
            )
            self.kafka_consume_error_counter = self.meter.create_counter(
                name="kafka_consume_errors_total",
                description="Total number of Kafka consumption errors in the last 5 minutes"
            )
            self.kafka_produce_error_counter = self.meter.create_counter(
                name="kafka_produce_errors_total",
                description="Total number of Kafka production errors in the last 5 minutes"
            )

            # Create per-topic lag metrics
            self.topic_lags = {
                'state': self.meter.create_histogram(
                    name="kafka_lag_state",
                    description="Kafka lag for state topic"
                ),
                'connection': self.meter.create_histogram(
                    name="kafka_lag_connection",
                    description="Kafka lag for connection topic"
                ),
                'device_event_queue': self.meter.create_histogram(
                    name="kafka_lag_device_events",
                    description="Kafka lag for device events topic"
                ),
                'cloud_event_queue': self.meter.create_histogram(
                    name="kafka_lag_cloud_events",
                    description="Kafka lag for cloud events topic"
                ),
                'infra_realtime': self.meter.create_histogram(
                    name="kafka_lag_infra_realtime",
                    description="Kafka lag for infra realtime topic"
                )
            }
            self.processing_time = self.meter.create_histogram(
                name="message_processing_time",
                description="Average time taken for message processing"
            )

            # Redis metrics
            self.redis_error_counter = self.meter.create_counter(
                name="redis_errors_total",
                description="Total number of Redis errors in the last 5 minutes"
            )
            self.redis_reconnect_counter = self.meter.create_counter(
                name="redis_reconnects_total",
                description="Total number of Redis reconnection attempts in the last 5 minutes"
            )
            self.redis_connect_counter = self.meter.create_counter(
                name="redis_connects_total",
                description="Total number of Redis connection attempts in the last 5 minutes"
            )
            self.redis_connection_status = self.meter.create_observable_gauge(
                name="redis_connection_status",
                description="Current Redis connection status (1=connected, 0=disconnected)",
                callbacks=[self._get_redis_connection_status]
            )
            
            # Database metrics
            self.database_error_counter = self.meter.create_counter(
                name="database_errors_total",
                description="Total number of database errors in the last 5 minutes"
            )
            self.database_reconnect_counter = self.meter.create_counter(
                name="database_reconnects_total",
                description="Total number of database reconnection attempts in the last 5 minutes"
            )
            self.database_connect_counter = self.meter.create_counter(
                name="database_connects_total",
                description="Total number of database connection attempts in the last 5 minutes"
            )
            self.database_connection_status = self.meter.create_observable_gauge(
                name="database_connection_status",
                description="Current database connection status (1=connected, 0=disconnected)",
                callbacks=[self._get_database_connection_status]
            )
                        
            # Add metric push status counter
            self.metric_push_status = self.meter.create_counter(
                name="metric_push_status",
                description="Status of metric pushes (1 for success, 0 for failure)"
            )

            # Test connection
            try:
                # Try to create a test metric to verify connection
                test_meter = metrics.get_meter("connection_test")
                test_counter = test_meter.create_counter("test_connection")
                test_counter.add(1)
                logger.info("OpenTelemetry connection established successfully")
            except Exception as conn_err:
                logger.error(f"Failed to establish OpenTelemetry connection: {conn_err}")
                self.connection_status = False
                raise
            
        except Exception as e:
            logger.error(f"Error setting up telemetry: {e}")
            self.connection_status = False
            raise



    def reset_counters(
        self
    ) -> None:
        """Reset all counters to initial state."""
        logger.debug("Resetting all telemetry counters to initial state")
        self.total_messages_consumed = 0
        self.total_processing_time = 0
        self.last_reset_time = time.time()
        # Initialize Redis connection status (only if not already set)
        if not hasattr(self, 'redis_connection_status'):
            print("initializing redis connection status to 0")
            self.redis_connection_status = 0
        self.total_redis_errors = 0
        self.total_redis_reconnects = 0
        self.total_redis_connects = 0
        # Initialize Database connection status (only if not already set)
        if not hasattr(self, 'database_connected'):
            self.database_connected = 0
        self.database_errors = 0
        self.database_reconnects = 0
        self.database_connects = 0
        # Initialize Kafka connection status (only if not already set)
        if not hasattr(self, 'kafka_consumer_connected'):
            self.kafka_consumer_connected = 0
        if not hasattr(self, 'kafka_producer_connected'):
            self.kafka_producer_connected = 0
        self.kafka_consume_errors = 0
        self.kafka_produce_errors = 0
        self.kafka_produced_messages = 0
        self.topic_partitions_data = []  # Reset topic partition data

    def _get_kafka_consumer_status(self, options: CallbackOptions) -> Iterable[Observation]:
        """Callback function for kafka consumer status observable gauge."""
        value = getattr(self, 'kafka_consumer_connected', 0)
        yield Observation(value)

    def _get_kafka_producer_status(self, options: CallbackOptions) -> Iterable[Observation]:
        """Callback function for kafka producer status observable gauge."""
        value = getattr(self, 'kafka_producer_connected', 0)
        yield Observation(value)

    def _get_redis_connection_status(self, options: CallbackOptions) -> Iterable[Observation]:
        """Callback function for redis connection status observable gauge."""
        value = getattr(self, 'redis_connection_status', 0)
        yield Observation(value)

    def _get_database_connection_status(self, options: CallbackOptions) -> Iterable[Observation]:
        """Callback function for database connection status observable gauge."""
        value = getattr(self, 'database_connected', 0)
        yield Observation(value)

    def record_message_consumed(
        self
    ) -> None:
        """Record a message consumption event."""
        if not self.connection_status:
            logger.warning("Attempting to record metrics without OpenTelemetry connection")
            return
        self.total_messages_consumed += 1
        self.messages_consumed_counter.add(1)
        logger.debug(f"Recorded message consumed. Total: {self.total_messages_consumed}")

    def record_processing_time(
        self, 
        processing_time: float
    ) -> None:
        """Record message processing time."""
        if not self.connection_status:
            return
        self.total_processing_time += processing_time

    def record_kafka_lag(
        self, 
        topic_partitions: list
    ) -> None:
        """Store Kafka lag data for later calculation."""
        if not self.connection_status:
            return
        self.topic_partitions_data = topic_partitions

    def _calculate_and_record_lag(
        self
    ) -> None:
        """Calculate and record Kafka lag metrics."""
        if not self.connection_status or not self.topic_partitions_data:
            return
            
        try:
            # Group lags by topic
            topic_lags = {}
            for topic, partition, high_watermark, consumer_offset in self.topic_partitions_data:
                if consumer_offset < 0:  # Skip invalid offsets
                    continue
                lag = high_watermark - consumer_offset
                if topic not in topic_lags:
                    topic_lags[topic] = 0
                topic_lags[topic] += lag
                logger.debug(f"Topic: {topic}, Partition: {partition}, Lag: {lag}")
            
            # Record lag for each topic
            for topic, lag in topic_lags.items():
                if topic in self.topic_lags:
                    self.topic_lags[topic].record(lag)
                    logger.debug(f"Recorded lag for topic {topic}: {lag}")
                else:
                    logger.warning(f"No metric configured for topic: {topic}")
        except Exception as e:
            logger.error(f"Error recording Kafka lag: {e}")

    def set_kafka_client(
        self, 
        kafka_client: Any
    ) -> None:
        """Set the Kafka client instance."""
        self.kafka_client = kafka_client

    def _calculate_topic_partitions(
        self
    ) -> list:
        """Calculate topic partitions and their lags."""
        if not self.kafka_client or not self.kafka_client.consumer:
            logger.warning("Kafka client not available for lag calculation")
            return []

        try:
            topic_partitions = []
            kafka_topics_json = KAFKA_TOPICS_JSON_CGW if is_cgw_enabled else KAFKA_TOPICS_JSON_CONTROLLER
            for topic_name in kafka_topics_json.values():
                # Get all partitions for the topic
                metadata = self.kafka_client.consumer.list_topics(topic_name)
                if topic_name in metadata.topics:
                    for partition in metadata.topics[topic_name].partitions:
                        # Create TopicPartition object
                        topic_partition = confluent_kafka.TopicPartition(topic_name, partition)
                        # Get high watermark and consumer offset
                        high_watermark = self.kafka_client.consumer.get_watermark_offsets(
                            topic_partition
                        )[1]  # Get high watermark
                        consumer_offset = self.kafka_client.consumer.position(
                            [topic_partition]
                        )[0].offset  # Get offset from the first (and only) TopicPartition
                        topic_partitions.append((topic_name, partition, high_watermark, consumer_offset))
            
            logger.debug(f"Calculated topic partitions: {topic_partitions}")
            return topic_partitions
        except Exception as e:
            logger.error(f"Error calculating topic partitions: {e}")
            logger.exception(e)
            return []

    def check_and_reset_metrics(
        self
    ) -> None:
        """Check if metrics need to be reset and exported."""
        logger.debug(f"check_and_reset_metrics called. Connection status: {self.connection_status}")
        print("current redis status is ", self.redis_connection_status)
        print("current database status is ", self.database_connected)
        print("current kafka consumer status is ", self.kafka_consumer_connected)
        print("current kafka producer status is ", self.kafka_producer_connected)
        if not self.connection_status:
            logger.warning("Attempting to push metrics without OpenTelemetry connection")
            return
            
        current_time = time.time()
        time_diff = current_time - self.last_reset_time
        
        logger.debug(f"Time since last reset: {time_diff:.1f}s (threshold: 300s)")
        logger.debug(f"Messages consumed so far: {self.total_messages_consumed}")
        
        if time_diff >= 30:  # 5 minutes
            try:
                logger.debug(f"=== OpenTelemetry Metrics Push (Interval: {time_diff:.1f}s) ===")
                
                if self.total_messages_consumed > 0:
                    avg_processing_time = self.total_processing_time / self.total_messages_consumed
                    throughput = self.total_messages_consumed / time_diff
                    
                    # Debug log all metrics being pushed
                    logger.debug(f"KAFKA METRICS:")
                    logger.debug(f"  - Messages Consumed: {self.total_messages_consumed}")
                    logger.debug(f"  - Processing Throughput: {throughput:.2f} msg/s")
                    logger.debug(f"  - Consumption Throughput: {throughput:.2f} msg/s")
                    logger.debug(f"  - Average Processing Time: {avg_processing_time:.4f}s")
                    logger.debug(f"  - Consume Errors: {self.kafka_consume_errors}")
                    logger.debug(f"  - Produce Errors: {self.kafka_produce_errors}")
                    logger.debug(f"  - Produced Messages: {self.kafka_produced_messages}")
                    logger.debug(f"  - Consumer Status: {self.kafka_consumer_connected}")
                    logger.debug(f"  - Producer Status: {self.kafka_producer_connected}")
                    
                    logger.debug(f"REDIS METRICS:")
                    logger.debug(f"  - Connection Status: {self.redis_connection_status}")
                    logger.debug(f"  - Errors: {self.total_redis_errors}")
                    logger.debug(f"  - Reconnects: {self.total_redis_reconnects}")
                    logger.debug(f"  - Connects: {self.total_redis_connects}")
                    
                    logger.debug(f"DATABASE METRICS:")
                    logger.debug(f"  - Connection Status: {self.database_connected}")
                    logger.debug(f"  - Errors: {self.database_errors}")
                    logger.debug(f"  - Reconnects: {self.database_reconnects}")
                    logger.debug(f"  - Connects: {self.database_connects}")
                    
                    self.processing_throughput.record(throughput)
                    self.consumption_throughput.record(throughput)
                    self.processing_time.record(avg_processing_time)
                    
                    # Calculate topic partitions and record lag metrics
                    topic_partitions = self._calculate_topic_partitions()
                    self.record_kafka_lag(topic_partitions)
                    self._calculate_and_record_lag()
                    
                    # Log Kafka lag metrics
                    if self.topic_partitions_data:
                        logger.debug(f"KAFKA LAG METRICS:")
                        topic_lags = {}
                        for topic, partition, high_watermark, consumer_offset in self.topic_partitions_data:
                            if consumer_offset >= 0:
                                lag = high_watermark - consumer_offset
                                if topic not in topic_lags:
                                    topic_lags[topic] = 0
                                topic_lags[topic] += lag
                        for topic, total_lag in topic_lags.items():
                            logger.debug(f"  - {topic}: {total_lag} messages behind")
                    
                    # Record successful metric push
                    self.metric_push_status.add(1)
                    logger.info("Successfully pushed metrics to OpenTelemetry")
                    logger.debug("=== End OpenTelemetry Metrics Push ===")
                else:
                    logger.debug("No messages consumed in this interval, skipping metric push")
                
                self.reset_counters()
            except Exception as e:
                logger.error(f"Error pushing metrics: {e}")
                # Record failed metric push
                self.metric_push_status.add(0)
                logger.exception(e)
        else:
            logger.debug(f"Time threshold not met yet. Need {300 - time_diff:.1f} more seconds")

    def force_metrics_push(self) -> None:
        """Force metrics push for testing purposes."""
        logger.info("FORCING METRICS PUSH FOR TESTING")
        if not self.connection_status:
            logger.error("Cannot force push - no OpenTelemetry connection")
            return
        
        # Force a metric to be sent
        test_counter = self.meter.create_counter("test_force_push")
        test_counter.add(1)
        logger.info("Forced test metric push completed")


    # Database metrics methods
    def update_database_connection_status(
        self, 
        is_connected: bool
    ) -> None:
        """Update database connection status."""
        if not self.connection_status:
            return
        
        # Set current connection status (1=connected, 0=disconnected)
        status_value = 1 if is_connected else 0
        self.database_connected = status_value
        logger.debug(f"Set database connection status: {status_value}")

    def record_database_connect(
        self
    ) -> None:
        """Record a database connection event."""
        if not self.connection_status:
            return
        self.database_connects += 1
        self.database_connect_counter.add(1)
        logger.debug(f"Recorded database connect. Total connects: {self.database_connects}")

    def record_database_error(
        self
    ) -> None:
        """Record a database error event."""
        if not self.connection_status:
            return
        self.database_errors += 1
        self.database_error_counter.add(1)
        logger.debug(f"Recorded database error. Total errors: {self.database_errors}")

    def record_database_reconnect(
        self
    ) -> None:
        """Record a database reconnection event."""
        if not self.connection_status:
            return
        self.database_reconnects += 1
        self.database_reconnect_counter.add(1)




    # Kafka metrics methods
    def update_kafka_consumer_status(
        self, 
        is_connected: bool
    ) -> None:
        """Update Kafka consumer connection status."""
        if not self.connection_status:
            return
        
        # Set current connection status (1=connected, 0=disconnected)
        status_value = 1 if is_connected else 0
        self.kafka_consumer_connected = status_value
        logger.debug(f"Set Kafka consumer connection status: {status_value}")

    def update_kafka_producer_status(
        self, 
        is_connected: bool
    ) -> None:
        """Update Kafka producer connection status."""
        if not self.connection_status:
            return
        
        # Set current connection status (1=connected, 0=disconnected)
        status_value = 1 if is_connected else 0
        self.kafka_producer_connected = status_value
        logger.debug(f"Set Kafka producer connection status: {status_value}") 

    def record_kafka_consume_error(
        self
    ) -> None:
        """Record a Kafka consumption error event."""
        if not self.connection_status:
            return
        self.kafka_consume_errors += 1
        self.kafka_consume_error_counter.add(1)
        logger.debug(f"Recorded Kafka consume error. Total errors: {self.kafka_consume_errors}")

    def record_kafka_produce_error(
        self
    ) -> None:
        """Record a Kafka production error event."""
        if not self.connection_status:
            return
        self.kafka_produce_errors += 1
        self.kafka_produce_error_counter.add(1)

    def record_kafka_produced_message(
        self
    ) -> None:
        """Record a Kafka message production event."""
        if not self.connection_status:
            return
        self.kafka_produced_messages += 1
        self.kafka_produced_messages_counter.add(1)
        logger.debug(f"Recorded Kafka produced message. Total produced: {self.kafka_produced_messages}")

    
    ## Redis metrics methods

    def update_redis_connection_status(
        self, 
        is_connected: bool
    ) -> None:
        """Update Redis connection status."""
        logger.debug(f"Updating Redis connection status from {getattr(self, 'redis_connection_status', 0)} to {'connected' if is_connected else 'disconnected'}")
        if not self.connection_status:
            return
        
        # Set current connection status (1=connected, 0=disconnected)
        status_value = 1 if is_connected else 0
        self.redis_connection_status = status_value
        logger.debug(f"Set Redis connection status: {status_value}")

    def record_redis_connect(
        self
    ) -> None:
        """Record a Redis connection event."""
        if not self.connection_status:
            return
        self.total_redis_connects += 1
        self.redis_connect_counter.add(1)
        logger.debug(f"Recorded Redis connect. Total connects: {self.total_redis_connects}")


    def record_redis_error(
        self
    ) -> None:
        """Record a Redis error event."""
        if not self.connection_status:
            return
        self.total_redis_errors += 1
        self.redis_error_counter.add(1)
        logger.debug(f"Recorded Redis error. Total errors: {self.total_redis_errors}")

    def record_redis_reconnect(
        self
    ) -> None:
        """Record a Redis reconnection event."""
        if not self.connection_status:
            return
        self.total_redis_reconnects += 1
        self.redis_reconnect_counter.add(1)
        logger.debug(f"Recorded Redis reconnect. Total reconnects: {self.total_redis_reconnects}")
        # self.redis_reconnects += 1

