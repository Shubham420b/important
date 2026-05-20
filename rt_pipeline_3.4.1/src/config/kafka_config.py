import json
import os
from typing import Dict, Any

import boto3
from botocore.exceptions import ClientError


# Kafka type configuration
KAFKA_TYPE: str = os.environ["KAFKA_TYPE"]


# MSK Configuration
if KAFKA_TYPE == "msk":
    MSK_CLUSTER_ARN: str = os.environ["MSK_CLUSTER_ARN"]
    REGION: str = os.environ["REGION"]
    
    try:
        boto_kafka_client = boto3.client("kafka", region_name=REGION)
        response_json = boto_kafka_client.get_bootstrap_brokers(ClusterArn=MSK_CLUSTER_ARN)
        KAFKA_CLUSTER_URL: str = response_json["BootstrapBrokerStringTls"]
    except ClientError as e:
        raise RuntimeError(f"Failed to get MSK bootstrap brokers: {str(e)}")
    except KeyError:
        raise RuntimeError("Invalid response from MSK API")
else:
    KAFKA_CLUSTER_URL: str = os.environ["KAFKA_CLUSTER_URL"]


# Topic configuration
KAFKA_TOPICS_JSON_CONTROLLER: Dict[str, str] = {
    "KAFKA_STATE_TOPIC": "state",
    "KAFKA_CONNECTION_TOPIC": "connection",
    "KAFKA_AP_EVENTS_TOPIC": "device_event_queue",
    "KAFKA_CLOUD_EVENTS_TOPIC": "cloud_event_queue",
    "KAFKA_CLIENT_EVENTS_TOPIC": "topology",
}

KAFKA_TOPICS_JSON_CGW: Dict[str, str] = {
    "KAFKA_STATE_TOPIC": "state",
    "KAFKA_CONNECTION_TOPIC": "connection",
    "KAFKA_AP_EVENTS_TOPIC": "infra_realtime",
    "KAFKA_CLOUD_EVENTS_TOPIC": "cloud_event_queue",
    "KAFKA_CLIENT_EVENTS_TOPIC": "topology",
}

CGW_CNC_TOPIC = os.environ.get("CGW_CNC_TOPIC", "cnc")
CGW_CONNECTION_TOPIC = os.environ.get("CGW_CONNECTION_TOPIC", "connection")
CGW_TOPOLOGY_TOPIC = os.environ.get("CGW_TOPOLOGY_TOPIC", "topology")

INFRA_PAYLOAD_TOPIC = os.environ.get("INFRA_PAYLOAD_TOPIC")
INFRA_PAYLOAD_CATEGORY = os.environ.get("INFRA_PAYLOAD_CATEGORY")
KAFKA_AP_EVENTS_TOPIC = os.environ.get("KAFKA_AP_EVENTS_TOPIC")
WEBHOOK_TOPIC = os.environ.get("WEBHOOK_TOPIC", "cloud_webhooks_queue")
# WEBHOOK_TOPIC = "cloud_webhook"
WEBHOOK_PAYLOAD_CATEGORY = "send-webhook"


# Consumer group configuration
KAFKA_GROUP_ID: str = os.environ["KAFKA_GROUP_ID"]


# Consumer configuration
KAFKA_CONSUMER_CONFIG: Dict[str, Any] = {
    "bootstrap.servers": KAFKA_CLUSTER_URL,
    "group.id": KAFKA_GROUP_ID,
    "client.id": "telemetry-pipeline",
    "auto.offset.reset": "latest",
    "enable.auto.commit": False,
    
    "max.poll.interval.ms": 300000,
    "session.timeout.ms": 45000,
    "heartbeat.interval.ms": 3000,

    "fetch.min.bytes": 51200,
    "max.partition.fetch.bytes": 20971520,
    "auto.commit.interval.ms": 5000
}

# Producer configuration
KAFKA_PRODUCER_CONFIG: Dict[str, Any] = {
    "bootstrap.servers": KAFKA_CLUSTER_URL,
}

# Add SSL configuration for MSK
if KAFKA_TYPE == "msk":
    KAFKA_CONSUMER_CONFIG["security.protocol"] = "SSL"
    KAFKA_PRODUCER_CONFIG["security.protocol"] = "SSL"