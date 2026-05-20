import json

from src.services.database_service import DatabaseService
from src.services.kafka_service import KafkaService
from src.services.redis_service import RedisService
from src.utils.logger import LoggerService
from src.config.supported_events import cloud_events_json, alert_code_json

logger = LoggerService().get_logger(__name__, '/events/eventsModule')

class WebsocketService:
    def __init__(
        self, 
        database_client: DatabaseService, 
        redis_client: RedisService, 
        kafka_client: KafkaService
    ) -> None:
        self.database_client = database_client
        self.redis_client = redis_client
        self.kafka_client = kafka_client
        
    def push_notification_payload(
        self, 
        device_serial: str, 
        infra_metadata: dict, 
        payload_metadata: dict
    ) -> None:
        document_json = alert_code_json if payload_metadata.get("type") == "alert" else cloud_events_json if payload_metadata.get("type") == "event" else {}
        send_push_notification = document_json.get(payload_metadata.get("code"), {}).get("enable_push_notification")

        if send_push_notification:
            notification_title = document_json.get(payload_metadata.get("code"), {}).get("push_notification_title")
            notification_description = document_json.get(payload_metadata.get("code"), {}).get("push_notification_description")
            org_name = infra_metadata.get("org_name", "")
            infra_name = infra_metadata.get("infra_name", "")
            venue_name = infra_metadata.get("venue_name", "")
            infra_type = "Switch" if infra_metadata.get("infra_category") is not None and int(infra_metadata.get("infra_category")) == 2 else "AP"
            replacement_json = {
                "<org_name>": org_name,
                "<venue_name>": venue_name,
                "<infra_name>": infra_name,
                "<infra_type>": infra_type,
                "<ip_address>": payload_metadata.get("ip_address", ""),
                "<aaa_server>": payload_metadata.get("aaa_server", ""),
            }
            for old, new in replacement_json.items():
                notification_description = notification_description.replace(old, new)
                notification_title = notification_title.replace(old, new)

            push_payload_to_send = {
                "title": notification_title,
                "body": notification_description,
                "data": {
                    "category": "infra_overview",
                    "payload": {
                        "org_id": infra_metadata.get("org_id"),
                        "category": "alarm",
                        "infra_id": infra_metadata.get("infra_id"),
                        "org_name": org_name,
                        "severity": "Minor" if payload_metadata.get("impact") == 0 else "Major" if payload_metadata.get("impact") == 1 else "Critical" if payload_metadata.get("impact") == 2 else None,
                        "venue_id": infra_metadata.get("venue_id"),
                        "timestamp": str(payload_metadata.get("timestamp")),
                        "infra_name": infra_name,
                        "venue_name": venue_name,
                        "description": notification_description,
                        "display_name": notification_title,
                        "device_serial": device_serial,
                    },
                },
            }
            self.kafka_client.send_to_kafka("cloud_firebase", json.dumps(push_payload_to_send).encode('utf-8'))


    def send_websocket_payload(
        self, 
        event_details: dict, 
        infra_metadata: dict
    ) -> None:
        event_type = event_details.get("event_type")

        common_data = {
            "orgId": event_details.get("org_id"),
            "macAddress": event_details.get("device_serial"),
            "venueId": event_details.get("venue_id"),
            "infraId": infra_metadata.get("infra_id"),
            "infraName": infra_metadata.get("infra_name"),
            "venueName": infra_metadata.get("venue_name"),
        }

        event_mappings = {
            "client.join": {
                "category": "UE_REALTIME_EVENT",
                "subcategory": "DEVICE_CONNECT",
                "extra_data": {
                    "channel": event_details.get("channel"),
                    "band": event_details.get("band"),
                    "clientMac": event_details.get("mac"),
                    "ssid": event_details.get("ssid"),
                    "clientType": "wireless",
                    "lastStatusAt": str(event_details.get("timestamp")),
                    "rssi": event_details.get("rssi"),
                    "vendor": event_details.get("vendor"),
                },
            },
            "client.leave": {
                "category": "UE_REALTIME_EVENT",
                "subcategory": "DEVICE_DISCONNECT",
                "extra_data": {
                    "clientMac": event_details.get("mac"),
                    "clientType": "wireless",
                },
            },
            "stp.loop-detected": {
                "category": "SWITCH_EVENT",
                "subcategory": "LOOP_DETECTED",
                "extra_data": {
                    "port": json.loads(event_details.get("payload") or "{}").get("port"),
                    "protocol": "stp",
                },
            },
            "rstp.loop-detected": {
                "category": "SWITCH_EVENT",
                "subcategory": "LOOP_DETECTED",
                "extra_data": {
                    "port": json.loads(event_details.get("payload") or "{}").get("port"),
                    "protocol": "rstp",
                },
            },
            "stp.loop-cleared": {
                "category": "SWITCH_EVENT",
                "subcategory": "LOOP_CLEARED",
                "extra_data": {
                    "port": json.loads(event_details.get("payload") or "{}").get("port"),
                    "protocol": "stp",
                },
            },
            "rstp.loop-cleared": {
                "category": "SWITCH_EVENT",
                "subcategory": "LOOP_CLEARED",
                "extra_data": {
                    "port": json.loads(event_details.get("payload") or "{}").get("port"),
                    "protocol": "rstp",
                },
            },
            "stp.state-change": {
                "category": "SWITCH_EVENT",
                "subcategory": "STATE_CHANGE",
                "extra_data": {
                    "port": json.loads(event_details.get("payload") or "{}").get("port"),
                    "old_state": json.loads(event_details.get("payload") or "{}").get(
                        "old_state"
                    ),
                    "new_state": json.loads(event_details.get("payload") or "{}").get(
                        "new_state"
                    ),
                    "protocol": "stp",
                },
            },
            "rstp.state-change": {
                "category": "SWITCH_EVENT",
                "subcategory": "STATE_CHANGE",
                "extra_data": {
                    "port": json.loads(event_details.get("payload") or "{}").get("port"),
                    "old_state": json.loads(event_details.get("payload") or "{}").get(
                        "old_state"
                    ),
                    "new_state": json.loads(event_details.get("payload") or "{}").get(
                        "new_state"
                    ),
                    "protocol": "rstp",
                },
            },
            "wired.carrier-up": {
                "category": "INFRASTRUCTURE_EVENT",
                "subcategory": "CARRIER_UP",
                "extra_data": {
                    "port": json.loads(event_details.get("payload") or "{}").get("name"),
                },
            },
            "wired.carrier-down": {
                "category": "INFRASTRUCTURE_EVENT",
                "subcategory": "CARRIER_DOWN",
                "extra_data": {
                    "port": json.loads(event_details.get("payload") or "{}").get("name"),
                },
            },
        }

        event_mapping = event_mappings.get(event_type)

        if event_mapping:
            data = {**common_data, **event_mapping["extra_data"]}

            event_to_send = {
                "id": "rtp",
                "message": {
                    "category": event_mapping["category"],
                    "data": {"category": event_mapping["subcategory"], "data": data},
                },
            }
            self.kafka_client.send_to_kafka("cloud_websocket", json.dumps(event_to_send).encode('utf-8'))