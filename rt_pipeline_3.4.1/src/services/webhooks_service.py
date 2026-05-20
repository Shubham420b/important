import pytz
import json
from datetime import datetime

from src.services.kafka_service import KafkaService
from src.services.redis_service import RedisService
from src.services.database_service import DatabaseService

from src.utils import datetime_utils
from src.utils.logger import LoggerService
from src.config.supported_events import ap_events_json, cloud_events_json, reboot_reason_map
from src.config.kafka_config import WEBHOOK_PAYLOAD_CATEGORY, WEBHOOK_TOPIC

logger = LoggerService().get_logger(__name__, '/events/eventsModule')

class WebhooksService:
    def __init__(
        self, 
        database_client: DatabaseService, 
        redis_client: RedisService, 
        kafka_client: KafkaService
    ) -> None:
        self.database_client = database_client
        self.redis_client = redis_client
        self.kafka_client = kafka_client
    
    def _get_webhooks_metadata_from_database(
        self, 
        org_id: int
    ) -> list:
        """Get webhooks metadata from database with improved error handling."""
        try:
            query = f"""
                SELECT webhook_id, org_id 
                FROM webhooks 
                WHERE org_id IN (
                    SELECT msp_id 
                    FROM "Organization" 
                    WHERE org_id = %s AND is_active = true
                ) AND enabled = true
            """
            query_value = (org_id,)
            db_result = self.database_client.get_database_data(query, query_value)
            
            if not db_result:
                logger.debug(f"No active webhooks found for org_id {org_id}")
                return None
                
            logger.debug(f"Found {len(db_result)} webhook(s) for org_id {org_id}")
            return db_result
            
        except Exception as err:
            logger.error(f"Database error while getting webhooks metadata for org {org_id}: {err}", exc_info=True)
            return None

    def generate_webhook_payload(
        self, 
        org_id: int, 
        webhook_json: dict, 
        msp_id: int, 
        event_type: str = ""
    ) -> dict:
        payload_to_send = {}
        payload_to_send["id"] = "unknown"
        payload_to_send["message"] = {}
        payload_to_send["message"]["category"] = WEBHOOK_PAYLOAD_CATEGORY
        payload_to_send["message"]["data"] = {}
        payload_to_send["message"]["data"]["org_id"] = org_id
        payload_to_send["message"]["data"]["msp_id"] = msp_id
        payload_to_send["message"]["data"]["webhook_json"] = webhook_json
        payload_to_send["message"]["data"]["event_type"] = event_type

        return payload_to_send
    
    def send_webhook_payload(
        self, 
        org_id: int, 
        webhook_json: dict, 
        event_type: str = ""
    ) -> None:
        try:
            # Get webhooks metadata from database (no caching)
            webhooks_metadata = self._get_webhooks_metadata_from_database(org_id)
            if not webhooks_metadata:
                logger.info(f"No webhooks metadata found for org {org_id}")
                return
            
            webhook_id = webhooks_metadata[0][0]
            msp_id = webhooks_metadata[0][1]

            # Get webhook queue limit - convert to int with default 0
            redis_queue_key = f"webhook_event_queue_{msp_id}"
            webhook_queue_limit = self.redis_client.get_value(redis_queue_key)
            webhook_queue_limit = int(webhook_queue_limit) if webhook_queue_limit else 0

            # Early return if queue limit exceeded
            if webhook_queue_limit >= 1000:
                logger.warning(f"Webhook queue limit {webhook_queue_limit} reached for msp {msp_id}. Skipping webhook payload: {webhook_json}")
                
                # Prepare error data
                error_data = {"error": {"statusCode": 888, "message": "Webhook queue limit reached"}}
                insert_query = """INSERT INTO webhook_events 
                    (timestamp, webhook_id, org_id, payload, status_code, category, error) 
                    VALUES (%s, %s, %s, %s, %s, %s, %s)"""
                insert_params = [
                    webhook_json["timestamp"], 
                    webhook_id, 
                    webhook_json["payload"]["org"]["id"], 
                    json.dumps(webhook_json), 
                    888, 
                    webhook_json["type"], 
                    json.dumps(error_data)
                ]
                self.database_client.single_store_to_database(insert_query, insert_params)
                self.database_client.connection.commit()
                return

            # Generate and send webhook payload
            payload_to_send = self.generate_webhook_payload(org_id, webhook_json, msp_id, event_type)
            logger.debug(f"Sending webhook payload for msp {msp_id}, org {org_id}: {payload_to_send}")
            
            # Send to Kafka
            self.kafka_client.send_to_kafka(WEBHOOK_TOPIC, json.dumps(payload_to_send).encode("utf-8"), msp_id)

            # Increment webhook queue counter
            self.redis_client.set_value_webhook(redis_queue_key, 1)

        except KeyError as key_err:
            logger.error(f"Missing required key in webhook_json: {key_err}")
        except Exception as err:
            logger.error(f"Error occurred while sending webhook payload: {err}", exc_info=True)

    def process_webhook_payload(
        self, 
        infra_context: dict,
        alert_code: str, 
        payload: dict, 
        alert_description: str
    ) -> None:
        try:
            inner_payload = payload.get("payload", {})
            org_id = inner_payload.get("org", {}).get("id")

            query = f"""select display_name from "Organization" where org_id = %s"""
            query_value = (org_id,)
            db_result = self.database_client.get_database_data(query, query_value)

            if not db_result and len(db_result) == 0:
                logger.warning("No org found")
                return
            else:
                db_result = db_result[0]
                org_name = db_result[0]

            payload["payload"]["org"]["name"] = org_name

            webhook_json = {}
            webhook_json_inner_payload = {}
            webhook_json["type"] = "alarm"
            webhook_json["timestamp"] = datetime_utils.epoch_to_utc(payload.get("timestamp")).strftime("%Y-%m-%d %H:%M:%S")
            webhook_json_inner_payload["org"] = inner_payload.get("org", {})
            webhook_json_inner_payload["venue"] = inner_payload.get("venue", {})
            if inner_payload.get("infra"):
                webhook_json_inner_payload["infra"] = inner_payload.get("infra", {})
                webhook_json_inner_payload["infra"]["model"] = infra_context.get("infra_metadata", {}).get("infra_type")
            webhook_json_inner_payload["alarm_id"] = inner_payload.get("alarm_id")
            webhook_json_inner_payload["display_name"] = payload.get("display_name")
            alert_code = alert_code
            metadata = inner_payload.get("metadata", {})
            webhook_json_inner_payload["description"] = alert_description
            webhook_json_inner_payload["severity"] = payload.get("impact").lower()
            webhook_json_inner_payload["status"] = inner_payload.get("status")
            webhook_json["payload"] = webhook_json_inner_payload
            self.send_webhook_payload(org_id, webhook_json)
        except KeyError as kErr:
            logger.error(f"Process webhook payload | KeyError {kErr}")
        except Exception as Err:
            logger.error(f"Process webhook payload | Error {Err}")


    def generate_schedule_webhook_json_payload(
        self,
        timestamp: datetime,
        event_type: str,
        payload: dict,
        topic: str,
        display_name: str,
        severity: str,
        event_description: str
    ) -> tuple:
        try:
            org_id = payload.get("msp_id")
            meta_data_query = f"""
                SELECT display_name
                FROM public.\"Organization\"
                WHERE org_id = %s
            """
            meta_data_query_value = (org_id,)

            query_result = self.database_client.get_database_data(meta_data_query, meta_data_query_value)
            if query_result is None or len(query_result) == 0:
                logger.debug(f"No data found for org_id: {org_id} in db")
                return None, None
            query_result = query_result[0]

            webhook_json = {}

            webhook_json["type"] = "event"
            webhook_json["timestamp"] = timestamp.strftime("%Y-%m-%d %H:%M:%S")

            webhook_json_inner_payload = {}

            org_json = {}
            org_json["id"] = org_id
            org_json["name"] = query_result[0]
            webhook_json_inner_payload["org"] = org_json

            webhook_json_inner_payload["display_name"] = display_name
            webhook_json_inner_payload["description"] = event_description
            webhook_json_inner_payload["firmware_version"] = payload.get("firmware_version")
            webhook_json_inner_payload["schedule_id"] = payload.get("schedule_id")
            if payload.get("scheduled_date"):
                webhook_json_inner_payload["scheduled_date"] = payload.get("scheduled_date")
            webhook_json_inner_payload["status"] = payload.get("status")
            webhook_json_inner_payload["schedule_name"] = payload.get("schedule_name")
            webhook_json_inner_payload["severity"] = severity.lower()

            webhook_json["payload"] = webhook_json_inner_payload

            return org_id, webhook_json
        except Exception as e:
            logger.error(f"Error in generate_schedule_webhook_json_payload: {e}")
            return None, None

    def generate_events_webhook_json_payload(
        self, 
        venue_id: int, 
        serial_number: str, 
        timestamp: datetime, 
        event_type: str, 
        payload: dict, 
        topic: str, 
        display_name: str, 
        severity: str, 
        firmware_version: str, 
        dhcp_vsi: str, 
        schedule_id: str, 
        description: str
    ) -> tuple:
        try:
            if venue_id is not None or serial_number is not None:
                if serial_number is not None:
                    meta_data_query = f"""select 
                        infra_item_id as infra_id, 
                        mac_address as device_serial, 
                        infra_category as type,
                        infra_display_name as infra_name, 
                        infra.venue_id, 
                        name as venue_name,
                        infra.org_id,
                        display_name as org_name,
                        infra_type,
                        serial_number
                    from public.\"Infrastructure\" infra
                    join public.\"Venue\" venue on (infra.venue_id = venue.venue_id and venue.is_active = true)
                    join public.\"Organization\" org on (infra.org_id = org.org_id and org.is_active = true)
                    where mac_address = %s and infra.is_active = true
                    """
                    meta_data_query_value = (serial_number,)
                elif venue_id is not None:
                    meta_data_query = f"""select 
                        venue.venue_id, 
                        name as venue_name,
                        venue.org_id,
                        display_name as org_name
                    from public.\"Venue\" venue
                    join public.\"Organization\" org on (venue.org_id = org.org_id and org.is_active = true)
                    where venue_id = %s and venue.is_active = true
                    """
                    meta_data_query_value = (venue_id,)

                query_result = self.database_client.get_database_data(meta_data_query, meta_data_query_value)
                if query_result is None or len(query_result) == 0:
                    logger.debug(f"No data found for venue_id: {venue_id} or serial_number: {serial_number} in db")
                    return None, None
                query_result = query_result[0]

                webhook_json = {}

                webhook_json["type"] = "event"
                webhook_json["timestamp"] = timestamp.strftime("%Y-%m-%d %H:%M:%S")

                webhook_json_inner_payload = {}

                if serial_number is not None:
                    org_id = query_result[6]
                    org_json = {}
                    venue_json = {}
                    infra_json = {}
                    org_json["id"] = query_result[6]
                    org_json["name"] = query_result[7]
                    venue_json["id"] = query_result[4]
                    venue_json["name"] = query_result[5]
                    infra_json["id"] = query_result[0]
                    infra_json["name"] = query_result[3]
                    infra_json["type"] = "ap" if query_result[2] == 1 else "switch"
                    infra_json["mac"] = query_result[1]
                    infra_json["model"] = query_result[8]
                    infra_json["serial"] = query_result[9]
                    if event_type == "shasta.initialize":
                        infra_json["dhcp-vsi"] = json.loads(dhcp_vsi)
                    webhook_json_inner_payload["org"] = org_json
                    webhook_json_inner_payload["venue"] = venue_json
                    webhook_json_inner_payload["infra"] = infra_json
                elif venue_id is not None:
                    org_id = query_result[2]
                    org_json = {}
                    venue_json = {}
                    org_json["id"] = query_result[2]
                    org_json["name"] = query_result[3]
                    venue_json["id"] = query_result[0]
                    venue_json["name"] = query_result[1]
                    webhook_json_inner_payload["org"] = org_json
                    webhook_json_inner_payload["venue"] = venue_json

                # event_metadata_json = ap_events_json.get(event_type, {}) if topic == "device_event_queue" else cloud_events_json.get(event_type, {})
                event_metadata_json = ap_events_json.get(event_type, {}) if topic in ("device_event_queue", "infra_realtime") else cloud_events_json.get(event_type, {})

                webhook_json_inner_payload["display_name"] = event_metadata_json.get("display_name") if payload.get("venue_event") is None or payload.get("venue_event") == False else event_metadata_json.get("display_name1", "")
                if payload.get("venue_event") is not None and payload.get("venue_event") == True:
                    webhook_json_inner_payload["status"] = payload.get("status")

                if event_type == "wired.carrier-down":
                    carrier_query = f"""select payload from events where device_serial = %s and event_type = 'wired.carrier-up' order by timestamp desc limit 1"""
                    carrier_query_result = self.database_client.get_database_data(carrier_query, (serial_number,))
                    carrier_query_result = carrier_query_result[0]
                    if "speed" in carrier_query_result[0]:
                        payload["speed"] = carrier_query_result[0]["speed"]
                    if "duplex" in carrier_query_result[0]:
                        payload["duplex"] = carrier_query_result[0]["duplex"]

                # if topic == 'cloud_event_queue' else event_metadata_json.get("description")
                if "<venue_name>" in description:
                    description = description.replace("<venue_name>", str())
                webhook_json_inner_payload["description"] = description
                webhook_json_inner_payload["severity"] = severity.lower()
                if event_type == "shasta.ping" or event_type == "shasta.trace_route" or event_type == "shasta.dns_lookup":
                    webhook_json_inner_payload["error"] = payload.get("result", {}).get("error")
                    webhook_json_inner_payload["result"] = payload.get("result", {}).get("result")
                    webhook_json_inner_payload["uuid"] = payload.get("uuid")
                    webhook_json["type"] = "command"
                if firmware_version is not None:
                    webhook_json_inner_payload["firmware_version"] = firmware_version

                if schedule_id:
                    webhook_json_inner_payload["schedule_id"] = schedule_id

                if event_type == "wired.carrier-up":
                    webhook_json_inner_payload["carrier"] = 1
                    webhook_json_inner_payload["link"] = "up"
                    if "speed" in payload:
                        webhook_json_inner_payload["speed"] = payload["speed"]
                    if "duplex" in payload:
                        webhook_json_inner_payload["duplex"] = payload["duplex"]
                elif event_type == "wired.carrier-down":
                    webhook_json_inner_payload["carrier"] = 0
                    webhook_json_inner_payload["link"] = "down"
                    webhook_json_inner_payload["speed"] = "unknown"
                    webhook_json_inner_payload["duplex"] = "unknown"
                elif event_type == "pipeline.client.ip_change":
                    webhook_json_inner_payload["previous_client_IP"] = payload.get("old_ipaddress")
                    webhook_json_inner_payload["current_client_IP"] = payload.get("new_ipaddress")
                    webhook_json_inner_payload["identity"] = payload.get("identity")
                    webhook_json_inner_payload["network_name"] = payload.get("ssid")
                elif event_type == "pipeline.unit.boot-up":
                    reason_raw = payload.get("reason", "")
                    reason_lower = reason_raw.lower()
                    if reason_lower.startswith("shasta-wd"):
                        base_reason = "shasta-wd"
                        mapped_reason = reboot_reason_map.get(base_reason, base_reason)
                        # Find everything after 'shasta-wd' (case-insensitive)
                        extra_details = reason_raw[len(base_reason):].strip()
                        if extra_details:
                            webhook_json_inner_payload["reason"] = f"{mapped_reason}: {extra_details}"
                        else:
                            webhook_json_inner_payload["reason"] = mapped_reason
                    else:
                        webhook_json_inner_payload["reason"] = reboot_reason_map.get(reason_lower, reason_raw)

                webhook_json["payload"] = webhook_json_inner_payload
                logger.debug(f"Returning webhook json: {webhook_json}")
                return org_id, webhook_json
        except Exception as e:
            logger.error(f"Error in generate_events_webhook_json_payload: {e}")
            return None, None

    def build_webhook_payload_structure(
        self, 
        webhook_type: str, 
        timestamp: datetime, 
        **kwargs
    ) -> dict:
        """Build standardized webhook payload structure."""
        webhook_json = {"type": webhook_type, "timestamp": timestamp, "payload": {}}

        # Define known structure fields to avoid adding them to payload root
        structure_fields = {
            "org_id",
            "org_name",
            "venue_id",
            "venue_name",
            "infra_id",
            "infra_name",
            "infra_category",
            "infra_mac",
            "infra_model",
        }

        # Add org data if org_id is provided
        if kwargs.get("org_id") is not None:
            org_data = {"id": kwargs.get("org_id")}
            if kwargs.get("org_name") is not None:
                org_data["name"] = kwargs.get("org_name")
            webhook_json["payload"]["org"] = org_data

        # Add venue data if venue_id is provided
        if kwargs.get("venue_id") is not None:
            venue_data = {"id": kwargs.get("venue_id")}
            if kwargs.get("venue_name") is not None:
                venue_data["name"] = kwargs.get("venue_name")
            webhook_json["payload"]["venue"] = venue_data

        # Add infra data if infra_id is provided
        if kwargs.get("infra_id") is not None:
            infra_data = {"id": kwargs.get("infra_id")}

            if kwargs.get("infra_name") is not None:
                infra_data["name"] = kwargs.get("infra_name")

            if kwargs.get("infra_category") is not None:
                infra_type = "ap" if kwargs.get("infra_category") == 1 else "switch"
                infra_data["type"] = infra_type

            if kwargs.get("infra_mac") is not None:
                infra_data["mac"] = kwargs.get("infra_mac")

            if kwargs.get("infra_model") is not None:
                infra_data["model"] = kwargs.get("infra_model")

            webhook_json["payload"]["infra"] = infra_data

        # Add all other fields dynamically to the payload root
        for key, value in kwargs.items():
            if key not in structure_fields and value is not None:
                webhook_json["payload"][key] = value

        return webhook_json
