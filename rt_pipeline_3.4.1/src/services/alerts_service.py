import json
from typing import Any

from src.services.kafka_service import KafkaService
from src.services.webhooks_service import WebhooksService
from src.services.websocket_service import WebsocketService
from src.services.redis_service import RedisService
from src.services.database_service import DatabaseService
from src.utils.logger import LoggerService
from src.utils.exceptions import CustomException
from src.config.supported_events import alerts_mapping_json, alert_code_json

logger = LoggerService().get_logger(__name__, "/events/eventsModule")


class AlertsService(CustomException):
    def __init__(
        self, 
        database_client: DatabaseService, 
        redis_client: RedisService, 
        kafka_client: KafkaService,
        webhooks_service: WebhooksService,
        websocket_service: WebsocketService
    ) -> None:
        self.database_client = database_client
        self.redis_client = redis_client
        self.kafka_client = kafka_client
        self.webhooks_service = webhooks_service
        self.websocket_service = websocket_service

    def _execute_alerts_transaction(
        self, 
        alert_ack_query: str, 
        alert_ack_params: list
    ) -> list:
        try:
            with self.database_client.connection.cursor() as cursor:
                # logger.debug(f"Alert ACK query: {cursor.mogrify(alert_ack_query, alert_ack_params)}")
                logger.debug(f"Executing alert ack query: {alert_ack_query} with params: {alert_ack_params}")
                cursor.execute(alert_ack_query, alert_ack_params)
                updated_row = cursor.fetchall()

                logger.debug(f"Alert rows being updated: {updated_row}")

                if not updated_row:
                    raise Exception("No rows updated. Check the query and parameters.")

                columns = [
                    "ingestion_timestamp",
                    "id",
                    "org_id",
                    "venue_id",
                    "alert_type",
                    "description",
                    "created_at",
                    "updated_at",
                    "alert_status",
                    "alert_id",
                    "auth0_id",
                    "affected_entities",
                    "affected_venues",
                    "affected_infras",
                    "alert_impact",
                    "alert_code",
                    "infra_id",
                    "display_name",
                    "is_active",
                    "metadata_payload",
                ]

                column_indices = {
                    desc[0]: idx for idx, desc in enumerate(cursor.description)
                }
                insert_query = f"""INSERT INTO closed_alerts ({", ".join(columns)}) VALUES ({", ".join(["%s"] * len(columns))}) on conflict (id) do update set is_active = excluded.is_active"""

                for row in updated_row:
                    insert_params = tuple(json.dumps(row[column_indices[col]]) if isinstance(row[column_indices[col]], (dict, list)) and col not in ["affected_venues", "affected_infras"] else row[column_indices[col]] for col in columns)
                    cursor.execute(insert_query, insert_params)

                for row in updated_row:
                    delete_query = """DELETE FROM alerts WHERE id = %s returning *"""
                    cursor.execute(delete_query, (row[1],))
                returned_rows = cursor.fetchall()

            self.database_client.connection.commit()
            logger.debug("Transaction completed successfully.")
            return returned_rows

        except Exception as e:
            self.database_client.connection.rollback()
            logger.error(f"Transaction failed: {e}")


    def _prev_alert_status(
        self, 
        id: int, 
        alert_code: str, 
        is_ticket: bool = False
    ) -> str | None:
        try:
            if not is_ticket:
                query = f"""select alert_status from alerts where alert_code = %s and infra_id = %s and is_active = %s"""
            else:
                query = f"""select alert_status from alerts where alert_code = %s and alert_id = %s and is_active = %s"""

            query_params = (alert_code, id, True)
            prev_status = self.database_client.get_database_data(query, query_params)
            if len(prev_status) > 0:
                return prev_status[0][0]
            else:
                return None
        except Exception as Err:
            logger.error(f"Previous alert status | Error {Err}")


    def _generate_alerts_description(
        self, 
        alert_code: str, 
        metadata: dict
    ) -> str:
        if alert_code == "venue_alr_9":
            description_template = alert_code_json.get(alert_code, {}).get("description", "")

            bssid = metadata.get("bssid", "")
            category = int(metadata.get("category"))
            reported_by_descriptions = []
            offline_ap_name = ""
            ssid = ""

            for report in metadata.get("reported_by", []):
                description = description_template
                for key, value in report.items():
                    if key == "infra_id" or (category == 2 and key == "offline_infra_id"):
                        key = "infra_name" if key == "infra_id" else "offline_infra_name"
                        query = f"""select infra_display_name from public.\"Infrastructure\" where infra_item_id = %s"""
                        query_value = (value,)
                        db_result = self.database_client.get_database_data(query, query_value)

                        if not db_result and len(db_result) == 0:
                            logger.warning("No org found")
                            return
                        else:
                            db_result = db_result[0]
                            value = db_result[0]
                            if category == 2:
                                offline_ap_name = value

                    if key == "rssi_avg":
                        value = int(value)

                    if key == "ssid":
                        ssid = value

                    placeholder = f"<{key}>"
                    description = description.replace(placeholder, str(value))
                reported_by_descriptions.append(description)

            if category == 2:
                final_description = f"AP {offline_ap_name} is disconnected from Cloud, still broadcasting SSID {ssid}. Detected by " + "; ".join(reported_by_descriptions)
            else:
                final_description = f"Unknown AP broadcasting SSID {ssid} with BSSID {bssid} detected by " + "; ".join(reported_by_descriptions)

            return final_description
        else:
            description_template = alert_code_json.get(alert_code, {}).get("description", "")

            if metadata.get("network_names") is not None:
                metadata["networks"] = ", ".join(metadata["network_names"])

            for key, value in metadata.items():
                placeholder = f"<{key}>"
                description_template = description_template.replace(placeholder, str(value))

            return description_template

    # Helper functions for process_alerts optimization
    def _extract_alert_message_data(
        self, 
        topic: str, 
        message: dict
    ) -> tuple:
        """Extract and validate alert message data."""
        message = message.get("message", {}) if topic == "cloud_event_queue" else message
        category = message.get("category")
        alert_code = message.get("alert_code")
        message = message.get("data") if topic == "cloud_event_queue" else message
        payload = message.get("payload")

        if not payload:
            raise CustomException("Missing payload in alert message")

        return category, alert_code, payload

    def _determine_alert_status(
        self, 
        alert_type: str, 
        entity_type: int, 
        infra_org_type_id: int, 
        is_infra_enabled: bool
    ) -> str:
        """Determine alert status based on infrastructure and alert properties."""
        is_virtual_warehouse = infra_org_type_id == 4
        is_infra_level_alert = alert_type == "n0" or (alert_type == "n1" and entity_type == 2)

        if is_infra_level_alert and is_virtual_warehouse:
            return "silent"

        if is_infra_level_alert and not is_virtual_warehouse:
            return "open" if is_infra_enabled else "silent"

        return "open"

    def _build_webhook_payload_structure(
        self, 
        webhook_type: str, 
        timestamp: str, 
        **kwargs: Any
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

    def _get_impact_level(
        self, 
        impact_string: str
    ) -> int:
        """Convert impact string to numeric level."""
        impact_mapping = {"low": 0, "medium": 1, "high": 2}
        return impact_mapping.get(impact_string.lower(), -1)

    def _get_severity_string(
        self, 
        impact_level: int
    ) -> str:
        """Convert impact level to severity string."""
        severity_mapping = {0: "minor", 1: "major", 2: "critical"}
        return severity_mapping.get(impact_level, "unknown")

    def process_alert(
        self, 
        payload: dict, 
        infra_context: dict, 
        alert_code: str, 
        payload_timestamp: str, 
        alerts_table: str,
        venue_metadata: dict
    ) -> None:
        """Process alert category with optimized logic."""
        alert_type = payload.get("alert_type", "").lower()
        display_name = payload.get("display_name")

        if alert_type == "n0":  # Alarm alerts
            self._handle_n0_alerts_optimized(payload, infra_context, alert_code, payload_timestamp, display_name, alerts_table, venue_metadata)
        elif alert_type == "n1":  # Ticket alerts
            self._handle_n1_alerts_optimized(payload, infra_context, payload_timestamp, alerts_table)
        elif alert_type == "n2":  # Firmware alerts
            self._handle_n2_alerts_optimized(payload, payload_timestamp, alerts_table)
        elif alert_type == "n3":  # Webhook alerts
            metadata = payload.get("payload", {}).get("metadata", {})
            alert_description = self._generate_alerts_description(alert_code, metadata)
            self.webhooks_service.process_webhook_payload(infra_context, alert_code, payload, alert_description)
        else:
            logger.warning(f"Alerts | Unsupported alert type: {alert_type}")

    def _handle_n0_alerts_optimized(
        self, 
        payload: dict, 
        infra_context: dict, 
        alert_code: str, 
        payload_timestamp: str, 
        display_name: str, 
        alerts_table: str,
        venue_metadata: dict
    ) -> None:
        """Handle N0 (alarm) alerts with optimization."""
        if not payload.get("org_id"):
            logger.warning("Infrastructure not registered with Shasta. Aborting alert processing.")
            return
        
        venue_state = venue_metadata.get('state')

        logger.debug(f"Venue metadata: {venue_metadata}")
        
        if not venue_state or int(venue_state) != 4:
            logger.warning(f"_handle_n0_alerts_optimized | Device {infra_context.get('device_serial')} is not in live venue {infra_context.get('infra_metadata', {}).get('venue_id')}. Aborting alert processing.")
            return

        alert_mapping = alerts_mapping_json.get("n0")
        alert_impact = self._get_impact_level(payload.get("impact", ""))

        alert_status = self._determine_alert_status("n0", None, infra_context.get("infra_org_type_id"), infra_context.get("is_infra_enabled"),)

        affected_entities = [
            {
                "infra_id": payload.get("infra_id"),
                "infra_name": payload.get("infra_name"),
                "infra_category": payload.get("infra_category"),
            }
        ]

        description = None

        keys = [
            "org_id",
            "venue_id",
            "alert_type",
            "description",
            "created_at",
            "updated_at",
            "alert_impact",
            "alert_code",
            "affected_entities",
            "affected_venues",
            "affected_infras",
            "infra_id",
            "display_name",
            "metadata_payload",
            "alert_status",
        ]
        alarm_alert_query = f"INSERT INTO {alerts_table} ({', '.join(keys)}) VALUES %s RETURNING *"

        alert_query_value = [
            payload.get("org_id"),
            payload.get("venue_id"),
            alert_mapping,
            description,
            payload_timestamp,
            payload_timestamp,
            alert_impact,
            alert_code,
            json.dumps(affected_entities),
            json.dumps({}),
            json.dumps({}),
            payload.get("infra_id"),
            display_name,
            json.dumps(payload.get("payload", {})),
            alert_status,
        ]

        alert_params = [tuple(alert_query_value)]

        # Execute database operation

        # Check infrastructure status for insertion
        infra_enabled = infra_context.get("is_infra_enabled")
        org_type_id = infra_context.get("infra_org_type_id")

        inserted_rows = None
        if not infra_enabled or org_type_id == 4:
            if alert_code == "alr_1":
                inserted_rows = self.database_client.bulk_store_to_database(alarm_alert_query, alert_params)
        else:
            inserted_rows = self.database_client.bulk_store_to_database(alarm_alert_query, alert_params)
        self.database_client.connection.commit()
        # Send webhook notifications
        if inserted_rows:
            self._send_n0_webhook_notifications(inserted_rows, infra_context, display_name, alert_code)

        # Send push notifications
        self.websocket_service.push_notification_payload(
            infra_context["device_serial"],
            infra_context.get("infra_metadata", {}),
            {
                "code": alert_code,
                "type": "alert",
                "impact": alert_impact,
                "timestamp": payload_timestamp,
                "ip_address": payload.get("payload", {}).get("ip_address", ""),
                "aaa_server": payload.get("payload", {}).get("aaa_server", ""),
            },
        )

    def _handle_n1_alerts_optimized(
        self, 
        payload: dict, 
        infra_context: dict, 
        payload_timestamp: str, 
        alerts_table: str
    ) -> None:
        """Handle N1 (ticket) alerts with optimization."""
        org_id = payload.get("org_id")
        if not org_id:
            raise CustomException("Invalid alert payload. No org_id found")

        alert_id = payload.get("alert_id")

        # Check if alert already exists
        query = f"SELECT * FROM {alerts_table} WHERE alert_id = %s AND alert_status = 'open' AND alert_type = 'ticket' AND is_active = %s"
        query_result = self.database_client.get_database_data(query, (alert_id, True))

        if len(query_result) > 0:
            logger.debug("Alert already exists for the same alert ID")
            return

        alert_mapping = alerts_mapping_json.get("n1")
        description = payload.get("description")
        venue_id = payload.get("venue_id")
        entity_type = payload.get("entity_type")
        entity_id = payload.get("entity_id")
        entity_name = payload.get("entity_name")
        entity_category = "Switch" if payload.get("entity_category") and int(payload.get("entity_category")) == 2 else "AP"

        # Build affected entities based on entity type
        if entity_type == 2:  # Infrastructure
            affected_entities = [
                {
                    "infra_id": entity_id,
                    "infra_name": entity_name,
                    "infra_category": entity_category.lower(),
                }
            ]
        elif entity_type == 1:  # Venue
            affected_entities = [{"venue_id": entity_id, "venue_name": entity_name}]
        elif entity_type == 0:  # Organization
            affected_entities = [
                {
                    "org_id": entity_id,
                    "org_name": entity_name,
                    "org_type_id": payload.get("org_type_id"),
                }
            ]
        else:
            affected_entities = [{}]

        affected_venues = [entity_id] if entity_type == 1 else {}
        affected_infras = [entity_id] if entity_type == 2 else {}
        infra_id_to_store = entity_id if entity_type == 2 else None

        affected_venues = affected_venues if len(affected_venues) > 0 else json.dumps({})
        affected_infras = affected_infras if len(affected_infras) > 0 else json.dumps({})
        alert_code = "alr_11"

        alert_impact = self._get_impact_level(payload.get("impact", ""))
        alert_status = self._determine_alert_status("n1", entity_type, infra_context.get("infra_org_type_id"), infra_context.get("is_infra_enabled"))

        alarm_metadata = {"description": description}
        keys = [
            "org_id",
            "venue_id",
            "alert_id",
            "alert_type",
            "description",
            "created_at",
            "updated_at",
            "alert_impact",
            "alert_code",
            "affected_entities",
            "affected_venues",
            "affected_infras",
            "infra_id",
            "display_name",
            "metadata_payload",
            "alert_status",
        ]
        alert_query = f"INSERT INTO {alerts_table} ({', '.join(keys)}) VALUES %s RETURNING *"

        alert_query_value = [
            org_id,
            venue_id,
            alert_id,
            alert_mapping,
            description,
            payload_timestamp,
            payload_timestamp,
            alert_impact,
            alert_code,
            json.dumps(affected_entities),
            affected_venues,
            affected_infras,
            infra_id_to_store,
            payload.get("display_name"),
            json.dumps(alarm_metadata),
            alert_status,
        ]

        alert_params = [tuple(alert_query_value)]
        self.database_client.bulk_store_to_database(alert_query, alert_params)
        self.database_client.connection.commit()

    def _handle_n2_alerts_optimized(
        self, 
        payload: dict, 
        payload_timestamp: str, 
        alerts_table: str
    ) -> None:
        """Handle N2 (firmware) alerts with optimization."""
        update = payload.get("update")
        is_webhook_required = payload.get("webhook")
        alert_id = payload.get("alert_id")
        orgs_array = payload.get("orgs", [])

        if len(orgs_array) == 0:
            raise CustomException("Empty list of organizations")

        org_array = []
        alert_params = []

        for each_org in orgs_array:
            org_id = each_org.get("org_id")

            if update:
                query = f"SELECT * FROM {alerts_table} WHERE alert_id = %s AND org_id = %s AND is_active = %s"
                db_result = self.database_client.get_database_data(query, (alert_id, org_id, True))

            venues = each_org.get("venues", [])
            if len(venues) == 0:
                continue

            affected_venues = db_result[0][12] if update and db_result and len(db_result) > 0 else []
            affected_infras = db_result[0][13] if update and db_result and len(db_result) > 0 else []
            venues_list = []

            for each_venue in venues:
                # Process webhooks if required
                if is_webhook_required is None or is_webhook_required:
                    self._send_firmware_venue_webhook(each_org, each_venue, payload, payload_timestamp)

                if each_venue.get("deleted"):
                    logger.debug(f"Venue {each_venue.get('venueId')} marked as deleted. Removing from affected venues and infras if present for alert id {alert_id} and org id {org_id}")
                    if each_venue.get("venueId") in affected_venues:
                        affected_venues.remove(each_venue.get("venueId"))
                        logger.debug(f"Removed venue {each_venue.get('venueId')} from affected venues for alert id {alert_id} and org id {org_id}")
                    infrastructure = each_venue.get("infras", [])
                    for each_infra in infrastructure:
                        if each_infra.get("infraId") in affected_infras:
                            affected_infras.remove(each_infra.get("infraId"))
                            logger.debug(f"Removed infra {each_infra.get('infraId')} from affected infras for alert id {alert_id} and org id {org_id}")

                if not each_venue.get("deleted"):
                    should_add_venue_infra = True
                    
                    if update and db_result and len(db_result) > 0:
                        db_affected_entities = db_result[0][11]
                        
                        if db_affected_entities:
                            for entity in db_affected_entities:
                                venues_in_entity = entity.get("venues", [])
                                for venue in venues_in_entity:
                                    if venue.get("venue_id") == each_venue.get("venueId"):
                                        logger.debug(f"Venue {each_venue.get('venueId')} already exists in affected entities venues. Skipping addition to affected venues for alert id {alert_id} and org id {org_id}")
                                        should_add_venue_infra = False
                                        break
                                if not should_add_venue_infra:
                                    break
                    
                    if should_add_venue_infra:
                        affected_venues.append(each_venue.get("venueId"))
                    venue_obj = {
                        "venue_id": each_venue.get("venueId"),
                        "venue_name": each_venue.get("venueName"),
                        "scheduled_date": each_venue.get("scheduleDate"),
                    }

                    infrastructure = each_venue.get("infras", [])
                    if len(infrastructure) > 0:
                        infras_list = []
                        for each_infra in infrastructure:
                            if should_add_venue_infra:
                                affected_infras.append(each_infra.get("infraId"))
                            infras_list.append(
                                {
                                    "infra_id": each_infra.get("infraId"),
                                    "infra_name": each_infra.get("infraName"),
                                    "infra_category": (
                                        "switch"
                                        if int(each_infra.get("infraCategory", -1)) == 2
                                        else "ap"
                                    ),
                                }
                            )
                        venue_obj["infrastructure"] = infras_list

                    venues_list.append(venue_obj)

            if len(venues_list) == 0:  # All venues deleted
                continue

            org_array.append(org_id)

            org_obj = {
                "org_id": org_id,
                "org_name": each_org.get("org_name"),
                "venues": venues_list,
            }

            # Handle update vs new alert
            alert_mapping = alerts_mapping_json.get("n2")
            alert_impact = self._get_impact_level(payload.get("impact", ""))
            alert_code = "alr_10"

            if update:
                logger.debug("Update set to true, processing alert update")
                # Check and update existing alert

                if not db_result or len(db_result) == 0:
                    logger.debug("No existing alert found, inserting new alert")
                    # Insert new
                    keys = [
                        "org_id",
                        "venue_id",
                        "alert_id",
                        "alert_type",
                        "description",
                        "created_at",
                        "updated_at",
                        "alert_impact",
                        "alert_code",
                        "affected_entities",
                        "affected_venues",
                        "affected_infras",
                        "infra_id",
                        "display_name",
                        "metadata_payload",
                        "alert_status",
                    ]
                    alert_query = f"INSERT INTO {alerts_table} ({', '.join(keys)}) VALUES ({', '.join(['%s'] * len(keys))})"
                    alert_params_single = [
                        org_id,
                        payload.get("venue_id"),
                        alert_id,
                        alert_mapping,
                        None,
                        payload_timestamp,
                        payload_timestamp,
                        alert_impact,
                        alert_code,
                        json.dumps([org_obj]),
                        affected_venues,
                        affected_infras,
                        None,
                        payload.get("display_name"),
                        json.dumps(payload.get("payload", {})),
                        "open",
                    ]
                else:
                    logger.debug("Existing alert found, updating alert")
                    # Update existing
                    alert_query = f"UPDATE {alerts_table} SET updated_at = %s, affected_entities = %s, affected_venues = %s, affected_infras = %s, metadata_payload = %s WHERE alert_type = %s AND alert_id = %s AND org_id = %s AND is_active = %s"
                    alert_params_single = [
                        payload_timestamp,
                        json.dumps([org_obj]),
                        affected_venues,
                        affected_infras,
                        json.dumps(payload.get("payload", {})),
                        alert_mapping,
                        alert_id,
                        org_id,
                        True,
                    ]
                self.database_client.single_store_to_database(alert_query, alert_params_single)
                self.database_client.connection.commit()
            else:
                logger.debug("Update set to false, processing new firmware alert insertion")
                # New firmware notification
                alert_query_value = [
                    org_id,
                    payload.get("venue_id"),
                    alert_id,
                    alert_mapping,
                    None,
                    payload_timestamp,
                    payload_timestamp,
                    alert_impact,
                    alert_code,
                    json.dumps([org_obj]),
                    affected_venues,
                    affected_infras,
                    None,
                    payload.get("display_name"),
                    json.dumps(payload.get("payload", {})),
                    "open",
                ]
                alert_params.append(tuple(alert_query_value))

        # Handle bulk insert for new alerts
        if not update and alert_params:
            keys = [
                "org_id",
                "venue_id",
                "alert_id",
                "alert_type",
                "description",
                "created_at",
                "updated_at",
                "alert_impact",
                "alert_code",
                "affected_entities",
                "affected_venues",
                "affected_infras",
                "infra_id",
                "display_name",
                "metadata_payload",
                "alert_status",
            ]
            alert_query = f"INSERT INTO {alerts_table} ({', '.join(keys)}) VALUES %s RETURNING *"
            logger.debug(f"Firmware alert insert query: {alert_query} with params: {alert_params}")
            self.database_client.bulk_store_to_database(alert_query, alert_params)
            self.database_client.connection.commit()

        # Acknowledge alerts for organizations not in org_array
        if org_array:
            logger.debug("Acknowledging alerts for organizations not in the provided list")
            query = f"UPDATE {alerts_table} SET alert_status = %s, updated_at = %s, is_active = %s WHERE alert_id = %s AND org_id NOT IN %s AND is_active = %s RETURNING *"
            query_value = [
                "acknowledge",
                payload_timestamp,
                False,
                alert_id,
                tuple(org_array),
                True,
            ]
            self._execute_alerts_transaction(query, query_value)
        else:
            logger.debug(f"No organizations provided, acknowledging all alerts for the alert ID {alert_id}")
            query = f"""
                Update {alerts_table} set alert_status = %s, updated_at = %s, is_active = %s where alert_id = %s and is_active = %s returning *
                """
            query_value = ['acknowledge', payload_timestamp, False, alert_id, True]
            self._execute_alerts_transaction(query, query_value)

        if update:
            self.database_client.connection.commit()
            return  # Early return for update operations

    def process_alert_ack(
        self, 
        payload: dict, 
        infra_context: dict, 
        alert_code: str, 
        payload_timestamp: str, 
        alerts_table: str
    ) -> None:
        """Process alert acknowledgment with optimization."""
        alert_type = payload.get("alert_type", "").lower()
        alert_mapping = alerts_mapping_json.get(alert_type)
        alert_id = payload.get("alert_id")

        if alert_type == "n2":  # Firmware alerts
            self._handle_n2_alert_ack(payload, payload_timestamp, alerts_table, alert_mapping, alert_id)
        elif alert_type in ["n1", "n0"]:  # Ticket and alarm alerts
            self._handle_standard_alert_ack(payload, infra_context, alert_code, payload_timestamp, alerts_table, alert_mapping, alert_id, alert_type)
        elif alert_type == "n3":  # Webhook alerts
            metadata = payload.get("payload", {}).get("metadata", {})
            alert_description = self._generate_alerts_description(alert_code, metadata)            
            self.webhooks_service.process_webhook_payload(infra_context, alert_code, payload, alert_description)

    def _handle_n2_alert_ack(
        self, 
        payload: dict, 
        payload_timestamp: str, 
        alerts_table: str, 
        alert_mapping: str, 
        alert_id: int
    ) -> None:
        """Handle firmware alert acknowledgment."""
        move_required = False
        is_deleted = payload.get("deleted")
        is_webhook_required = payload.get("webhook")
        org_id = payload.get("org_id")
        venue_id = payload.get("venue_id")
        infra_id = payload.get("infra_id")

        alert_ack_query = f"UPDATE {alerts_table} SET updated_at = %s"
        alert_ack_params = [payload_timestamp]

        if org_id is not None:
            if venue_id is not None:
                alert_ack_query += (
                    f", affected_venues = array_remove(affected_venues, %s)"
                )
                alert_ack_params.append(venue_id)
            if infra_id is not None:
                alert_ack_query += (
                    f", affected_infras = array_remove(affected_infras, %s)"
                )
                alert_ack_params.append(infra_id)
            if venue_id is None and infra_id is None:
                alert_ack_query += f", alert_status = %s, is_active = %s"
                alert_ack_params.extend(["acknowledge", False])
                move_required = True
            alert_ack_query += f" WHERE alert_id = %s AND alert_type = %s AND is_active = %s AND org_id = %s RETURNING *"
            alert_ack_params.extend([alert_id, alert_mapping, True, org_id])
        else:
            alert_ack_query += f", alert_status = %s, is_active = %s WHERE alert_id = %s AND alert_type = %s AND is_active = %s RETURNING *"
            alert_ack_params.extend(
                ["acknowledge", False, alert_id, alert_mapping, True]
            )
            move_required = True

        if move_required:
            ack_result = self._execute_alerts_transaction(alert_ack_query, tuple(alert_ack_params))
        else:
            ack_result = self.database_client.single_store_to_database(alert_ack_query, tuple(alert_ack_params))
        self.database_client.connection.commit()

        # Send firmware cancellation webhooks if needed
        if (
            ack_result
            and is_deleted
            and (is_webhook_required is None or is_webhook_required)
        ):
            self._send_firmware_cancellation_webhooks(ack_result)

    def _handle_standard_alert_ack(
        self, 
        payload: dict, 
        infra_context: dict, 
        alert_code: str, 
        payload_timestamp: str, 
        alerts_table: str, 
        alert_mapping: str, 
        alert_id: int, 
        alert_type: str
    ) -> None:
        """Handle standard alert acknowledgment (tickets and alarms)."""
        # Determine acknowledgment status
        if alert_type == "n1":
            entity_type = payload.get("entity_type")
            if entity_type == 2 and (not infra_context.get("is_infra_enabled") or infra_context.get("infra_org_type_id") == 4):
                prev_status = self._prev_alert_status(alert_id, "alr_11", True)
                alert_ack_status = "silent_acknowledge" if prev_status == "silent" else "acknowledge"
            else:
                alert_ack_status = "acknowledge"

            alert_ack_query = f"UPDATE {alerts_table} SET alert_status = %s, updated_at = %s, is_active = %s WHERE alert_id = %s AND alert_type = %s AND is_active = %s"
            alert_ack_params = [
                alert_ack_status,
                payload_timestamp,
                False,
                alert_id,
                alert_mapping,
                True,
            ]
            if alert_code:
                alert_ack_query += f" AND alert_code = %s"
                alert_ack_params.append(alert_code)
        else:  # n0 - alarms
            infra_id = payload.get("infra_id")
            if not infra_context.get("is_infra_enabled") or infra_context.get("infra_org_type_id") == 4:
                prev_status = self._prev_alert_status(infra_id, alert_code)
                alert_ack_status = "silent_acknowledge" if prev_status == "silent" else "acknowledge"
            else:
                alert_ack_status = "acknowledge"

            alert_ack_query = f"UPDATE {alerts_table} SET alert_status = %s, updated_at = %s, is_active = %s WHERE infra_id = %s AND alert_type = %s AND is_active = %s"
            alert_ack_params = [
                alert_ack_status,
                payload_timestamp,
                False,
                infra_id,
                alert_mapping,
                True,
            ]
            if alert_code:
                alert_ack_query += " AND alert_code = %s"
                alert_ack_params.append(alert_code)

        alert_ack_query += " RETURNING *"
        ack_result = self._execute_alerts_transaction(alert_ack_query, tuple(alert_ack_params))
        self.database_client.connection.commit()

        # Send webhook for alarm acknowledgments
        if ack_result and alert_type == "n0":
            self._send_alarm_ack_webhooks(ack_result, infra_context, payload)

    def _send_n0_webhook_notifications(
        self, 
        inserted_rows: list, 
        infra_context: dict, 
        display_name: str, 
        alert_code: str
    ) -> None:
        """Send webhook notifications for N0 alerts."""
        for inserted_row in inserted_rows:
            if inserted_row:
                infra_metadata = infra_context.get("infra_metadata", {})

                webhook_json = self._build_webhook_payload_structure(
                    "alarm",
                    str(inserted_row[6]),
                    org_id=infra_metadata.get("org_id"),
                    org_name=infra_metadata.get("org_name"),
                    venue_id=infra_metadata.get("venue_id"),
                    venue_name=infra_metadata.get("venue_name"),
                    infra_id=infra_metadata.get("infra_id"),
                    infra_name=infra_metadata.get("infra_name"),
                    infra_category=infra_metadata.get("infra_category"),
                    infra_mac=infra_context.get("device_serial"),
                    infra_model=infra_metadata.get("infra_type"),
                    alarm_id=inserted_row[9],
                    display_name=display_name,
                    description=self._generate_alerts_description(alert_code, inserted_row[19]),
                    severity=self._get_severity_string(inserted_row[14]),
                    status="active",
                )
                self.webhooks_service.send_webhook_payload(inserted_row[2], webhook_json)

    def _send_firmware_venue_webhook(
        self, 
        each_org: dict, 
        each_venue: dict, 
        payload: dict, 
        payload_timestamp: str
    ) -> None:
        """Send webhook for firmware venue updates."""
        is_rescheduled = each_venue.get("rescheduled")
        is_added = each_venue.get("added")
        is_deleted = each_venue.get("deleted")

        if is_deleted:
            display_name = "Firmware Update Cancelled"
            description = payload.get("description", "").replace(
                "scheduled", "cancelled"
            )
        elif is_rescheduled:
            display_name = "Firmware Update Rescheduled"
            description = payload.get("description", "").replace(
                "scheduled", "rescheduled"
            )
        else:
            display_name = payload.get("display_name")
            description = payload.get("description")

        webhook_json = self._build_webhook_payload_structure(
            "event",
            payload_timestamp.strftime("%Y-%m-%d %H:%M:%S"),
            org_id=each_org.get("org_id"),
            org_name=each_org.get("org_name"),
            venue_id=each_venue.get("venueId"),
            venue_name=each_venue.get("venueName"),
            severity="minor",
            firmware_version=payload.get("payload", {}).get("scheduled_version"),
            scheduled_date=each_venue.get("scheduleDate"),
            schedule_id=payload.get("alert_id"),
            display_name=display_name,
            description=description,
        )
        self.webhooks_service.send_webhook_payload(each_org.get("org_id"), webhook_json)

    def _send_alarm_ack_webhooks(
        self, 
        ack_result: list, 
        infra_context: dict, 
        payload: dict
    ) -> None:
        """Send webhook notifications for alarm acknowledgments."""
        for each_ack_result in ack_result:
            if each_ack_result:
                infra_enabled = infra_context.get("is_infra_enabled")
                org_type_id = infra_context.get("infra_org_type_id")
                alert_code = each_ack_result[15]

                # Check if webhook should be sent
                should_send = ((org_type_id == 4 or not infra_enabled) and alert_code == "alr_1") or (org_type_id != 4 and infra_enabled)

                if should_send:
                    infra_metadata = infra_context.get("infra_metadata", {})
                    dhcp_vsi = infra_context.get("dhcp_vsi", "{}")

                    webhook_json = self._build_webhook_payload_structure(
                        "alarm",
                        str(each_ack_result[7]),
                        org_id=infra_metadata.get("org_id"),
                        org_name=infra_metadata.get("org_name"),
                        venue_id=infra_metadata.get("venue_id"),
                        venue_name=infra_metadata.get("venue_name"),
                        infra_id=infra_metadata.get("infra_id"),
                        infra_name=infra_metadata.get("infra_name"),
                        infra_category=infra_metadata.get("infra_category"),
                        infra_mac=infra_context.get("device_serial"),
                        infra_model=infra_metadata.get("infra_type"),
                        alarm_id=each_ack_result[9],
                        display_name=payload.get("display_name"),
                        description=self._generate_alerts_description(alert_code, each_ack_result[19]),
                        severity=self._get_severity_string(each_ack_result[14]),
                        status="inactive",
                    )

                    # Add DHCP VSI for specific event types
                    event_type = payload.get("type", "")
                    if event_type in ("pipeline.ap.up", "pipeline.switch.up"):
                        webhook_json["payload"]["infra"]["dhcp-vsi"] = json.loads(dhcp_vsi)

                    self.webhooks_service.send_webhook_payload(each_ack_result[2], webhook_json)

    def _send_firmware_cancellation_webhooks(
        self, 
        ack_result: list
    ) -> None:
        """Send webhook notifications for firmware cancellations."""
        for each_ack_result in ack_result:
            if each_ack_result:
                affected_entities = each_ack_result[11]
                for each_entity in affected_entities:
                    org_id = each_entity.get("org_id")
                    org_name = each_entity.get("org_name")
                    metadata = each_ack_result[19]
                    scheduled_version = metadata.get("scheduled_version")
                    venues_array = each_entity.get("venues", [])

                    for venue in venues_array:
                        webhook_json = self._build_webhook_payload_structure(
                            "event",
                            str(each_ack_result[7]),
                            org_id=org_id,
                            org_name=org_name,
                            venue_id=venue.get("venue_id"),
                            venue_name=venue.get("venue_name"),
                            severity="minor",
                            firmware_version=scheduled_version,
                            scheduled_date=venue.get("scheduled_date"),
                            schedule_id=each_ack_result[9],
                            display_name="Firmware Update Cancelled",
                            description=f"A firmware update to {scheduled_version} is cancelled",
                        )
                        self.webhooks_service.send_webhook_payload(org_id, webhook_json)
