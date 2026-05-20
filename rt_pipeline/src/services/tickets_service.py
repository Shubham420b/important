from src.services.kafka_service import KafkaService
from src.services.webhooks_service import WebhooksService
from src.services.redis_service import RedisService
from src.services.database_service import DatabaseService
from src.utils.logger import LoggerService
from src.utils.exceptions import CustomException

logger = LoggerService().get_logger(__name__, "/events/eventsModule")

class TicketsService(CustomException):
    def __init__(
        self, 
        database_client: DatabaseService, 
        redis_client: RedisService, 
        kafka_client: KafkaService,
        webhooks_service: WebhooksService,
    ) -> None:
        self.database_client = database_client
        self.redis_client = redis_client
        self.kafka_client = kafka_client
        self.webhooks_service = webhooks_service

    def _build_ticket_payload(
        self, 
        inner_payload: dict, 
        metadata_result: dict, 
        infra_id: int, 
        venue_id: int
    ) -> None:
        """Build ticket payload structure based on metadata type."""
        data = metadata_result["data"]
        result_type = metadata_result["type"]

        if result_type == "infra":
            # Infrastructure level ticket
            inner_payload.update(
                {
                    "org": {"id": data[6], "name": data[7]},
                    "venue": {"id": data[4], "name": data[5]},
                    "infra": {
                        "id": data[0],
                        "name": data[3],
                        "type": "ap" if data[2] == 1 else "switch",
                        "mac": data[1],
                        "model": data[8],
                    },
                }
            )
        elif result_type == "venue":
            # Venue level ticket
            inner_payload.update(
                {
                    "org": {"id": data[2], "name": data[3]},
                    "venue": {"id": data[0], "name": data[1]},
                }
            )
        else:  # org level ticket
            # Organization level ticket
            inner_payload["org"] = {"id": data[0], "name": data[1]}

    def _get_ticket_metadata(
        self, 
        infra_id: int, 
        venue_id: int, 
        org_id: int
    ) -> dict:
        """Get ticket metadata with optimized single query."""
        try:
            if infra_id is not None:
                query = f"""
                    SELECT 
                        infra_item_id, mac_address, infra_category, infra_display_name,
                        infra.venue_id, venue.name, infra.org_id, org.display_name, infra_type
                    FROM public.\"Infrastructure\" infra
                    JOIN public.\"Venue\" venue ON (infra.venue_id = venue.venue_id AND venue.is_active = true)
                    JOIN public.\"Organization\" org ON (infra.org_id = org.org_id AND org.is_active = true)
                    WHERE infra_item_id = %s AND infra.is_active = true
                """
                params = (infra_id,)
                result_type = "infra"

            elif venue_id is not None:
                query = f"""
                    SELECT venue_id, name, venue.org_id, display_name
                    FROM public.\"Venue\" venue
                    JOIN public.\"Organization\" org ON (venue.org_id = org.org_id AND org.is_active = true)
                    WHERE venue_id = %s AND venue.is_active = true
                """
                params = (venue_id,)
                result_type = "venue"

            elif org_id is not None:
                query = """SELECT org_id, display_name FROM public.\"Organization\" WHERE org_id = %s"""
                params = (org_id,)
                result_type = "org"
            else:
                logger.warning("Ticket | No valid ID provided for metadata query")
                return None

            result = self.database_client.get_database_data(query, params)
            if not result:
                logger.warning(f"Ticket | No metadata found for {result_type} query")
                return None

            return {"data": result[0], "type": result_type}

        except Exception as err:
            logger.error(f"Ticket | Database query failed: {err}")
            return None
        
    def process_ticket(
        self, 
        payload: dict, 
        inner_payload: dict, 
        payload_timestamp_str: str
    ) -> None:
        # Build payload structure based on query result type
        # Extract IDs with validation
        infra_id = payload.get("infra_id")
        venue_id = payload.get("venue_id")
        org_id = payload.get("org_id")

        metadata_result = self._get_ticket_metadata(infra_id, venue_id, org_id)
        if not metadata_result:
            logger.error("Ticket | Failed to retrieve metadata")
            return

        # Build payload structure based on query result type
        self._build_ticket_payload(inner_payload, metadata_result, infra_id, venue_id)

        # Create webhook JSON structure
        webhook_json = {
            "type": "ticket",
            "timestamp": payload_timestamp_str,
            "payload": inner_payload,
        }

        # Send webhook payload
        self.webhooks_service.send_webhook_payload(org_id, webhook_json)
        self.database_client.connection.commit()
