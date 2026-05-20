import json
import uuid
import threading
import queue
import time
from typing import Dict
from src.services.database_service import DatabaseService
from src.services.kafka_service import KafkaService
from src.config.kafka_config import CGW_CNC_TOPIC, CGW_CONNECTION_TOPIC, CGW_TOPOLOGY_TOPIC
from src.utils.logger import LoggerService

logger = LoggerService().get_logger(__name__, "/shard_startup/shardStartupModule")

STALE_SWEEP_DELAY_SECONDS = 600  # 10 minutes
INFRA_LEAVE_PROCESSING_WAIT_SECONDS = 10  # wait for infra_leave to be processed before sending stale client_leaves


class _StaleDispatcher(threading.Thread):
    """
    Background daemon thread that receives infra_group_ids from the main pipeline
    via a queue, deduplicates them, and fires a CNC topomap_generate after 5 minutes.
    Completely independent from the main Kafka consume loop.
    """

    def __init__(self, kafka_client: KafkaService, database_client: DatabaseService) -> None:
        super().__init__(daemon=True, name="shard-stale-dispatcher")
        self.kafka_client = kafka_client
        self.database_client = database_client
        self._queue: queue.Queue = queue.Queue()
        # infra_group_id -> scheduled fire time (epoch seconds)
        self._pending: Dict[int, float] = {}
        # infra_group_id -> scheduled fire time for stale client_leave phase (after infra_leave processing)
        self._client_pending: Dict[int, float] = {}

    def enqueue(self, infra_group_id: int) -> None:
        """Called from main pipeline thread — non-blocking."""
        self._queue.put(infra_group_id)

    def _get_stale_infra_records(self, infra_group_id: int):
        """Fetch metadata for all stale infrastructure under the given site_id."""
        query = """
            SELECT
                i.mac_address,
                i.infra_item_id,
                i.org_id,
                i.venue_id,
                i.infra_category,
                v.site_id
            FROM public."Infrastructure" i
            JOIN public."Venue" v ON i.venue_id = v.venue_id
            WHERE v.site_id = %s
              AND i.is_stale = true
        """
        return self.database_client.get_database_data(query, (infra_group_id,))

    def _get_stale_client_records(self, infra_group_id: int):
        """Fetch metadata for all stale clients under the given site_id."""
        query = """
            SELECT
                drc.mac,
                drc.device_serial,
                drc.client_type,
                drc.org_id,
                drc.venue_id,
                drc.band,
                v.site_id
            FROM device_realtime_clients_new drc
            JOIN public."Venue" v ON drc.venue_id = v.venue_id
            WHERE v.site_id = %s
              AND drc.is_stale = true
        """
        return self.database_client.get_database_data(query, (infra_group_id,))

    def _get_stale_clients(self, infra_group_id: int):
        """Return stale client rows (existence check only) under the given site_id."""
        query = """
            SELECT 1
            FROM device_realtime_clients_new drc
            JOIN public."Venue" v ON drc.venue_id = v.venue_id
            WHERE v.site_id = %s
              AND drc.is_stale = true
            LIMIT 1
        """
        return self.database_client.get_database_data(query, (infra_group_id,))

    def _has_stale_records(self, infra_group_id: int) -> bool:
        """Return True if any stale infrastructure or clients still exist for the given site_id."""
        try:
            stale_infra = self._get_stale_infra_records(infra_group_id)
            stale_clients = self._get_stale_clients(infra_group_id)
            has_stale = bool(stale_infra) or bool(stale_clients)
            logger.info(f"ShardStartup | Stale check result | infra_group_id: {infra_group_id} | stale_infra_count: {len(stale_infra) if stale_infra else 0} | stale_clients_found: {bool(stale_clients)} | has_stale: {has_stale}")
            return has_stale
        except Exception as err:
            logger.error(f"ShardStartup | Failed to check stale records | infra_group_id: {infra_group_id} | error: {err}")
            return False

    def _send_stale_infra_leave_payloads(self, infra_group_id: int) -> None:
        """For each stale infra, publish an infra_leave payload to the connection topic."""
        stale_infra_rows = self._get_stale_infra_records(infra_group_id)
        if not stale_infra_rows:
            logger.info(f"ShardStartup | No stale infra found, skipping infra_leave | infra_group_id: {infra_group_id}")
            return
        logger.info(f"ShardStartup | Sending infra_leave for {len(stale_infra_rows)} stale infra | infra_group_id: {infra_group_id}")
        timestamp = int(time.time() * 1_000_000)
        for row in stale_infra_rows:
            mac_address, infra_item_id, org_id, venue_id, infra_category, site_id = row
            raw_mac = mac_address.replace("-", "").replace(":", "").lower()
            formatted_mac = "-".join(raw_mac[i:i+2] for i in range(0, 12, 2))
            cloud_header = json.dumps({
                "shasta-venue": venue_id,
                "shasta-infra": infra_item_id,
                "shasta-org": org_id,
                "shasta-site-venue": site_id,
                "shasta-infra-category": infra_category,
            })
            payload = {
                "type": "infra_leave",
                "infra_group_id": infra_group_id,
                "infra_group_infra": formatted_mac,
                "reporter_shard_id": 0,
                "cloud-header": cloud_header,
                "timestamp": timestamp,
                "source": "cgw startup",
            }
            try:
                self.kafka_client.send_to_kafka(
                    CGW_CONNECTION_TOPIC,
                    json.dumps(payload),
                    message_key=infra_group_id,
                )
                logger.info(f"ShardStartup | infra_leave sent | infra_group_id: {infra_group_id} | mac: {formatted_mac} | infra_item_id: {infra_item_id}")
            except Exception as err:
                logger.error(f"ShardStartup | Failed to send infra_leave | infra_group_id: {infra_group_id} | mac: {formatted_mac} | error: {err}")

    def _send_stale_client_leave_payloads(self, infra_group_id: int) -> None:
        """For each stale client, publish a client_leave payload to the topology topic."""
        stale_client_rows = self._get_stale_client_records(infra_group_id)
        if not stale_client_rows:
            logger.info(f"ShardStartup | No stale clients found, skipping client_leave | infra_group_id: {infra_group_id}")
            return
        logger.info(f"ShardStartup | Sending client_leave for {len(stale_client_rows)} stale clients | infra_group_id: {infra_group_id}")
        timestamp = int(time.time() * 1_000_000)
        for row in stale_client_rows:
            mac, device_serial, client_type, org_id, venue_id, band, site_id = row
            raw_client_mac = mac.replace("-", "").replace(":", "").lower()
            formatted_client_mac = "-".join(raw_client_mac[i:i+2] for i in range(0, 12, 2))
            raw_infra_mac = device_serial.replace("-", "").replace(":", "").lower()
            formatted_infra_mac = "-".join(raw_infra_mac[i:i+2] for i in range(0, 12, 2))
            connection_type = client_type if client_type in ("wireless", "wired") else "wireless"
            port_params = {"band": band} if connection_type == "wireless" and band else {}
            cloud_header = json.dumps({
                "shasta-org": org_id,
                "shasta-site-venue": site_id,
            })
            payload = {
                "type": "client_leave",
                "reporter_shard_id": 0,
                "infra_group_id": infra_group_id,
                "infra_group_infra": formatted_infra_mac,
                "client": formatted_client_mac,
                "connection_type": connection_type,
                "port_params": port_params,
                "aaa_data": None,
                "cloud-header": cloud_header,
                "sequence_number": 0,
                "timestamp": timestamp,
                "source": "cgw startup",
            }
            try:
                self.kafka_client.send_to_kafka(
                    CGW_TOPOLOGY_TOPIC,
                    json.dumps(payload),
                    message_key=infra_group_id,
                )
                logger.info(f"ShardStartup | client_leave sent | infra_group_id: {infra_group_id} | client: {formatted_client_mac} | infra: {formatted_infra_mac}")
            except Exception as err:
                logger.error(f"ShardStartup | Failed to send client_leave | infra_group_id: {infra_group_id} | client: {formatted_client_mac} | error: {err}")

    def _dispatch_stale_infra_leaves(self, infra_group_id: int) -> None:
        """Send infra_leave payloads for all stale infra and schedule stale client sweep."""
        try:
            if not self._has_stale_records(infra_group_id):
                logger.info(f"ShardStartup | No stale records found, skipping stale sweep | infra_group_id: {infra_group_id}")
                return
            # Schedule client sweep upfront — guarantees phase 2 fires even if infra sends partially fail
            self._client_pending[infra_group_id] = time.monotonic() + INFRA_LEAVE_PROCESSING_WAIT_SECONDS
            logger.info(f"ShardStartup | Stale client sweep scheduled in {INFRA_LEAVE_PROCESSING_WAIT_SECONDS}s | infra_group_id: {infra_group_id}")
            self._send_stale_infra_leave_payloads(infra_group_id)
        except Exception as err:
            logger.error(f"ShardStartup | Failed to dispatch stale infra leaves | infra_group_id: {infra_group_id} | error: {err}")

    def _dispatch_stale_client_leaves_and_topomap(self, infra_group_id: int) -> None:
        """Send remaining stale client_leave payloads then trigger topomap_generate on CNC."""
        try:
            self._send_stale_client_leave_payloads(infra_group_id)
            payload = {
                "type": "infrastructure_group_topomap_generate",
                "infra_group_id": infra_group_id,
                "uuid": str(uuid.uuid4()),
            }
            self.kafka_client.send_to_kafka(
                CGW_CNC_TOPIC,
                json.dumps(payload),
                message_key=infra_group_id
            )
            logger.info(f"ShardStartup | CNC topomap_generate sent | infra_group_id: {infra_group_id} | uuid: {payload['uuid']}")
        except Exception as err:
            logger.error(f"ShardStartup | Failed to dispatch stale client leaves | infra_group_id: {infra_group_id} | error: {err}")

    def run(self) -> None:
        logger.info("ShardStartup | Stale dispatcher thread started")
        while True:
            # Drain all newly enqueued group ids (non-blocking)
            try:
                while True:
                    infra_group_id = self._queue.get_nowait()
                    fire_at = time.monotonic() + STALE_SWEEP_DELAY_SECONDS
                    if infra_group_id in self._pending:
                        logger.debug(f"ShardStartup | Timer reset | infra_group_id: {infra_group_id}")
                    else:
                        logger.info(f"ShardStartup | CNC topomap_generate scheduled in {STALE_SWEEP_DELAY_SECONDS}s | infra_group_id: {infra_group_id}")
                    self._pending[infra_group_id] = fire_at
            except queue.Empty:
                pass

            # Fire any that have expired — infra leave dispatch
            now = time.monotonic()
            fired = [gid for gid, fire_at in self._pending.items() if now >= fire_at]
            for gid in fired:
                self._dispatch_stale_infra_leaves(gid)
                del self._pending[gid]

            # Fire any that have expired — stale client leave dispatch + topomap
            fired_clients = [gid for gid, fire_at in self._client_pending.items() if now >= fire_at]
            for gid in fired_clients:
                self._dispatch_stale_client_leaves_and_topomap(gid)
                del self._client_pending[gid]

            # Sleep briefly to avoid busy-loop; fine-grained enough for 5-min timers
            time.sleep(1)


class ShardStartupService:
    def __init__(self, database_client: DatabaseService, kafka_client: KafkaService) -> None:
        self.database_client = database_client
        self.kafka_client = kafka_client
        self._dispatcher = _StaleDispatcher(kafka_client, database_client)
        self._dispatcher.start()

    def _mark_infrastructure_stale(self, infra_group_id: int) -> None:
        """Set is_stale = true for all connected active infrastructure under the given infra_group_id (site_id)."""
        query = """
            UPDATE public."Infrastructure" i
            SET is_stale = true
            FROM public."Venue" v
            WHERE i.venue_id = v.venue_id
              AND v.site_id = %s
              AND i.is_active = true
              AND i.status = 'connected'
        """
        self.database_client.single_store_to_database(query, (infra_group_id,))

    def _mark_clients_stale(self, infra_group_id: int) -> None:
        """Set is_stale = true for all connected clients on connected infra under the given site_id."""
        query = """
            UPDATE device_realtime_clients_new drc
            SET is_stale = true
            FROM public."Venue" v
            WHERE drc.venue_id = v.venue_id
              AND v.site_id = %s
              AND drc.userdevice_status = 'connected'
        """
        self.database_client.single_store_to_database(query, (infra_group_id,))

    def process_shard_startup(self, infra_group_id: int) -> None:
        """
        Mark all infrastructure and connected clients under infra_group_id as stale
        (status remains connected), then enqueue a deferred CNC topomap_generate
        to fire after 5 minutes. Non-blocking — dispatcher runs independently.
        """
        try:
            logger.info(f"ShardStartup | Processing infra_group_id: {infra_group_id}")

            self._mark_infrastructure_stale(infra_group_id)
            infra_rows = self.database_client.cursor.rowcount
            logger.info(f"ShardStartup | Infra stale rows updated: {infra_rows} | infra_group_id: {infra_group_id}")

            self._mark_clients_stale(infra_group_id)
            client_rows = self.database_client.cursor.rowcount
            logger.info(f"ShardStartup | Client stale rows updated: {client_rows} | infra_group_id: {infra_group_id}")

            self.database_client.connection.commit()

            logger.info(f"ShardStartup | Marked infra and clients as stale | infra_group_id: {infra_group_id}")

            # Hand off to dispatcher — returns immediately
            self._dispatcher.enqueue(infra_group_id)

        except Exception as err:
            logger.error(f"ShardStartup | Error processing shard startup | infra_group_id: {infra_group_id} | error: {err}")
            self.database_client.connection.rollback()
            raise
