"""
- @author:      Vashudev
- @project:     Shasta
- @codebase:    Telemetry Pipeline Codebase
- @language:    Python
"""

from typing import Any, Dict, List, Optional
import boto3
from opensearchpy import OpenSearch, RequestsHttpConnection
from opensearchpy.helpers import bulk

from src.config.opensearch_config import (
    OPENSEARCH_COMBINED_INDEX,
    OPENSEARCH_HOST,
    OPENSEARCH_ORG_LEVEL_INDEX,
    OPENSEARCH_PASSWORD,
    OPENSEARCH_PORT,
    OPENSEARCH_REALTIME_INDEX,
    OPENSEARCH_USERNAME,
    OPENSEARCH_VENUE_LEVEL_INDEX,
)
from src.utils.logger import LoggerService

logger = LoggerService().get_logger(__name__, "/main/mainModule")
credentials = boto3.Session().get_credentials()


class Singleton(type):
    """
    An metaclass for singleton purpose. Every singleton class should inherit from this class by 'metaclass=Singleton'.
    """
    _instances = {}

    def __call__(cls, *args, **kwargs):
        if cls not in cls._instances:
            cls._instances[cls] = super(Singleton, cls).__call__(*args, **kwargs)
        return cls._instances[cls]


class OpensearchService(metaclass=Singleton):
    """OpenSearch service class providing connection management and document operations."""

    def __init__(self):
        """Initialize OpenSearch service."""
        self.client = None
        self.is_active = False

    def get_or_create_opensearch_connection(self) -> None:
        """Get existing OpenSearch connection or create a new one."""
        if not self.is_active or self.client is None:
            self.create_opensearch_connection()

    def create_opensearch_connection(self) -> None:
        """Create a new OpenSearch connection and initialize indices."""
        try:
            logger.debug("Attempting to establish connection to AWS OpenSearch")
            self.client = OpenSearch(
                hosts=[{"host": OPENSEARCH_HOST, "port": OPENSEARCH_PORT}],
                http_compress=True,  # enables gzip compression for request bodies
                http_auth=(OPENSEARCH_USERNAME, OPENSEARCH_PASSWORD),
                use_ssl=True,
                verify_certs=True,
                connection_class=RequestsHttpConnection,
            )
            self.is_active = True
            logger.info("OpenSearch connection established successfully")

            # Initialize all required indices
            for index in [
                OPENSEARCH_REALTIME_INDEX,
                OPENSEARCH_ORG_LEVEL_INDEX,
                OPENSEARCH_VENUE_LEVEL_INDEX,
                OPENSEARCH_COMBINED_INDEX,
            ]:
                self.create_index(index)

        except Exception as e:
            logger.error(f"OpenSearch connection error: {e}", exc_info=True)
            self.is_active = False
            raise

    def create_index(self, index_name: str) -> bool:
        """Create an OpenSearch index with default settings."""
        try:
            logger.debug(f"Creating OpenSearch index: {index_name}")
            index_body = {
                "settings": {
                    "index": {
                        "number_of_shards": 4,
                    }
                }
            }
            response = self.client.indices.create(index_name, body=index_body)
            logger.debug(f"OpenSearch index creation response: {response}")
            return True
        except Exception as e:
            logger.error(f"OpenSearch index creation failed for {index_name}: {e}", exc_info=True)
            return False

    def send_document(self, document: Dict[str, Any], index_name: str) -> bool:
        """Send a single document to OpenSearch."""
        try:
            logger.debug(f"Sending document to OpenSearch index {index_name}")
            response = self.client.index(
                index=index_name,
                body=document,
                refresh=True,
            )
            logger.debug(f"OpenSearch document indexing response: {response}")
            return True
        except Exception as e:
            logger.error(f"OpenSearch document indexing failed for index {index_name}: {e}", exc_info=True)
            return False

    def bulk_send(self, documents: List[Dict[str, Any]]) -> bool:
        """Send multiple documents to OpenSearch in bulk."""
        try:
            logger.debug("Sending bulk documents to OpenSearch")
            bulk(self.client, documents)
            logger.debug(f"Successfully indexed bulk documents {documents} in OpenSearch")
            return True
        except Exception as e:
            logger.error(f"OpenSearch bulk document indexing failed: {e}", exc_info=True)
            return False
