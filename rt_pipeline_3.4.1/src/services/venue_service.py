from typing import Any, Dict, Optional
from src.services.redis_service import RedisService
from src.services.database_service import DatabaseService
from src.utils.logger import LoggerService
from src.utils.exceptions import CustomException

logger = LoggerService().get_logger(__name__, '/venue/venueModule')

class VenueService(CustomException):
    """
    Service class for managing venue metadata and operations.
    Handles caching and retrieval of venue details from both Redis and database
    """
    def __init__(
        self, 
        database_client: DatabaseService,
        redis_client: RedisService
    ) -> None:
        """Initialize the service with Redis and database connections."""
        self.database_client = database_client
        self.redis_client = redis_client
    
    def _get_venue_data_from_database(
        self, 
        venue_id: int
    ) -> Dict[str, Any]:
        """Fetch venue data from the database"""
        try:
            logger.debug(f"No venue data found for venue_id {venue_id} in Redis. Fetching from database.")
            
            venue_query = """
                SELECT 
                    venue_id,
                    name,
                    state
                FROM public."Venue" 
                WHERE venue_id = %s AND is_active = %s
            """
            venue_params = (venue_id, True)
            query_result = self.database_client.get_database_data(venue_query, venue_params)
            
            if not query_result:
                logger.warning(f"No venue found for venue_id {venue_id} in database.")
                return {}
            
            result = query_result[0]
            venue_data = {
                "venue_id": result[0],
                "venue_name": result[1],
                "state": result[2]
            }
            
            # Cache the venue data in Redis
            cache_key = f"venue_{venue_id}"
            self.redis_client.set_multivalue_hash(cache_key, venue_data)
            logger.debug(f"Venue data cached in Redis for venue_id {venue_id}")
            
            return venue_data
            
        except Exception as err:
            logger.error(f"Error fetching venue data from database for venue_id {venue_id}: {err}")
            return {}

    def get_venue_metadata(
        self, 
        venue_id: int
    ) -> Dict[str, Any]:
        """Get complete venue metadata, first trying Redis cache then falling back to database"""
        if not venue_id:
            logger.warning("No venue_id provided for metadata lookup")
            return {}
            
        try:
            # First try to get from Redis cache
            cache_key = f"venue_{venue_id}"
            venue_metadata = self.redis_client.get_hash_all(cache_key)
            
            if venue_metadata:
                logger.debug(f"Venue metadata found in cache for venue_id {venue_id}")
                return venue_metadata
            
            # Fallback to database
            venue_data = self._get_venue_data_from_database(venue_id)
            logger.debug(f"Venue metadata retrieved from database for venue_id {venue_id}")
            return venue_data
            
        except Exception as e:
            logger.error(f"Error getting venue metadata for venue_id {venue_id}: {e}")
            return {}