"""
- @author:      Vashudev
- @project:     Shasta
- @codebase:    Telemetry Pipeline Codebase
- @language:    Python
"""

import sys
import time
import redis
from typing import Any, Dict, List
from redis.backoff import ExponentialBackoff
from redis.retry import Retry

from src.services.opentelemetry_service import TelemetryManager
from src.utils.logger import LoggerService
from src.config.redis_config import (
    CACHE_TYPE,
    MAX_REDIS_RECONNECT_TRY,
    REDIS_HOST,
    REDIS_PASSWORD,
    REDIS_PORT,
)

logger = LoggerService().get_logger(__name__, "/main/mainModule")
retry = Retry(ExponentialBackoff(), 3)


class Singleton(type):
    """
    An metaclass for singleton purpose. Every singleton class should inherit from this class by 'metaclass=Singleton'.
    """
    _instances = {}

    def __call__(cls, *args, **kwargs):
        if cls not in cls._instances:
            cls._instances[cls] = super(Singleton, cls).__call__(*args, **kwargs)
        return cls._instances[cls]


class RedisService(metaclass=Singleton):
    """Redis service class providing connection management and Redis operations."""

    def __init__(
        self
    ) -> None:
        """Initialize Redis connection pool based on cache type."""
        connection_class = redis.SSLConnection if CACHE_TYPE == "aws_elasticache" else redis.Connection
        self.connection_pool = redis.ConnectionPool(
            host=REDIS_HOST,
            port=REDIS_PORT,
            password=REDIS_PASSWORD,
            connection_class=connection_class,
        )
        self.redis_client = None
        self.is_active_redis = False
        self.TOTAL_REDIS_RECONNECT_TRY = 0
        self.RETRY_DELAY = 5
        self.telemetry = TelemetryManager.get_instance()

    def get_or_create_redis_connection(
        self
    ) -> None:
        """Get existing Redis connection or create a new one."""
        if not hasattr(self, "redis_client") or not self.is_active_redis:
            self.create_redis_connection()

    def create_redis_connection(
        self
    ) -> None:
        """Create a new Redis connection with retry logic."""
        try:
            logger.debug(f"Attempting to establish Redis connection using {CACHE_TYPE} configuration")
            self.redis_client = redis.Redis(connection_pool=self.connection_pool, decode_responses=True)
            self.redis_client.ping()
            self.is_active_redis = True
            self.telemetry.record_redis_connect()
            self.telemetry.update_redis_connection_status(True)
            logger.info("Redis connection established successfully")
        except (redis.ConnectionError, redis.AuthenticationError) as e:
            logger.error(f"Redis connection error: {e}", exc_info=True)
            self.telemetry.record_redis_error()
            self._handle_connection_failure()
        except Exception as e:
            logger.error(f"Unexpected Redis error: {e}", exc_info=True)
            self.telemetry.record_redis_error()
            self._handle_connection_failure()

    def _handle_connection_failure(
        self
    ) -> None:
        """Handle Redis connection failure with retry logic."""
        if self.TOTAL_REDIS_RECONNECT_TRY >= MAX_REDIS_RECONNECT_TRY:
            logger.error("Maximum Redis connection retries reached. Terminating...")
            self.telemetry.update_redis_connection_status(False)
            sys.exit(1)
        
        logger.warning(f"Redis connection attempt failed. Retrying in {self.RETRY_DELAY} seconds...")
        self.telemetry.record_redis_reconnect()
        time.sleep(self.RETRY_DELAY)
        self.TOTAL_REDIS_RECONNECT_TRY += 1
        self.create_redis_connection()

    def set_value(
        self, 
        key: str, 
        value: Any
    ) -> bool:
        """Set a key-value pair in Redis."""
        try:
            self.redis_client.set(key, value)
            return True
        except Exception as e:
            logger.error(f"Redis SET failed for key: {key}, value: {value}, error: {e}")
            self.telemetry.record_redis_error()
            return False

    def get_value(
        self, 
        key: str
    ) -> str | None:
        """Get a value from Redis by key."""
        try:
            return self.redis_client.get(key)
        except Exception as e:
            logger.error(f"Redis GET failed for key: {key}, error: {e}")
            self.telemetry.record_redis_error()
            return None

    def is_key_exists(
        self, 
        key: str
    ) -> bool:
        """Check if a key exists in Redis."""
        try:
            return bool(self.redis_client.exists(key))
        except Exception as e:
            logger.error(f"Redis key check failed for key: {key}, error: {e}")
            self.telemetry.record_redis_error()
            return False


    def set_value_webhook(
        self, 
        key: str, 
        value: Any
    ) -> bool:
        try:
            if self.is_key_exists(key):
                self.redis_client.incrby(key, 1)
            else:
                self.redis_client.set(key, value)
            return True
        except Exception as err:
            logger.error(f"Redis webhook SET operation failed for key: {key}, value: {value} with error: {err}")
            self.telemetry.record_redis_error()
            return False
    # # Set Hash operation for webhooks in redis
    # def set_hash_webhook(self, hashkey, hashsubkey, hashsubvalue):
    #     try:
    #         result = self.redis_client.hget(hashkey, hashsubkey)
    #         if result is not None:
    #             self.redis_client.hincrby(hashkey, hashsubkey, 1)
    #         else:
    #             current_minute = datetime.now().minute
    #             current_seconds = datetime.now().second
    #             current_minute = current_minute % 5
    #             remaining_seconds = ((5 - current_minute) * 60) - current_seconds
    #             self.redis_client.hset(hashkey, hashsubkey, hashsubvalue)
    #             self.redis_client.expire(hashkey, remaining_seconds)
    #         return True
    #     except Exception as err:
    #         return False

    def set_hash(
        self, 
        hashkey: str, 
        hashsubkey: str, 
        hashsubvalue: str
    ) -> bool:
        """Set a single field in a Redis hash."""
        try:
            self.redis_client.hset(hashkey, hashsubkey, hashsubvalue)
            return True
        except Exception as e:
            logger.error(f"Redis HSET failed for {hashkey}:{hashsubkey}, value: {hashsubvalue}, error: {e}")
            self.telemetry.record_redis_error()
            return False

    def set_multivalue_hash(
        self, 
        hashkey: str, 
        mapping: Dict[str, str]
    ) -> bool:
        """Set multiple fields in a Redis hash."""
        try:
            self.redis_client.hset(hashkey, mapping=mapping)
            return True
        except Exception as e:
            logger.error(f"Redis multi-HSET failed for {hashkey}, mapping: {mapping}, error: {e}")
            self.telemetry.record_redis_error()
            return False

    def get_hash(
        self, 
        hashkey: str, 
        hashsubkey: str
    ) -> str | None:
        """Get a single field from a Redis hash."""
        try:
            result = self.redis_client.hget(hashkey, hashsubkey)
            return result.decode("utf-8") if result is not None else None
        except Exception as e:
            logger.error(f"Redis HGET failed for {hashkey}:{hashsubkey}, error: {e}")
            self.telemetry.record_redis_error()
            return None

    def get_hash_all(
        self, 
        hashkey: str
    ) -> Dict[str, str]:
        """Get all fields and values from a Redis hash."""
        try:
            result = self.redis_client.hgetall(hashkey)
            return {k.decode("utf-8"): v.decode("utf-8") for k, v in result.items()} if result else {}
        except Exception as e:
            logger.error(f"Redis HGETALL failed for {hashkey}, error: {e}")
            self.telemetry.record_redis_error()
            return {}

    def del_hash(
        self, 
        hashkey: str
    ) -> bool:
        """Delete a Redis hash."""
        try:
            self.redis_client.delete(hashkey)
            return True
        except Exception as e:
            logger.error(f"Redis hash delete failed for {hashkey}, error: {e}")
            self.telemetry.record_redis_error()
            return False

    def del_sub_hash(
        self, 
        hashkey: str, 
        hashsubkey: str
    ) -> bool:
        """Delete a field from a Redis hash."""
        try:
            self.redis_client.hdel(hashkey, hashsubkey)
            return True
        except Exception as e:
            logger.error(f"Redis hash field delete failed for {hashkey}:{hashsubkey}, error: {e}")
            self.telemetry.record_redis_error()
            return False

    def add_set(
        self, 
        set_key: str, 
        set_value: str
    ) -> bool:
        """Add a member to a Redis set."""
        try:
            self.redis_client.sadd(set_key, set_value)
            return True
        except Exception as e:
            logger.error(f"Redis SADD failed for {set_key}:{set_value}, error: {e}")
            self.telemetry.record_redis_error()
            return False

    def get_set_members(
        self, 
        set_key: str
    ) -> List[str]:
        """Get all members of a Redis set."""
        try:
            members = self.redis_client.smembers(set_key)
            return [member.decode("utf-8") for member in members]
        except Exception as e:
            logger.error(f"Redis SMEMBERS failed for {set_key}, error: {e}")
            self.telemetry.record_redis_error()
            return []

    def delete_set(
        self, 
        set_key: str, 
        set_value: str
    ) -> bool:
        """Remove a member from a Redis set."""
        try:
            self.redis_client.srem(set_key, set_value)
            return True
        except Exception as e:
            logger.error(f"Redis SREM failed for {set_key}:{set_value}, error: {e}")
            self.telemetry.record_redis_error()
            return False

    def is_set_member(
        self, 
        set_key: str, 
        set_value: str
    ) -> bool:
        """Check if a value is a member of a Redis set."""
        try:
            return bool(self.redis_client.sismember(set_key, set_value))
        except Exception as e:
            logger.error(f"Redis SISMEMBER failed for {set_key}:{set_value}, error: {e}")
            self.telemetry.record_redis_error()
            return False
    
    # def get_multival_hash(self, hashkey, hashsubkeys):
    #     try:
    #         result = self.redis_client.hmget(hashkey, hashsubkeys)
    #         print("result is ", result)
    #         return result
    #         # if result is None or len(result) == 0:
    #         #     return None
    #         # decoded_result = {key.decode('utf-8'): value.decode('utf-8') for (key, value) in result.items()}
    #         # return decoded_result
    #     except Exception as err:
    #         logger.error(f"Redis_hashkey: {hashkey} -> {hashsubkeys} | HMGET_error: {err} ")
    #         return None
