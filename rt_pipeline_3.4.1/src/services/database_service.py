import time
from functools import wraps
import psycopg
from psycopg import OperationalError, InterfaceError, ProgrammingError, sql
from typing import Any, List, Tuple, Optional

from src.services.opentelemetry_service import TelemetryManager
from src.utils.logger import LoggerService
from src.config.database_config import DATABASE_CONNECTION_STRING, MAX_RETRIES, RETRY_DELAY

logger = LoggerService().get_logger(__name__, '/main/mainModule')

class Singleton(type):
    """
    An metaclass for singleton purpose. Every singleton class should inherit from this class by 'metaclass=Singleton'.
    """
    _instances = {}

    def __call__(cls, *args, **kwargs):
        if cls not in cls._instances:
            cls._instances[cls] = super(Singleton, cls).__call__(*args, **kwargs)
        return cls._instances[cls]

def retry(function):
    # """Wrapper function to retry database operations on connection failure."""
    # @wraps(function)
    # def wrapper(self, query: str, value: Any) -> Any:
    #     for attempt in range(MAX_RETRIES):
    #         try:
    #             return function(self, query, value)
    #         except (InterfaceError, OperationalError) as e:
    #             logger.error(f"Database connection failed (attempt {attempt + 1}/{MAX_RETRIES}): {e}")
    #             if attempt < MAX_RETRIES - 1:
    #                 print("------------------------------ inside max treties", MAX_RETRIES, "attemps is ", attempt)
    #                 time.sleep(RETRY_DELAY)
    #                 self._close_connections()
    #                 self.create_database_connection()
    #             else:
    #                 raise
    # return wrapper

    """Wrapper function to retry database operations on connection failure."""
    @wraps(function)
    def wrapper(self, query: str, value: Any) -> Any:
        for attempt in range(MAX_RETRIES):
            try:
                return function(self, query, value)
            except (InterfaceError, OperationalError) as e:
                logger.error("Database connection failed. Retrying connection attempt")
                time.sleep(RETRY_DELAY)
                for db_values in (self.cursor, self.connection):
                    try:
                        db_values.close()
                    except:
                        pass
                self.telemetry.record_database_reconnect()
                self.create_database_connection()
    return wrapper

class DatabaseService(metaclass=Singleton):
    """Database service class providing connection management and query operations."""
    
    def __init__(
        self
    ) -> None:
        """Initialize database service with a single connection."""
        self.connection = None
        self.cursor = None
        self.telemetry = TelemetryManager.get_instance()


    def get_or_create_database_connection(
        self
    ) -> None:
        """Get existing database connection or create a new one."""
        if not self.connection or not self.cursor:
            self.create_database_connection()

    def create_database_connection(
        self
    ) -> None:
        """Create a new database connection."""
        try:
            self.connection = psycopg.connect(
                DATABASE_CONNECTION_STRING,
                autocommit=False
            )
            self.cursor = self.connection.cursor()
            self.telemetry.record_database_connect()
            self.telemetry.update_database_connection_status(True)
            logger.info("Database connected")
        except OperationalError as e:
            self.telemetry.record_database_error()
            logger.error(f"Database operational error: {e}", exc_info=True)
            raise
        except InterfaceError as e:
            self.telemetry.record_database_error()
            logger.error(f"Database interface error: {e}", exc_info=True)
            raise
        except Exception as e:
            self.telemetry.record_database_error()
            logger.error(f"Unexpected database error: {e}", exc_info=True)
            raise

    def _close_connections(
        self
    ) -> None:
        """Close database connections."""
        if self.cursor:
            try:
                self.cursor.close()
            except:
                pass
        if self.connection:
            try:
                self.connection.close()
            except:
                pass
        self.cursor = None
        self.connection = None
        self.telemetry.update_database_connection_status(False)


    @retry
    def get_database_data(
        self, 
        query: str, 
        value: Tuple
    ) -> Optional[List[Tuple]]:
        """Execute a SELECT query and return results."""
        try:
            self.cursor.execute(query, value)
            return self.cursor.fetchall()
        except Exception as e:
            logger.error(f"Error executing SELECT query: {e}", exc_info=True)
            self.connection.rollback()
            return None

    @retry
    def single_store_to_database(
        self, 
        query: str, 
        value: Tuple
    ) -> Optional[List[Tuple]]:
        """Execute a single INSERT query."""
        try:
            self.cursor.execute(query, value)
            try:
                return self.cursor.fetchall()
            except ProgrammingError:
                return None
        except Exception as e:
            logger.error(f"Error executing SINGLE INSERT query: {e}", exc_info=True)
            self.connection.rollback()
            return None

    @retry
    def bulk_store_to_database(
        self, 
        query: str, 
        params: List[Tuple]
    ) -> Optional[List[Tuple]]:
        """Execute a bulk INSERT query."""
        try:
            firstTuple = params[0] if params else None
            lengthOfFirstTuple = len(firstTuple) if firstTuple is not None else 0
            query = query.replace("%s", f"({', '.join(['%s'] * lengthOfFirstTuple)})")
            self.cursor.executemany(query, params, returning=True)
            try:
                all_inserted = []
                for result in self.cursor.results():
                    all_inserted.extend(result.fetchall())

                return all_inserted
            except ProgrammingError:
                logger.debug("No rows returned after Bulk INSERT query")
                return None
        except Exception as e:
            logger.error(f"Error executing BULK INSERT query: {e}", exc_info=True)
            self.connection.rollback()
            return None

    def __del__(
        self
    ) -> None:
        """Cleanup method to ensure connections are closed."""
        logger.info("Closing database connections")
        self._close_connections()

