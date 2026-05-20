"""
- @author:      Vashudev
- @project:     Shasta
- @codebase:    Telemetry Pipeline Codebase
- @language:    Python
"""

import redis
import time
import sys, os

from redis.backoff import ExponentialBackoff
from redis.retry import Retry
from redis.exceptions import (BusyLoadingError,ConnectionError,TimeoutError)
from utils.dbConnect import DBConnect
from utils.redisConnect import RedisConnect
from utils.getConfiguration import getConfigValues

from utils.logger_manager import LoggerClass
import json


logger = LoggerClass().get_logger(__name__, 'mainModule')

class SyncRedis():
    def __init__(self, config_json):
        """
            Objective: Object Constructor.
            Parameters: 
                # config_json: configuration values json object
            Return value: None
        """
        
        try:
            logger.info("Initializing Pipeline Object Constructor")
            self.total_DB_reconnect_try = 0
            self.max_DB_reconnect_try = 5
            self.total_REDIS_reconnect_try = 0
            self.max_REDIS_reconnect_try = 5
            self.config_json = config_json
            self.db_url = config_json["TELEMETRY_DB_URL"]
            self.db_name = config_json["TELEMETRY_DB_NAME"]
            self.db_username = config_json["TELEMETRY_DB_USERNAME"]
            self.db_password = config_json["TELEMETRY_DB_PASSWORD"]
            self.redis_host = config_json["REDIS_HOST"]
            self.redis_port = config_json["REDIS_PORT"]
            self.redis_password = config_json["REDIS_PASSWORD"]
            self.cache_type = config_json["CACHE_TYPE"]

        except KeyError as initException:
            logger.exception("Constructor KeyNotFound Error: %s ", initException)
            sys.exit(1)
        except Exception as initException:
            logger.exception("Constructor Error: %s",initException)
            sys.exit(1)
    
    def initiateDatabaseConnection(self):
        """
            Objective: To initialize Database connection for redis synchronization.
            Parameters: None
            Return value: None
        """
        
        logger.info("Initializing Database Connection.")
        try:            
            connection_string =  "postgres://" + self.db_username + ":" + self.db_password + "@" + self.db_url + "/" + self.db_name
            self.database_object = DBConnect(connection_string)
            if self.database_object.connection is None or self.database_object.cursor is None:
                if self.total_DB_reconnect_try == self.max_DB_reconnect_try:
                    logger.error("Database Retries Max Limit Reached. Terminating Script.")
                    sys.exit(1)
                else:
                    logger.warning("Unable To Connect With Database. Retrying...")
                    time.sleep(5)
                    self.total_DB_reconnect_try = self.total_DB_reconnect_try + 1
                    self.initiateDatabaseConnection()
        except Exception as dbError:
            logger.exception("Database Connection Error: %s",dbError)


    def initiateRedisConnection(self):
        """
            Objective: To initialize Redis connection for redis synchronization
            Parameters: None
            Return value: None
        """
        
        logger.info("Initializing Redis Connection.")
        try:
            self.redis = RedisConnect(self.redis_host, self.redis_port, self.redis_password, self.cache_type)
            if self.redis.is_active_redis == False:
                if self.total_REDIS_reconnect_try == self.max_REDIS_reconnect_try:
                    logger.error("Redis Retries Max Limit Reached. Terminating Script.")
                    sys.exit(1)
                else:
                    logger.warning("Unable To Connect With Redis. Retrying...")
                    time.sleep(5)
                    self.total_REDIS_reconnect_try = self.total_REDIS_reconnect_try + 1
                    self.initiateRedisConnection()
        except Exception as redisError:
            logger.exception("Redis Connection Error: %s",redisError)
    
    def startSync(self):
        """
            Objective: Initialize the redis synchronizer.
            Parameters: None
            Return value: None
        """
        
        try:
            self.initiateDatabaseConnection()
            self.initiateRedisConnection()

            # infra_query = "SELECT mac_address, org_id, venue_id, is_active from public.\"Infrastructure\" where is_active = true;"
            infra_query = "select infra_table.mac_address, infra_table.org_id, infra_table.venue_id, infra_table.infra_item_id, infra_table.infra_display_name, venue_table.name as venue_name, org_table.display_name as org_name, infra_table.infra_category, infra_table.is_active from public.\"Venue\" as venue_table inner join public.\"Infrastructure\"  as infra_table on(venue_table.venue_id = infra_table.venue_id and infra_table.is_active = true) inner join public.\"Organization\" as org_table on (org_table.org_id = infra_table.org_id and org_table.is_active = true)"

            infra_details = self.database_object.select_query(infra_query)
            if infra_details is not None and len(infra_details) > 0:
                logger.info("Infrastructure Found In Database.")
                count = 0
                for each_infra in infra_details:
                    print("---------- each", each_infra)
                    serial_number = each_infra[0]
                    org_id = each_infra[1]
                    venue_id = each_infra[2]
                    infra_id = each_infra[3]
                    infra__name = each_infra[4]
                    venue_name = each_infra[5]
                    org_name = each_infra[6]
                    infra_category = each_infra[7]
                    logger.info("Serial Number %s  , Org Id %s  , Venue Id %s, Infra Id %s, Infra_name %s, Venue Name %s, org_name %s, infra_category %s", serial_number, org_id, venue_id, infra_id, infra__name, venue_name, org_name, infra_category)

                    if  serial_number is None:
                        logger.error("Serial Number Is None")
                        continue
                    if org_id is None:
                        logger.error("Org Id Is None")
                        continue
                    if venue_id is None:
                        logger.error("Venue Id Is None")
                        continue
                    if infra_id is None:
                        logger.error("Infra Id Is None")
                        continue
                    if infra__name is None:
                        logger.error("Infra Name Is None")
                        infra__name = 'None'
                    if venue_name is None:
                        logger.warning("Venue Name Is None")
                        venue_name = 'None'
                    if org_name is None:
                        logger.warning("Organization Name Is None")
                        org_name = 'None'
                    if infra_category is None:
                        logger.warning("Infra Category Is None")
                    if serial_number is not None:
                        count = count + 1
                        logger.info("Syncing Redis For Serial: %s", serial_number)
                        json_details = {}
                        json_details["org_id"] = org_id
                        json_details["venue_id"] = venue_id
                        json_details["infra_id"] = infra_id
                        json_details["infra_name"] = infra__name
                        json_details["venue_name"] = venue_name
                        json_details["org_name"] = org_name
                        json_details["infra_category"] = infra_category

                        self.redis.setMultivalHash(serial_number, json_details)
                        # self.redis.setHash(serial_number,"org_id", org_id)
                        # self.redis.setHash(serial_number, "venue_id", venue_id)
                        # self.redis.setHash(serial_number, "infra_id", infra_id)
                        # self.redis.setHash(serial_number, "infra_name", infra__name)
                        # self.redis.setHash(serial_number, "venue_name", venue_name)

                    logger.info("Toal Infrastructure Synced: %s ",count)
            else:
                logger.info("No Infrastructure Found In Database")
        except ValueError as valueException:
            logger.error("Value Error: %s", valueException)
        except Exception as syncException:
            logger.error("Error In Redis Sync %s", syncException)
           

    


if __name__ == "__main__":                              #  Main Function Call

    config_values = getConfigValues()
    if config_values is None:
        sys.exit(1)
    sync_object = SyncRedis(config_values)
    sync_object.startSync()
