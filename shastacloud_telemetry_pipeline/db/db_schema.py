"""
- @author:      Vashudev
- @project:     Shasta
- @codebase:    Telemetry Pipeline Codebase
- @language:    Python
"""

import json
import os
import sys
from utils.logger_manager import LoggerClass

logger = LoggerClass().get_logger(__name__, '/main/mainModule')
from utils.database_manager import DatabaseManager
database_manager = DatabaseManager()
database_manager.get_or_create_database_connection()

def add_table_constraints():
   try:
      logger.debug("Adding constraints to tables")
      realtime_client_constraint = """
         DO $$BEGIN
            IF NOT EXISTS (
               SELECT 1
               FROM pg_constraint
               WHERE conname = 'unique_realtime_mac'
                  AND conrelid = 'device_realtime_clients'::regclass
            ) THEN
               ALTER TABLE device_realtime_clients
               ADD CONSTRAINT unique_realtime_mac UNIQUE (mac);
            END IF;
         END$$;
      """
      database_manager.cursor.execute(realtime_client_constraint)
      database_manager.connection.commit()
      # logger.debug(f"Add Constraints Query: {realtime_client_constraint} | Insert sucess")
   except KeyError as parseKeyError:
      logger.error(f"Add Constraints Error: {parseKeyError}")
      database_manager.connection.rollback()
      sys.exit(1)
   except Exception as dbException:
      logger.error(f"Add Constraints Error: {dbException}")
      database_manager.connection.rollback()
      sys.exit(1)

def create_database_tables(schema):
   """
      Objective: To create database schema tables and hypertables
      Parameters:
         # schema:      Schema payload for table
         # database_object:   Database object
      Return value:           None
   """
   try:
      for each_schema in schema:
         table_name = each_schema.get("entity")
         columns_list = each_schema.get("metaData")
         create_table_query = f"""
         CREATE TABLE IF NOT EXISTS {table_name} (
             """
         for each_column in columns_list:
            create_table_query  = create_table_query + f"{each_column.get('columnName')} {each_column.get('dataType')} {each_column.get('columnConstraints')},"
         create_table_query = create_table_query[:-1] + """
         );"""
         database_manager.cursor.execute(create_table_query)
         database_manager.connection.commit()
         # logger.debug(f"Query: {create_table_query} | Insert sucess")

         if (each_schema.get('isHypertable') == True):
            chunk_time = each_schema.get("chunkInterval")
            timeseries_column = each_schema.get("timeseriesColumn")
            create_hypertable_query = f"SELECT CREATE_HYPERTABLE ('{table_name}', '{timeseries_column}', if_not_exists => TRUE, chunk_time_interval => INTERVAL '{chunk_time}', migrate_data => true);"
            database_manager.cursor.execute(create_hypertable_query)
            database_manager.connection.commit()
            # logger.debug(f"Hypertable Query: {create_table_query} | Insert sucess")  
         logger.debug(f"{table_name} table completed")          
   except KeyError as parseKeyError:
      logger.error(f"Database Schema Migration Error: {parseKeyError}")
      database_manager.connection.rollback()
      sys.exit(1)
   except Exception as dbException:
      logger.error(f"Database Schema Migration Error: {dbException}")
      database_manager.connection.rollback()
      sys.exit(1)


def initiate_db_schema_setup():
   try:
      logger.debug("Initializing database schema migration")
      directory = './dbSchema/'
   
      for filename in os.listdir(directory):
         f = os.path.join(directory, filename)
         if os.path.isfile(f):
            # logger.debug("====================================================================================")
            # logger.debug(f"Processing file :  {f}")
            with open(f) as file:
               schema_json = json.load(file)
               database_schema = schema_json.get("schemaDefinition",[])[0].get("schema")
               create_database_tables(database_schema)
      # logger.debug("====================================================================================")
      # logger.debug("Adding constraints on database tables")
      add_table_constraints()
      logger.info("Database schema migration completed successfully")
   except KeyError as keyError:
      logger.exception(f"Database Schema Parsing KeyError {keyError} ")
      sys.exit(1)
   except FileNotFoundError as fnfError:
      logger.exception(f"Database Schema Parsing FileNotFoundError {fnfError} ")
      sys.exit(1)
   except Exception as err:
      logger.exception(f"Database Schem Error {err} ")
      sys.exit(1)

