# from datetime import datetime
# import pytz  
# import os
# from utils.logger_manager import LoggerClass
# logger = LoggerClass().get_logger(__name__, '/healthcheck/healthcheckModule')

# class CustomException(Exception):
#    def __init__(self, message):
#       self.message = message
#    def __str__(self):
#       return (repr(self.message))

# # Function to fetch device details from database if no pre stored value found in cache.
# def getDetailsFromDatabase(device_serial, database_object):
#    try:
#       device_details = {"device_serial": device_serial}
#       logger.debug(f"Cached details not found for device_serial {device_serial}. Checking with database.")
#       get_device_details = f"""
#          select infra_table.mac_address, infra_table.org_id, infra_table.venue_id, infra_table.infra_item_id, infra_table.infra_category, infra_table.infra_display_name, venue_table.name as venue_name, org_table.display_name as org_name, infra_table.is_active from public.\"Venue\" as venue_table inner join public.\"Infrastructure\"  as infra_table on ( 
#             venue_table.venue_id = infra_table.venue_id and infra_table.is_active = true and infra_table.mac_address = '{device_serial}'
#          ) inner join public.\"Organization\" as org_table on ( 
#             org_table.org_id = infra_table.org_id and org_table.is_active = true
#          )
#       """
#       query_result = database_object.select_query(get_device_details)
#       if len(query_result) == 0:
#          logger.warning(f"No record found for device_serial {device_serial}. Not registered with shasta platform.") 
#       else:
#          query_result = query_result[0]
#          device_details["org_id"] = query_result[1]
#          device_details["venue_id"] = query_result[2]
#          device_details["infra_id"] = query_result[3]
#          device_details["infra_category"] = query_result[4]
#          device_details["infra_name"] = query_result[5]
#          device_details["venue_name"] = query_result[6]
#          device_details["org_name"] = query_result[7]
#    except Exception as Err:
#       logger.error(f"Device_serial: {device_serial} | Kafka_topic: connection | Device metadata error: {Err}")
#    finally:
#       return device_details

# # Function to generate query from parsed payload
# def queryGenerator(healthcheck_details):
#    try:
#       healthcheck_table = os.environ.get('DEVICE_HEALTH_TABLE')
#       keys = ["org_id", "venue_id", "device_serial", "timestamp", "sanity", "memory"]
#       healthcheck_query_key = f"INSERT INTO {healthcheck_table} ("
#       healthcheck_query_value = ""
#       healthcheck_query = ""
#       for each_key in keys:
#          healthcheck_query_key = healthcheck_query_key + each_key + ","
#          if healthcheck_details.get(each_key) is not None:
#             healthcheck_query_value = healthcheck_query_value + "'" + str(healthcheck_details[each_key]) + "',"
#          else:
#             healthcheck_query_value = healthcheck_query_value + "NULL,"
#       healthcheck_query_key = healthcheck_query_key[:-1] + ") VALUES("
#       healthcheck_query = healthcheck_query_key + healthcheck_query_value[:-1] + ")"
#       return healthcheck_query
#    except Exception as Err:
#       raise Exception(Err)

# # To parse the healthcheck payload and insert into database
# def healthcheckDataIngestion(message, database_object, redis):
#    """
#       Objective: To parse and insert AP's healthcheck topic data
#       Parameters:
#          # message:           Kafka payload for halthcheck topic
#          # database_object:   Database object
#          # redis:             Redis object
#       Return value:           None
#    """
#    try:
#       isSuccess = False
#       logger.info(f"Healthcheck | Payload  {message} " )
#       if message.get('payload') is None:
#          raise CustomException("Payload JSON not found")
#       if len(message.get('payload')) == 0:
#          raise CustomException("Payload JSON is invalid")
#       payload = message['payload']
#       if payload.get('serial') is None:
#          raise CustomException("Device_serial not found")
#       if len(payload.get('serial')) == 0:
#          raise CustomException("Device serial is invalid")
#       if payload.get('timestamp') is None:
#          raise CustomException("Timestamp not found")
#       if len(str(payload.get('timestamp'))) == 0:
#          raise CustomException("Timestamp is invalid")
         
#       device_serial = payload.get('serial').lower()
#       timestamp = datetime.fromtimestamp(payload['timestamp'],pytz.timezone("UTC"))
#       assert payload.get('sanity') is not None, "Device sanity not found"
#       infra_metadata = redis.getHashAll(device_serial)
#       if infra_metadata is None:
#          infra_metadata = getDetailsFromDatabase(device_serial, database_object)
#          redis.setMultivalHash(device_serial, infra_metadata)
#       healthcheck_details = {}
#       healthcheck_details["org_id"] = infra_metadata.get("org_id")
#       healthcheck_details["venue_id"] = infra_metadata.get("venue_id")
#       healthcheck_details["sanity"] = payload.get("sanity")
#       healthcheck_details["device_serial"] = payload.get("serial")
#       healthcheck_details["timestamp"] = timestamp
#       healthcheck_details["memory"] = payload.get("data",{}).get("unit",{}).get("memory")
#       healthcheck_query = queryGenerator(healthcheck_details)

#       query_response = database_object.insert_query(healthcheck_query)
#       if query_response:
#          database_object.connection.commit()
#          isSuccess = True
#          logger.info(f"Healthcheck | Device_serial {device_serial} | Payload_timestamp {timestamp} | Insert sucess")
#       else:
#          logger.error(f"Healthcheck | Device_serial {device_serial} | Payload_timestamp {timestamp} | Insert failed")
#    except CustomException as cusErr:
#       logger.error(f"Healthcheck | CustomError {cusErr}")
#    except AssertionError as assertErr:
#       logger.error(f"Healthcheck | Device_serial {device_serial} | Payload_timestamp {timestamp} | AssertionError {assertErr}")
#    except KeyError as kErr:
#       logger.error(f"Healthcheck | Device_serial {device_serial} | Payload_timestamp {timestamp} | KeyError {kErr}")
#    except Exception as Err:
#       logger.error(f"Healthcheck | Device_serial {device_serial} | Payload_timestamp {timestamp} | Error {Err}")
#    finally:
#       return isSuccess
