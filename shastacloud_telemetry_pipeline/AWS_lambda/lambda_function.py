"""
- @author:      Vashudev
- @project:     Shasta
- @codebase:    KibanaEvents AWS Lambda Codebase
- @language:    Python
"""
import sys
sys.path.insert(0, '/opt')

from utils.logger_manager import LoggerClass
from datetime import datetime
import time, pytz
logger = LoggerClass().getlogger(__name__, '/main/mainModule')

from utils.getConfiguration import getConfigValues
import time
import sys
from utils.dbConnect import DBConnect
from utils.opensearchConnect import OpenSearchConnect

class CustomException(Exception):
    pass
class OpensearchEventsLambda:

    def __init__(self, config_json):
        """
            Objective: Object Constructor.
            Parameters: 
                # config_json: configuration values json object
            Return value: None
        """
        
        try:
            logger.debug("Initializing Lambda Function Constructor")
            self.total_telemetry_DB_reconnect_try = 0
            self.max_telemetry_DB_reconnect_try = 5
            self.total_organization_DB_reconnect_try = 0
            self.max_organization_DB_reconnect_try = 5
            self.total_OPENSEARCH_reconnect_try = 0
            self.max_OPENSEARCH_reconnect_try = 5
            self.config_json = config_json
            self.telemetry_db_url = config_json["TELEMETRY_DB_URL"]
            self.telemetry_db_name = config_json["TELEMETRY_DB_NAME"]
            self.telemetry_db_username = config_json["TELEMETRY_DB_USERNAME"]
            self.telemetry_db_password = config_json["TELEMETRY_DB_PASSWORD"]
            self.organization_db_url = config_json["ORGANIZATION_DB_URL"]
            self.organization_db_name = config_json["ORGANIZATION_DB_NAME"]
            self.organization_db_username = config_json["ORGANIZATION_DB_USERNAME"]
            self.organization_db_password = config_json["ORGANIZATION_DB_PASSWORD"]
            self.opensearch_host = config_json["OPENSEARCH_HOST"]
            self.opensearch_port = config_json["OPENSEARCH_PORT"]
            self.opensearch_username = config_json["OPENSEARCH_USERNAME"]
            self.opensearch_password = config_json["OPENSEARCH_PASSWORD"]
            self.opensearch_realtime_index = config_json["OPENSEARCH_REALTIME_INDEX"]
            self.opensearch_org_level_index = config_json["OPENSEARCH_ORG_LEVEL_INDEX"]
            self.opensearch_venue_level_index = config_json["OPENSEARCH_VENUE_LEVEL_INDEX"]
            self.opensearch_combined_index = config_json["OPENSEARCH_COMBINED_INDEX"]
            self.development_env = config_json["DEVELOPMENT_ENV"]

        except KeyError as keyErr:
            logger.exception(f"Constructor KeyNotFound Error: {keyErr} ")
            sys.exit(1)
        except Exception as err:
            logger.exception(f"Constructor Error: {err}")
            sys.exit(1)

    def initiateTelemetryDatabaseConnection(self):
        """
            Objective: To initialize Database connection.
            Parameters: None
            Return value: None
        """
        
        logger.debug("Initializing Telemetry Database Connection.")
        try:            
            telemetry_connection_string =  "postgres://" + self.telemetry_db_username + ":" + self.telemetry_db_password + "@" + self.telemetry_db_url + "/" + self.telemetry_db_name
            self.telemetry_database_object = DBConnect(telemetry_connection_string)

            if self.telemetry_database_object.connection is None or self.telemetry_database_object.cursor is None:
                if self.total_telemetry_DB_reconnect_try == self.max_telemetry_DB_reconnect_try:
                    logger.error("Telemetry Database Retries Max Limit Reached. Terminating Script.")
                    sys.exit(1)
                else:
                    logger.warning("Unable To Connect With Telemetry Database. Retrying...")
                    time.sleep(5)
                    self.total_telemetry_DB_reconnect_try = self.total_telemetry_DB_reconnect_try + 1
                    self.initiateTelemetryDatabaseConnection()
        except Exception as dbError:
            logger.exception(f"Telemetry Database Connection Error: {dbError}")

    def initiateOrganizationDatabaseConnection(self):
        """
            Objective: To initialize Database connection.
            Parameters: None
            Return value: None
        """
        
        logger.debug("Initializing Organization Database Connection.")
        try:  
            organization_connection_string =  "postgres://" + self.organization_db_username + ":" + self.organization_db_password + "@" + self.organization_db_url + "/" + self.organization_db_name
            self.organization_database_object = DBConnect(organization_connection_string)

            if self.organization_database_object.connection is None or self.organization_database_object.cursor is None:
                if self.total_organization_DB_reconnect_try == self.max_organization_DB_reconnect_try:
                    logger.error("Organization Database Retries Max Limit Reached. Terminating Script.")
                    sys.exit(1)
                else:
                    logger.warning("Unable To Connect With Organization Database. Retrying...")
                    time.sleep(5)
                    self.total_organization_DB_reconnect_try = self.total_organization_DB_reconnect_try + 1
                    self.initiateOrganizationDatabaseConnection()
        except Exception as dbError:
            logger.exception(f"Organization Database Connection Error: {dbError}")

    def initiateOpenSearchConnection(self):
        """
            Objective: To initialize Opensearch connection
            Parameters: None
            Return value: None
        """
        
        logger.debug("Initializing OpenSearch Connection.")
        try:
            self.opensearch = OpenSearchConnect(self.opensearch_host, self.opensearch_port, self.opensearch_username, self.opensearch_password)
            if self.opensearch.client is None:
                if self.total_OPENSEARCH_reconnect_try == self.max_OPENSEARCH_reconnect_try:
                    logger.error("OpenSearch Retries Max Limit Reached. Terminating Script.")
                    sys.exit(1)
                else:
                    logger.warning("Unable To Connect With OpenSearch. Retrying...")
                    time.sleep(5)
                    self.total_OPENSEARCH_reconnect_try = self.total_OPENSEARCH_reconnect_try + 1
                    self.initiateOpenSearchConnection()
            else:
                logger.debug(f"Successfully connected with opensearch")
        except Exception as opensearchError:
            logger.exception(f"OpenSearch Connection Error: {opensearchError}")

    def shastaCombinedStats(self):
        """
        {
            "timestamp": "2023-02-03T12:34:56Z",
            "env": "dev",
            "total": {
                "organizations_count": 100,
                "venues_count": 500,
                "access_points_count": 10000,
                "ue_count": 50000,
                "platform_admin_count": 3,
                "platform_support_count": 12,
                "org_admin_count": 2,
                "org_support_count": 23
            }
        }

        """
        try:
            document = {}
            total_orgs = "select count(*) from public.\"Organization\" where is_active = true;"
            total_venues = "select count(*) from public.\"Venue\" where is_active = true;"
            total_ap = "select count(*) from public.\"Infrastructure\" where is_active = true;"
            total_ue = "select count(*) from device_realtime_clients;"
            total_identity = "\
                with identity_info as ( \
                    select count(*) as identity_count, role_id from public.\"Identity\" as identity_table where is_active = true group by role_id ) \
                select identity_info.identity_count,identity_info.role_id, role_table.role from identity_info inner join public.\"Role\" as role_table on  (role_table.role_id = identity_info.role_id and role_table.is_active = true)"

            current_time = datetime.fromtimestamp(time.time(),pytz.timezone("UTC"))
            org_count_result = self.telemetry_database_object.select_query(total_orgs)
            venues_count_result = self.telemetry_database_object.select_query(total_venues)
            ap_count_result = self.telemetry_database_object.select_query(total_ap)
            ue_count_result = self.telemetry_database_object.select_query(total_ue)
            identity_details_result = self.organization_database_object.select_query(total_identity)

            org_count = org_count_result[0][0]
            venues_count = venues_count_result[0][0]
            ap_count = ap_count_result[0][0]
            ue_count = ue_count_result[0][0]
            identity_mapping = {
                "Platform-Admin": "platform_admin_count",
                "Platform-Support": "platform_support_count",
                "Organization-Admin": "org_admin_count",
                "Organization-Support": "org_support_count",
                "Business-Admin": "business_admin_count"
            }

            document["timestamp"] = current_time
            document["env"] = self.development_env
            document["total"] = {}
            document["total"]["organizations_count"] = int(org_count)
            document["total"]["venues_count"] = int(venues_count)
            document["total"]["access_points_count"] = int(ap_count)
            document["total"]["ue_count"] = int(ue_count)

            for each_identity in identity_details_result:
                mapping_key = identity_mapping.get(each_identity[2])
                if mapping_key is not None:
                    document["total"][mapping_key] = each_identity[0]
                    del identity_mapping[each_identity[2]]
            if len(identity_mapping) > 0:
                for each_identity in identity_mapping:
                    document["total"][each_identity] = 0

        except Exception as Err:  
            logger.error(f"Error in shasta combined stats. Err: {Err}")
        finally:
            return document

    def shastaOrgLevelStats(self):
        """
        {
            "timestamp": "2023-02-03T12:34:56Z",
            "organization": {
                "name": "Organization A",
                "id": 1,
                "venues_count": 5,
                "access_points_count": 30,
                "ue_count": 3500,
                "platform_admin_count": 3,
                "platform_support_count": 12,
                "org_admin_count": 2,
                "org_support_count": 23
            }
        }

        """
        try:
            document = []
            orgs_level_stats = "\
                with org_details as (\
                        select org_table.org_id, org_table.display_name as org_name, count(venue_table.venue_id) as venue_count from public.\"Organization\" as org_table inner join public.\"Venue\" as venue_table on (venue_table.org_id = org_table.org_id and venue_table.is_active = true and org_table.is_active = true) group by org_table.org_id), \
                    ue_details as (\
                        select org_details.org_id, count(distinct device_realtime_clients.mac) as ue_count from org_details left join device_realtime_clients on(device_realtime_clients.org_id = org_details.org_id) group by org_details.org_id), infra_details as (select org_id, count(infra_table.infra_item_id) as infra_count from public.\"Infrastructure\" as infra_table where infra_table.is_active = true group by infra_table.org_id) \
                select org_details.org_id, org_details.org_name, coalesce(org_details.venue_count,0) as venue_count, coalesce(infra_details.infra_count,0) as infra_count,coalesce(ue_details.ue_count,0) as ue_count from org_details left join infra_details on (org_details.org_id = infra_details.org_id)left join ue_details on (org_details.org_id = ue_details.org_id)"

            orgs_level_identities = "\
                select count(*) as identity_count, role_id, role, org_id from ( \
                    select org_id, identity_table.role_id, role_table.role from public.\"Identity\" as identity_table inner join public.\"Role\" as role_table on ( \
                        identity_table.role_id = role_table. role_id and identity_table.is_active = true and role_table.is_active = true \
                    ) \
                ) as temp group by org_id, role_id, role"
            
            identity_mapping = {
                "Platform-Admin": "platform_admin_count",
                "Platform-Support": "platform_support_count",
                "Organization-Admin": "org_admin_count",
                "Organization-Support": "org_support_count",
                "Business-Admin": "business_admin_count"
            }
            
            current_time = datetime.fromtimestamp(time.time(),pytz.timezone("UTC"))
            org_stats_response = self.telemetry_database_object.select_query(orgs_level_stats)
            org_identity_response = self.organization_database_object.select_query(orgs_level_identities)
            
            org_identities = {}
            for each_identity in org_identity_response:
                org_id = each_identity[3]
                role = each_identity[2]
                if org_identities.get(org_id) is None:
                    org_identities[org_id] = {}
                org_obj = org_identities.get(org_id)
                mapping_key = identity_mapping.get(role)
                if mapping_key is not None:
                    org_obj[mapping_key] = each_identity[0]  
          
            for each_row in org_stats_response:
                response_json = {}
                response_json["_index"] = self.opensearch_org_level_index
                org_id = int(each_row[0])
                identity_details = org_identities.get(org_id, {})
                platform_admin_count = identity_details.get("platform_admin_count", 0)
                platform_support_count = identity_details.get("platform_support_count", 0)
                org_admin_count = identity_details.get("org_admin_count", 0)
                org_support_count = identity_details.get("org_support_count", 0)
                business_admin_count = identity_details.get("business_admin_count", 0)

                response_json["_source"] = {
                    "timestamp" : current_time,
                    "env": self.development_env,
                    "organization": {
                        "id": each_row[0],
                        "name": each_row[1],
                        "venues_count": each_row[2],
                        "access_points_count": each_row[3],
                        "ue_count": each_row[4],
                        "org_admin_count": org_admin_count,
                        "org_support_count": org_support_count,
                        "business_admin_count": business_admin_count
                    }
                }
                document.append(response_json)
        except Exception as Err:
            logger.error(f"Error in shasta orgs level stats. Err: {Err}")
        finally:
            return document

    def shastaVenueLevelStats(self):
        """
        {
            "timestamp": "2023-02-03T12:34:56Z",
            "venue": {
                "name": "Venue X",
                "id": 1,
                "org_id": 1,
                "org_name": "King Hotels",
                "access_points_count": 6,
                "ue_count": 230  
            }
        }
        """
        try:
            document = []
            venues_level_stats = "\
                with venue_details as (\
                        select org_table.org_id, org_table.display_name as org_name, venue_table.venue_id, venue_table.name as venue_name from public.\"Organization\" as org_table inner join public.\"Venue\" as venue_table on (venue_table.org_id = org_table.org_id and venue_table.is_active = true and org_table.is_active = true)),\
                    ue_details as (\
                        select venue_details.venue_id, count(distinct device_realtime_clients.mac) as ue_count from venue_details left join device_realtime_clients on(device_realtime_clients.venue_id = venue_details.venue_id) group by venue_details.venue_id), infra_details as (select venue_id, count(infra_table.infra_item_id) as infra_count from public.\"Infrastructure\" as infra_table where infra_table.is_active = true group by infra_table.venue_id)\
                select venue_details.org_id, venue_details.org_name, venue_details.venue_id, venue_details.venue_name, coalesce(infra_details.infra_count,0) as infra_count,coalesce(ue_details.ue_count,0) as ue_count from venue_details left join infra_details on (venue_details.venue_id = infra_details.venue_id)left join ue_details on (venue_details.venue_id = ue_details.venue_id)"
            
            current_time = datetime.fromtimestamp(time.time(),pytz.timezone("UTC"))
            venues_query_response = self.telemetry_database_object.select_query(venues_level_stats)

            for each_row in venues_query_response:
                response_json = {}
                response_json["_index"] = self.opensearch_venue_level_index
                response_json["_source"] = {
                    "timestamp" : current_time,
                    "env": self.development_env,
                    "venue": {
                        "org_id": each_row[0],
                        "org_name": each_row[1],
                        "id": each_row[2],
                        "name": each_row[3],
                        "access_points_count": each_row[4],
                        "ue_count": each_row[5]
                    }
                }
                document.append(response_json)
        except Exception as Err:
            logger.error(f"Error in shasta venues level stats. Err: {Err}")
        finally:
            return document

    def start_pipeline(self):
        """
            Objective: Initialize the pipeline.
            Parameters: None
            Return value: None
        """
        
        try:
            self.initiateTelemetryDatabaseConnection()
            self.initiateOrganizationDatabaseConnection()
            self.initiateOpenSearchConnection()

            shasta_combined_document = self.shastaCombinedStats()
            logger.debug("Sending Combined Data To OpenSearch")
            self.opensearch.sendDocument(shasta_combined_document, self.opensearch_combined_index)

            shasta_org_document = self.shastaOrgLevelStats()
            logger.debug("Sending Organization Level Data To OpenSearch")
            self.opensearch.bulkSend(shasta_org_document)

            shasta_venue_document = self.shastaVenueLevelStats()
            logger.debug("Sending Venue Level Data To OpenSearch")
            self.opensearch.bulkSend(shasta_venue_document)

        except Exception as topicException:
            logger.exception(f"Kafka Topic Exception: {topicException}")

# def lambda_handler():
def lambda_handler(event, context):

    logger.info("************************** Initializing Lambda Function For OpenSearch Dashboard ************************")

    config_values = getConfigValues()
    if config_values is None:
        sys.exit(1)
    telemetryObject = OpensearchEventsLambda(config_values)
    telemetryObject.start_pipeline()
