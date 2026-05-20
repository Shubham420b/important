"""
- @author:      Vashudev
- @project:     Shasta
- @codebase:    Telemetry Pipeline Codebase
- @language:    Python
"""

import json
from typing import Any, Dict, Optional
from datetime import datetime
from src.services.redis_service import RedisService
from src.services.database_service import DatabaseService
from src.utils.logger import LoggerService
from src.utils.exceptions import CustomException

logger = LoggerService().get_logger(__name__, '/connection/connectionModule')

class InfrastructureService(CustomException):
    """
    Service class for managing infrastructure metadata and operations.
    Handles caching and retrieval of infrastructure details from both Redis and database
    """
    def __init__(
        self, 
        database_client: DatabaseService,
        redis_client: RedisService
    ) -> None:
        """Initialize the service with Redis and database connections."""
        self.database_client = database_client
        self.redis_client = redis_client
    
    def _parse_cloud_header(
        self,
        cloud_header: Any
    ) -> Dict[str, Any]:
        """Parse cloud-header which can be a dict or a JSON string. Returns empty dict on failure."""
        if not cloud_header:
            return {}
        if isinstance(cloud_header, dict):
            return cloud_header
        try:
            return json.loads(cloud_header)
        except (json.JSONDecodeError, TypeError):
            logger.warning(f"Failed to parse cloud-header: {cloud_header}")
            return {}

    def _overlay_cloud_header(
        self,
        infra_metadata: Dict[str, Any],
        cloud_header: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Overlay cloud-header fields onto infra_metadata. Only overwrites if the value is present in cloud-header."""
        mapping = {
            "shasta-org": "org_id",
            "shasta-venue": "venue_id",
            "shasta-infra": "infra_id",
            "shasta-infra-category": "infra_category",
            "shasta-site-venue": "site_venue_id",
        }
        for header_key, metadata_key in mapping.items():
            value = cloud_header.get(header_key)
            if value is not None:
                infra_metadata[metadata_key] = value
        return infra_metadata

    def _normalize_metadata_string(
        self, 
        infra_metadata: Dict[str, Any]
    ) -> Dict[str, Any]:
        # Handle string fields - replace single quotes with backticks if value exists and is not "null"
        infra_metadata["org_name"] = infra_metadata.get("org_name").replace("'", "`") if infra_metadata.get("org_name") is not None and infra_metadata.get("org_name") != "null" else None
        infra_metadata["venue_name"] = infra_metadata.get("venue_name").replace("'", "`") if infra_metadata.get("venue_name") is not None and infra_metadata.get("venue_name") != "null" else None
        infra_metadata["infra_name"] = infra_metadata.get("infra_name").replace("'", "`") if infra_metadata.get("infra_name") is not None and infra_metadata.get("infra_name") != "null" else None
        
        # Handle integer fields - convert to int if value exists and is not "null"
        infra_metadata["org_id"] = int(infra_metadata.get("org_id")) if infra_metadata.get("org_id") is not None and infra_metadata.get("org_id") != "null" else None
        infra_metadata["venue_id"] = int(infra_metadata.get("venue_id")) if infra_metadata.get("venue_id") is not None and infra_metadata.get("venue_id") != "null" else None
        infra_metadata["infra_id"] = int(infra_metadata.get("infra_id")) if infra_metadata.get("infra_id") is not None and infra_metadata.get("infra_id") != "null" else None
        infra_metadata["infra_category"] = int(infra_metadata.get("infra_category")) if infra_metadata.get("infra_category") is not None and infra_metadata.get("infra_category") != "null" else None
        infra_metadata["site_venue_id"] = int(infra_metadata.get("site_venue_id")) if infra_metadata.get("site_venue_id") is not None and infra_metadata.get("site_venue_id") != "null" else None
        infra_metadata["parent_org_id"] = int(infra_metadata.get("parent_org_id")) if infra_metadata.get("parent_org_id") is not None and infra_metadata.get("parent_org_id") != "null" else None
        infra_metadata["msp_id"] = int(infra_metadata.get("msp_id")) if infra_metadata.get("msp_id") is not None and infra_metadata.get("msp_id") != "null" else None
        infra_metadata["parent_venue_id"] = int(infra_metadata.get("parent_venue_id")) if infra_metadata.get("parent_venue_id") is not None and infra_metadata.get("parent_venue_id") != "null" else None
        infra_metadata["infra_type_id"] = int(infra_metadata.get("infra_type_id")) if infra_metadata.get("infra_type_id") is not None and infra_metadata.get("infra_type_id") != "null" else None
        
        return infra_metadata

    def _get_metadata_from_database(
        self, 
        device_serial: str
    ) -> Dict[str, Any]:
        """Fetch infrastructure metadata from the database"""
        try:
            device_details = {"device_serial": device_serial}
            logger.debug(f"No metadata record found for device_serial {device_serial} in redis. Trying to get data from database")
            
            device_details_query = f"""
                SELECT
                    infra_table.mac_address,
                    infra_table.org_id,
                    infra_table.venue_id,
                    infra_table.infra_item_id,
                    infra_table.infra_category,
                    infra_table.infra_display_name,
                    infra_table.real_infra,
                    venue_table.name as venue_name,
                    org_table.display_name as org_name,
                    org_table.org_type_id as org_type_id,
                    infra_table.enabled,
                    infra_table.is_active,
                    infra_table.infra_type_id,
                    infra_table.serial_number as infra_serial,
                    infra_table.is_stale
                FROM
                    public.\"Venue\" as venue_table
                    INNER JOIN public.\"Infrastructure\" as infra_table ON (
                        venue_table.venue_id = infra_table.venue_id AND
                        infra_table.is_active = true AND
                        infra_table.mac_address = %s
                    )
                    INNER JOIN public.\"Organization\" as org_table ON (
                        org_table.org_id = infra_table.org_id AND
                        org_table.is_active = true
                    )
            """
            device_details_params = (device_serial,)
            query_result = self.database_client.get_database_data(device_details_query, device_details_params)
            # logger.debug(f"Infra metadata query result: {query_result}")
            
            if not query_result:
                logger.warning(f"No metadata record found for device_serial {device_serial} in database. This device is not registered with Shasta cloud")
                device_details.update({
                    "is_supported_by_cloud": "false",
                    "is_real_infra": "true"
                })
            else:
                query_result = query_result[0]
                device_details.update({
                    "org_id": query_result[1],
                    "venue_id": query_result[2],
                    "infra_id": query_result[3],
                    "infra_category": query_result[4],
                    "infra_name": query_result[5],
                    "is_real_infra": str(query_result[6]).lower(),
                    "venue_name": query_result[7],
                    "org_name": query_result[8],
                    "org_type_id": query_result[9],
                    "enabled": str(query_result[10]).lower(),
                    "is_active": str(query_result[11]).lower(),
                    "infra_type_id": query_result[12],
                    "infra_serial": query_result[13] if query_result[13] is not None else "null",
                    "is_stale": str(bool(query_result[14])).lower(),
                    "is_supported_by_cloud": "true"
                })
            
            # Cache the results in Redis
            self.redis_client.set_multivalue_hash(str(device_serial), device_details)
            
            return device_details
            
        except Exception as err:
            logger.error(f"Device_serial: {device_serial} | kafka_topic: connection | device metadata Err: {err}")
            return {"device_serial": device_serial}

    def get_infra_metadata(
        self, 
        device_serial: str
    ) -> Dict[str, Any]:
        """Get infrastructure metadata, first trying Redis cache then falling back to database"""
        infra_metadata = self.redis_client.get_hash_all(device_serial)
        return self._normalize_metadata_string(infra_metadata) if infra_metadata else self._normalize_metadata_string(self._get_metadata_from_database(device_serial))
    
    def _get_org_type_id_from_database(
        self, 
        org_id: str, 
        device_serial: str
    ) -> int | None:
        """Fetch organization type ID from database"""
        try:
            logger.debug(f"No org_type_id for device_serial {device_serial} found in redis. Trying to get data from database")
            query = """SELECT org_type_id FROM "Organization" WHERE org_id = %s AND is_active = %s"""
            query_params = (org_id, True)
            result = self.database_client.get_database_data(query, query_params)
            
            if not result:
                # Cache the fact that org_type_id doesn't exist to avoid repeated DB calls
                self.redis_client.set_hash(device_serial, "org_type_id", "null")
                return None
                
            org_type_id = result[0][0]
            # Cache the result in Redis
            self.redis_client.set_hash(device_serial, "org_type_id", org_type_id)
            
            return org_type_id
            
        except Exception as err:
            logger.error(f"Device_serial: {device_serial} | kafka_topic: connection | device metadata Err: {err}")
            return None

    def get_org_type_id(
        self, 
        infra_metadata: Dict[str, Any], 
        device_serial: str
    ) -> int | None:
        """Get organization type ID, first trying Redis cache then falling back to database"""
        try:
            org_id = infra_metadata.get("org_id")
            if not org_id:
                return None
                
            org_type_id = infra_metadata.get("org_type_id")
            if org_type_id is None:
                org_type_id = self._get_org_type_id_from_database(org_id, device_serial)
            elif org_type_id == "null":
                # This means we previously checked and found no org_type_id in database
                return None
                
            return int(org_type_id) if org_type_id is not None and org_type_id != "null" else None
            
        except Exception as err:
            logger.error(f"Error in get_org_type_id | Error {err}")
            return None

    def _get_infra_enabled_from_database(
        self, 
        device_serial: str
    ) -> str | None:
        """Fetch infrastructure enabled status from database"""
        try:
            logger.debug(f"No enabled status for device_serial {device_serial} found in redis. Trying to get data from database")
            query = """SELECT enabled FROM public.\"Infrastructure\" WHERE mac_address = %s AND is_active = %s"""
            query_params = (device_serial, True)
            result = self.database_client.get_database_data(query, query_params)
            
            if not result:
                self.redis_client.set_hash(device_serial, "enabled", "null")
                return None
                
            enabled = str(result[0][0]).lower()
            # Cache the result in Redis
            self.redis_client.set_hash(device_serial, "enabled", enabled)
            
            return enabled
            
        except Exception as err:
            logger.error(f"Error in get_enabled | Error {err}")
            return None

    def is_infra_enabled(
        self, 
        infra_metadata: Dict[str, Any], 
        device_serial: str
    ) -> bool | None:
        """Check if infrastructure is enabled, first trying Redis cache then falling back to database"""
        try:
            is_enabled = infra_metadata.get("enabled")
            if is_enabled is None:
                is_enabled = self._get_infra_enabled_from_database(device_serial)
            elif is_enabled == "null":
                # This means we previously checked and found no enabled in database                
                return False
            
            return is_enabled.lower() == "true" if is_enabled is not None and is_enabled != "null" else False
            
        except Exception as err:
            logger.error(f"Error in is_infra_enabled | Error {err}")
            return None

    def is_infra_real(
        self, 
        device_serial: str
    ) -> bool | None:
        """Check if infrastructure is real, first trying Redis cache then falling back to database"""
        infra_metadata = self.get_infra_metadata(device_serial)
        return infra_metadata.get("is_real_infra", "true").lower() == 'true'
    
    def is_infra_supported_by_cloud(
        self, 
        device_serial: str
    ) -> bool | None:
        """Check if infrastructure is supported by cloud, first trying Redis cache then falling back to database"""
        infra_metadata = self.get_infra_metadata(device_serial)
        return infra_metadata.get("is_supported_by_cloud", "false").lower() == "true"
    
    def get_infra_stats(
        self, 
        device_serial: str
    ) -> Dict[str, Any]:
        """Get infrastructure stats from Redis"""
        infra_stats = self.redis_client.get_hash_all(device_serial + "_stats")
        return infra_stats if infra_stats else {}
    
    def get_infra_last_dhcp(
        self, 
        device_serial: str
    ) -> Dict[str, Any]:
        """Get DHCP VSI from infrastructure stats"""
        infra_stats = self.get_infra_stats(device_serial)
        return infra_stats.get("dhcp_vsi_object", {})
    
    def get_infra_last_status(
        self, 
        device_serial: str
    ) -> Dict[str, Any]:
        """Get last status from infrastructure stats"""
        infra_stats = self.get_infra_stats(device_serial)
        return infra_stats.get("last_status", {})
    
    def _get_infra_last_status_from_database(
        self, 
        device_serial: str
    ) -> Dict[str, Any]:
        """Get last status from database"""
        logger.debug(f"No last recorded status for device_serial {device_serial} found in redis. Trying to get data from database")
    
        query = f"""SELECT status FROM public.\"Infrastructure\" WHERE mac_address = %s AND is_active = %s"""
        query_params = (device_serial, True)
        result = self.database_client.get_database_data(query, query_params)
        if not result:
            self.redis_client.set_hash(device_serial+"_stats", "infra_status", "null")
            return "pending"
        else:
            last_status = result[0][0]
            self.redis_client.set_hash(device_serial+"_stats", "infra_status", last_status)
            return last_status

    def get_site_venue_id(
        self, 
        device_serial: str
    ) -> str | None:
        """Get site venue ID from infrastructure metadata"""
        device_details_query = f"""
            SELECT 
                org_table.parent_org_id as parent_org_id,
                org_table.msp_id as msp_id,
                venue_table.parent_venue_id as parent_venue_id,
                venue_table.site_id as site_venue_id                

            FROM 
                public.\"Venue\" as venue_table 
                INNER JOIN public.\"Infrastructure\" as infra_table ON (
                    venue_table.venue_id = infra_table.venue_id AND 
                    infra_table.is_active = true AND 
                    infra_table.mac_address = %s
                ) 
                INNER JOIN public.\"Organization\" as org_table ON (
                    org_table.org_id = infra_table.org_id AND 
                    org_table.is_active = true
                )
        """
        device_details_params = (device_serial,)
        query_result = self.database_client.get_database_data(device_details_query, device_details_params)
        parent_details = {}
        if not query_result:
            logger.warning(f"No parent metadata record found for device_serial {device_serial} in database. This device is not registered with Shasta cloud")
            parent_details.update({
                "parent_org_id": "null",
                "msp_id": "null",
                "parent_venue_id": "null",
                "site_venue_id": "null"
            })
        else:
            query_result = query_result[0]
            parent_details.update({
                "parent_org_id": query_result[0] or "null",
                "msp_id": query_result[1] or "null",
                "parent_venue_id": query_result[2] or "null",
                "site_venue_id": query_result[3] or "null"
            })
        
        # Cache the results in Redis
        self.redis_client.set_multivalue_hash(str(device_serial), parent_details)        
        return parent_details

    def _get_infra_type_id_from_database(
        self, 
        device_serial: str
    ) -> str | None:
        """Get infrastructure type ID from database"""
        logger.debug(f"No infra_type_id for device_serial {device_serial} found in redis. Trying to get data from database")
        query = f"""
            SELECT 
                infra_type_id 
            FROM public.\"Infrastructure\" 
            WHERE 
                mac_address = %s AND 
                is_active = %s
        """
        query_params = (device_serial, True)
        result = self.database_client.get_database_data(query, query_params)
        if not result:
            self.redis_client.set_hash(device_serial, "infra_type_id", "null")
            return None
                
        infra_type_id = result[0][0]
        # Cache the result in Redis
        self.redis_client.set_hash(device_serial, "infra_type_id", infra_type_id)

        return infra_type_id

    def _get_infra_type_from_database(
        self, 
        device_serial: str
    ) -> str | None:
        """Get infrastructure type from database"""
        logger.debug(f"No infra_type for device_serial {device_serial} found in redis. Trying to get data from database")
        query = f"""
            SELECT 
                infra_type
            FROM public.\"Infrastructure\" 
            WHERE 
                mac_address = %s AND 
                is_active = %s
        """
        query_params = (device_serial, True)
        result = self.database_client.get_database_data(query, query_params)
        if not result:
            self.redis_client.set_hash(device_serial, "infra_type", "null")
            return None
                
        infra_type = result[0][0]
        # Cache the result in Redis
        self.redis_client.set_hash(device_serial, "infra_type", infra_type)

        return infra_type

    def _get_infra_serial_from_database(
        self,
        device_serial: str
    ) -> str | None:
        """Get infrastructure serial from database"""
        logger.debug(f"No infra_serial for device_serial {device_serial} found in redis. Trying to get data from database")
        query = f"""
            SELECT
                serial_number
            FROM public.\"Infrastructure\"
            WHERE
                mac_address = %s AND
                is_active = %s
        """
        query_params = (device_serial, True)
        result = self.database_client.get_database_data(query, query_params)

        if not result or result[0][0] is None:
            self.redis_client.set_hash(device_serial, "infra_serial", "null")
            return None

        infra_serial = result[0][0]
        # Cache the result in Redis
        self.redis_client.set_hash(device_serial, "infra_serial", infra_serial)

        return infra_serial

    def _get_infra_is_stale_from_database(
        self,
        device_serial: str
    ) -> bool:
        """Get is_stale flag from database for the given infrastructure device."""
        logger.debug(f"No is_stale for device_serial {device_serial} found in redis. Trying to get data from database")
        query = """SELECT is_stale FROM public."Infrastructure" WHERE mac_address = %s AND is_active = %s"""
        query_params = (device_serial, True)
        result = self.database_client.get_database_data(query, query_params)
        if not result or result[0][0] is None:
            self.redis_client.set_hash(device_serial, "is_stale", "false")
            return False
        is_stale = bool(result[0][0])
        self.redis_client.set_hash(device_serial, "is_stale", str(is_stale).lower())
        return is_stale
    
    def get_infrastructure_context(
        self,
        device_serial: str,
        cloud_header: Optional[Any] = None
    ) -> Dict[str, Any]:
        """Get infrastructure context with caching and validation."""
        t_start = datetime.now()
        
        # if not self.is_infra_supported_by_cloud(device_serial):
        #     logger.debug(f"Infra {device_serial} is not supported by cloud, discarding alert")
        #     return {}
        
        # Get all infrastructure data in one go
        infra_metadata = self.get_infra_metadata(device_serial)
        infra_stats = self.get_infra_stats(device_serial)

        # Only call database function if infra_status is not in cache
        if "infra_status" in infra_stats:
            infra_last_status = infra_stats["infra_status"]
        else:
            infra_last_status = self._get_infra_last_status_from_database(device_serial)

        if "infra_type_id" in infra_metadata:
            infra_type_id = infra_metadata["infra_type_id"]
        else:
            infra_type_id = self._get_infra_type_id_from_database(device_serial)
            infra_metadata["infra_type_id"] = infra_type_id

        if "infra_type" in infra_metadata:
            infra_type = infra_metadata["infra_type"]
        else:
            infra_type = self._get_infra_type_from_database(device_serial)
            infra_metadata["infra_type"] = infra_type

        if "infra_serial" in infra_metadata:
            infra_serial = infra_metadata["infra_serial"]
        else:
            infra_serial = self._get_infra_serial_from_database(device_serial)
            infra_metadata["infra_serial"] = infra_serial

        if "is_stale" in infra_metadata:
            raw = infra_metadata["is_stale"]
            infra_metadata["is_stale"] = str(raw).lower() == "true"
        else:
            infra_metadata["is_stale"] = self._get_infra_is_stale_from_database(device_serial)

        if "device_serial" not in infra_metadata:
            infra_metadata["device_serial"] = device_serial
            self.redis_client.set_hash(device_serial, "device_serial", device_serial)

        # Overlay cloud-header values — takes priority over Redis/DB for present keys
        if cloud_header is not None:
            parsed_cloud_header = self._parse_cloud_header(cloud_header)
            logger.debug(f"Infrastructure | device_serial: {device_serial} | infra_metadata before cloud-header overlay: {infra_metadata}")
            if parsed_cloud_header:
                infra_metadata = self._overlay_cloud_header(infra_metadata, parsed_cloud_header)
                logger.debug(f"Infrastructure | device_serial: {device_serial} | original metadata: {infra_metadata} |cloud-header overlay applied: {parsed_cloud_header}")

        if not all(key in infra_metadata for key in ["parent_org_id", "msp_id", "parent_venue_id", "site_venue_id"]):
            parent_details = self.get_site_venue_id(device_serial)
            infra_metadata.update(parent_details)

        result = {
            "device_serial": device_serial,
            "infra_metadata": infra_metadata,
            "infra_stats": infra_stats,
            "dhcp_vsi": infra_stats.get("dhcp_vsi_object", "{}"),
            "is_infra_enabled": self.is_infra_enabled(infra_metadata, device_serial),
            "infra_org_type_id": self.get_org_type_id(infra_metadata, device_serial),
            "last_recorded_status": infra_last_status
        }
        logger.debug(f"[TIMING] get_infrastructure_context: {(datetime.now() - t_start).total_seconds()*1000:.2f}ms")
        
        return result