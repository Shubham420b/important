#!/usr/bin/env python3
"""
Migration script to update org_id in Redis cache from PostgreSQL database.
- @author:      Your Name
- @project:     Shasta
- @purpose:     Migration script for org_id updates

Requirements:
    pip install redis psycopg2-binary

Usage:
    python migrate_org_ids.py 1 123 --dry-run            # Test run: venue_id 1, org_id 123
    python migrate_org_ids.py 1 123                      # Migrate venue 1 devices to org_id 123
"""

import redis
import psycopg2
import logging
from typing import List, Dict, Any
from datetime import datetime

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# ========================================
# UPDATE THESE CREDENTIALS FOR YOUR ENV
# ========================================
REDIS_CONFIG = {
    'host': 'master.duplo-prod-shasta-shared.kjluzo.usw2.cache.amazonaws.com',        # e.g., 'localhost' or '10.1.1.100'
    'port': 6379,
    'db': 0,
    'password': 'yWBFU87WxoG6SCiA',            # Set to 'your-password' if Redis requires auth
    'decode_responses': True,
    'ssl': True,                               # Enable TLS/SSL
    'ssl_cert_reqs': None                      # Don't require SSL certificate verification
}

POSTGRES_CONFIG = {
    'host': 'duploservices-prod-shasta-telemetry-cluster.cluster-ctk4omio40wt.us-west-2.rds.amazonaws.com',     # e.g., 'localhost' or '10.1.1.200'
    'port': 5432,
    'database': 'telemetry',     # Your database name
    'user': 'shastauser',     # Your username
    'password': 'sHstProd1028cn^13jIOkPOliIv'  # Your password
}

class OrgIdMigration:
    """Migration class to update org_id in Redis cache from database."""
    
    def __init__(self):
        """Initialize Redis and Database connections."""
        try:
            # Initialize Redis connection
            self.redis_client = redis.Redis(**REDIS_CONFIG)
            self.redis_client.ping()  # Test connection
            logger.info("Successfully connected to Redis")
            
            # Initialize PostgreSQL connection
            self.db_connection = psycopg2.connect(**POSTGRES_CONFIG)
            self.db_connection.autocommit = True
            logger.info("Successfully connected to PostgreSQL")
            
        except Exception as e:
            logger.error(f"Failed to initialize connections: {e}")
            raise

    def __del__(self):
        """Clean up connections."""
        try:
            if hasattr(self, 'db_connection'):
                self.db_connection.close()
        except:
            pass

    def get_devices_to_migrate(self, venue_id: int) -> List[str]:
        """
        Fetch device_serials from database for a specific venue.
        
        Args:
            venue_id: The venue_id to filter devices by
        
        Returns:
            List of device_serial strings
        """
        try:
            # Base query to get device serials from Infrastructure table for specific venue
            base_query = """
                SELECT 
                    mac_address
                FROM 
                    public."Infrastructure"
                WHERE 
                    is_active = true 
                    AND real_infra = true
                    AND venue_id = %s
            """
            
            base_query += " ORDER BY mac_address"
            
            logger.info(f"Executing query to fetch devices for venue_id {venue_id}...")
            
            # Execute query using direct PostgreSQL connection
            cursor = self.db_connection.cursor()
            cursor.execute(base_query, (venue_id,))
            result = cursor.fetchall()
            cursor.close()
            
            devices = [row[0] for row in result]
            
            logger.info(f"Found {len(devices)} devices in venue {venue_id} to migrate")
            return devices
            
        except Exception as e:
            logger.error(f"Error fetching devices to migrate: {e}")
            return []

    def check_redis_cache_status(self, device_serial: str) -> Dict[str, Any]:
        """Check current status of device in Redis cache."""
        try:
            cached_data = self.redis_client.hgetall(device_serial)
            return cached_data if cached_data else {}
        except Exception as e:
            logger.error(f"Error checking Redis cache for {device_serial}: {e}")
            return {}

    def update_single_device(self, device_serial: str, org_id: int) -> bool:
        """Update org_id for a single device in Redis."""
        try:
            self.redis_client.hset(device_serial, "org_id", org_id)
            logger.debug(f"Updated org_id to {org_id} for device {device_serial}")
            return True
        except Exception as e:
            logger.error(f"Failed to update org_id for {device_serial}: {e}")
            return False

    def bulk_update_devices(self, devices: List[str], org_id: int, dry_run: bool = False) -> Dict[str, int]:
        """
        Update org_id for multiple devices.
        
        Args:
            devices: List of device_serial strings
            org_id: The org_id to set for all devices
            dry_run: If True, only log what would be updated without making changes
        
        Returns:
            Dictionary with counts: {'updated': int, 'failed': int, 'skipped': int}
        """
        stats = {'updated': 0, 'failed': 0, 'skipped': 0}
        
        logger.info(f"Starting {'DRY RUN' if dry_run else 'ACTUAL'} migration of {len(devices)} devices to org_id {org_id}")
        
        for device_serial in devices:
            try:
                # Check current cache status
                cached_data = self.check_redis_cache_status(device_serial)
                
                if not cached_data:
                    logger.info(f"Device {device_serial} not in cache, skipping")
                    stats['skipped'] += 1
                    continue
                
                current_org_id = cached_data.get('org_id')
                
                if str(current_org_id) == str(org_id):
                    logger.debug(f"Device {device_serial} already has correct org_id {org_id}")
                    stats['skipped'] += 1
                    continue
                
                logger.info(f"Device {device_serial}: updating org_id from {current_org_id} to {org_id}")
                
                if not dry_run:
                    if self.update_single_device(device_serial, org_id):
                        stats['updated'] += 1
                    else:
                        stats['failed'] += 1
                else:
                    logger.info(f"[DRY RUN] Would update {device_serial} org_id to {org_id}")
                    stats['updated'] += 1
                    
            except Exception as e:
                logger.error(f"Error processing device {device_serial}: {e}")
                stats['failed'] += 1
        
        return stats

    def run_migration(self, venue_id: int, org_id: int, dry_run: bool = False):
        """
        Run the complete migration process for a single venue.
        
        Args:
            venue_id: The venue_id to migrate devices for
            org_id: The org_id to set for all devices in the venue
            dry_run: If True, only simulate the migration
        """
        start_time = datetime.now()
        logger.info(f"Starting venue {venue_id} migration to org_id {org_id} {'(DRY RUN)' if dry_run else ''}")
        
        try:
            # Get devices to migrate for the specific venue
            devices = self.get_devices_to_migrate(venue_id)
            
            if not devices:
                logger.warning(f"No devices found for venue_id {venue_id}")
                return
            
            # Show summary
            logger.info(f"Migration summary:")
            logger.info(f"  Venue ID: {venue_id}")
            logger.info(f"  Total devices: {len(devices)}")
            logger.info(f"  Target org_id: {org_id}")
            
            # Perform the migration
            stats = self.bulk_update_devices(devices, org_id, dry_run=dry_run)
            
            # Final summary
            duration = datetime.now() - start_time
            logger.info(f"Migration completed in {duration.total_seconds():.2f} seconds")
            logger.info(f"Results: Updated={stats['updated']}, Failed={stats['failed']}, Skipped={stats['skipped']}")
            
        except Exception as e:
            logger.error(f"Migration failed: {e}")
            raise


def main():
    """Main function to run the migration."""
    import argparse
    import sys
    
    parser = argparse.ArgumentParser(description='Migrate org_id for devices in a specific venue')
    parser.add_argument('venue_id', type=int, help='The venue_id to migrate devices for')
    parser.add_argument('org_id', type=int, help='The org_id to set for all devices in the venue')
    parser.add_argument('--dry-run', action='store_true', help='Simulate migration without making changes')
    
    args = parser.parse_args()
    
    try:
        migration = OrgIdMigration()
        migration.run_migration(venue_id=args.venue_id, org_id=args.org_id, dry_run=args.dry_run)
    except Exception as e:
        logger.error(f"Migration script failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()