#!/usr/bin/env python3
"""
Identity & API Key Cache Migration Script
Migrate existing identities and API keys from PostgreSQL to Redis cache

Usage:
    python identity_cache_migration.py [OPTIONS]

Options:
    --verify-only       Only verify existing cache, don't migrate
    --cleanup          Clean up all identity cache entries (use with --force)
    --force            Force cleanup operation
    --batch-size N     Number of identities to process per batch (default: 100)
    --dry-run          Show what would be done without making changes
    --help             Show this help message
"""

import os
import sys
import time
import argparse
import logging
import traceback
from typing import List, Dict, Optional, Tuple
from dataclasses import dataclass

# =============================================================================
# CONFIGURATION - EDIT THESE VALUES FOR YOUR ENVIRONMENT
# =============================================================================

# Database Configuration (PostgreSQL)
DB_CONFIG = {
    'host': 'duploservices-prod-shasta-services-cluster.cluster-ctk4omio40wt.us-west-2.rds.amazonaws.com',           # e.g., 'localhost' or 'postgres.namespace.svc.cluster.local'
    'port': 5432,                           # Default PostgreSQL port
    'database': 'prod_organization',       # Your database name
    'user': 'shastauser',                # Database username
    'password': 'kSgx84Dqlszzn^tLbDDf'             # Database password
}

# Alternative: Use full DATABASE_URL (comment out DB_CONFIG above and uncomment below)
# DATABASE_URL = "postgresql://username:password@hostname:5432/database_name"

# Redis Configuration
REDIS_CONFIG = {
    'host': 'master.duplo-prod-shasta-shared.kjluzo.usw2.cache.amazonaws.com',              # e.g., 'localhost' or 'redis.namespace.svc.cluster.local'
    'port': 6379,                           # Default Redis port
    'password': 'yWBFU87WxoG6SCiA',          # Redis password (None if no password)
    'db': 0,                                # Redis database number
    'ssl': True,                            # Enable SSL/TLS (required for AWS ElastiCache in-transit encryption)
    'ssl_check_hostname': False,            # Skip hostname verification (AWS ElastiCache specific)
    'ssl_cert_reqs': None                   # Skip certificate requirements (AWS ElastiCache specific)
}

# Alternative: Use full REDIS_URL (comment out REDIS_CONFIG above and uncomment below)
# REDIS_URL = "rediss://username:password@hostname:6379/0"  # Note: 'rediss://' for SSL connections
# Or with password: REDIS_URL = "rediss://:password@hostname:6379/0"

# For non-SSL Redis, change ssl=False in REDIS_CONFIG above or use:
# REDIS_URL = "redis://hostname:6379/0"

# =============================================================================
# END CONFIGURATION
# =============================================================================

try:
    import psycopg2
    import psycopg2.extras
except ImportError:
    print("Error: psycopg2 not installed. Install with: pip install psycopg2-binary")
    sys.exit(1)

try:
    import redis
except ImportError:
    print("Error: redis not installed. Install with: pip install redis")
    sys.exit(1)


@dataclass
class MigrationStats:
    total_found: int = 0
    successful: int = 0
    failed: int = 0
    errors: List[str] = None
    
    # API Key specific stats
    api_keys_total: int = 0
    api_keys_successful: int = 0
    api_keys_failed: int = 0
    
    def __post_init__(self):
        if self.errors is None:
            self.errors = []


class IdentityApiKeyMigration:
    def __init__(self):
        self.setup_logging()
        self.db_conn = None
        self.redis_conn = None
        self.stats = MigrationStats()
        
    def setup_logging(self):
        """Set up logging configuration"""
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(levelname)s - %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        self.logger = logging.getLogger(__name__)
    
    def connect_database(self) -> bool:
        """Connect to PostgreSQL database"""
        try:
            # Check if DATABASE_URL is defined in config
            if 'DATABASE_URL' in globals():
                self.logger.info("Connecting to database using hardcoded DATABASE_URL...")
                self.db_conn = psycopg2.connect(DATABASE_URL)
            else:
                # Use individual config values
                self.logger.info(f"Connecting to database: {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['database']}")
                self.db_conn = psycopg2.connect(**DB_CONFIG)
            
            # Test the connection
            with self.db_conn.cursor() as cursor:
                cursor.execute('SELECT version();')
                version = cursor.fetchone()
                self.logger.info(f"Database connected successfully: {version[0][:50]}...")
            
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to connect to database: {e}")
            self.logger.error("Please check your database configuration at the top of this file")
            return False
    
    def connect_redis(self) -> bool:
        """Connect to Redis with SSL/TLS support"""
        try:
            # Check if REDIS_URL is defined in config
            if 'REDIS_URL' in globals():
                self.logger.info("Connecting to Redis using hardcoded REDIS_URL...")
                self.redis_conn = redis.from_url(REDIS_URL)
            else:
                # Use individual config values
                redis_config = REDIS_CONFIG.copy()
                redis_config['decode_responses'] = True
                
                # Remove None password
                if redis_config.get('password') is None:
                    redis_config.pop('password', None)
                
                # Log connection details (hide password)
                log_config = redis_config.copy()
                if 'password' in log_config:
                    log_config['password'] = '***'
                self.logger.info(f"Connecting to Redis with SSL: {log_config}")
                
                self.redis_conn = redis.Redis(**redis_config)
            
            # Test the connection
            self.logger.info("Testing Redis connection...")
            self.redis_conn.ping()
            self.logger.info("Redis connected successfully with SSL/TLS")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to connect to Redis: {e}")
            self.logger.error("Please check:")
            self.logger.error("  - Redis host and port are correct")
            self.logger.error("  - Password is correct")
            self.logger.error("  - SSL/TLS settings match your Redis configuration")
            self.logger.error("  - Network connectivity to Redis host")
            return False
    
    def get_active_identities(self) -> List[Dict]:
        """Fetch all active identities from database"""
        try:
            query = '''
                SELECT identity_id, email, name as user_name
                FROM "Identity" 
                WHERE is_active = true 
                ORDER BY identity_id
            '''
            
            with self.db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
                cursor.execute(query)
                identities = cursor.fetchall()
                
                # Convert to list of dicts for easier handling
                result = [dict(row) for row in identities]
                self.logger.info(f"Found {len(result)} active identities in database")
                return result
                
        except Exception as e:
            self.logger.error(f"Failed to fetch identities: {e}")
            raise
    
    def get_active_api_keys(self) -> List[Dict]:
        """Fetch all active API keys from database"""
        try:
            query = '''
                SELECT api_id, name as user_name
                FROM "APIKey" 
                WHERE is_active = true 
                ORDER BY api_id
            '''
            
            with self.db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
                cursor.execute(query)
                api_keys = cursor.fetchall()
                
                # Convert to list of dicts for easier handling
                result = [dict(row) for row in api_keys]
                self.logger.info(f"Found {len(result)} active API keys in database")
                return result
                
        except Exception as e:
            self.logger.error(f"Failed to fetch API keys: {e}")
            raise
    
    def cache_identity(self, identity_id: str, email: str, user_name: str) -> bool:
        """Cache a single identity in Redis"""
        try:
            key = f"identity:{identity_id}"
            data = {
                'identity': identity_id,
                'email': email,
                'user_name': user_name or ''  # Handle None values
            }
            
            self.redis_conn.hset(key, mapping=data)
            return True
            
        except Exception as e:
            error_msg = f"Failed to cache identity:{identity_id} - {str(e)}"
            self.logger.debug(error_msg)
            self.stats.errors.append(error_msg)
            return False
    
    def cache_api_key(self, api_id: str, user_name: str) -> bool:
        """Cache a single API key in Redis with user_name"""
        try:
            key = f"api_key:{api_id}"
            data = {
                'user_name': user_name or ''  # Handle None values
            }
            
            self.redis_conn.hset(key, mapping=data)
            return True
            
        except Exception as e:
            error_msg = f"Failed to cache api_key:{api_id} - {str(e)}"
            self.logger.debug(error_msg)
            self.stats.errors.append(error_msg)
            return False
    
    def verify_cached_identity(self, identity_id: str) -> bool:
        """Check if identity exists in cache"""
        try:
            key = f"identity:{identity_id}"
            exists = self.redis_conn.exists(key)
            return bool(exists)
        except Exception as e:
            self.logger.debug(f"Failed to verify identity:{identity_id} - {e}")
            return False
    
    def verify_cached_api_key(self, api_id: str) -> bool:
        """Check if API key exists in cache"""
        try:
            key = f"api_key:{api_id}"
            exists = self.redis_conn.exists(key)
            return bool(exists)
        except Exception as e:
            self.logger.debug(f"Failed to verify api_key:{api_id} - {e}")
            return False
    
    def migrate_identities(self, dry_run: bool = False, batch_size: int = 100, mode: str = 'default') -> MigrationStats:
        """Migrate all identities to cache"""
        self.logger.info("Starting identity cache migration...")
        
        # Fetch all identities
        identities = self.get_active_identities()
        self.stats.total_found = len(identities)
        
        if dry_run:
            self.logger.info(f"DRY RUN: Would migrate {len(identities)} identities")
            return self.stats
        
        if not identities:
            self.logger.info("No identities found to migrate")
            return self.stats
        
        # Process in batches
        for i in range(0, len(identities), batch_size):
            batch = identities[i:i + batch_size]
            batch_num = (i // batch_size) + 1
            total_batches = (len(identities) + batch_size - 1) // batch_size
            
            self.logger.info(f"Processing batch {batch_num}/{total_batches} ({len(batch)} identities)")
            
            for identity in batch:
                identity_id = identity['identity_id']
                email = identity['email']
                user_name = identity['user_name']
                
                if self.cache_identity(identity_id, email, user_name):
                    self.stats.successful += 1
                else:
                    self.stats.failed += 1
                    
                # Log progress every 50 successful operations
                if self.stats.successful % 50 == 0:
                    self.logger.debug(f"Progress: {self.stats.successful} cached successfully")
            
            # Small delay between batches to be gentle on Redis
            if i + batch_size < len(identities):
                time.sleep(0.1)
        
        # Migrate API keys
        self.logger.info("\n=== Starting API Key Migration ===")
        api_keys = self.get_active_api_keys()
        self.stats.api_keys_total = len(api_keys)
        
        batch_size = 100
        for i in range(0, len(api_keys), batch_size):
            batch = api_keys[i:i + batch_size]
            self.logger.info(f"Processing API key batch {i//batch_size + 1} ({len(batch)} keys)")
            
            for api_key in batch:
                api_id = str(api_key['api_id'])
                user_name = api_key['user_name']
                
                # Skip existing if in skip mode
                if mode == 'skip-existing' and self.verify_cached_api_key(api_id):
                    continue
                
                if self.cache_api_key(api_id, user_name):
                    self.stats.api_keys_successful += 1
                else:
                    self.stats.api_keys_failed += 1
                    
                # Log progress every 50 successful operations
                if self.stats.api_keys_successful % 50 == 0:
                    self.logger.debug(f"API Key progress: {self.stats.api_keys_successful} cached successfully")
            
            # Small delay between batches to be gentle on Redis
            if i + batch_size < len(api_keys):
                time.sleep(0.1)
        
        self.logger.info(f"Identity migration completed: {self.stats.successful} success, {self.stats.failed} failed")
        self.logger.info(f"API key migration completed: {self.stats.api_keys_successful} success, {self.stats.api_keys_failed} failed")
        
        total_errors = self.stats.failed + self.stats.api_keys_failed
        if total_errors > 0:
            self.logger.warning(f"Total failed migrations: {total_errors}")
            for error in self.stats.errors[-5:]:  # Show last 5 errors
                self.logger.warning(f"  {error}")
        
        return self.stats
    
    def verify_migration(self) -> Tuple[bool, Dict]:
        """Verify migration by checking cache coverage for both identities and API keys"""
        self.logger.info("Starting migration verification...")
        
        # Verify identities
        try:
            with self.db_conn.cursor() as cursor:
                cursor.execute('SELECT COUNT(*) FROM "Identity" WHERE is_active = true')
                identity_db_count = cursor.fetchone()[0]
        except Exception as e:
            self.logger.error(f"Failed to get identity database count: {e}")
            return False, {}
        
        # Verify API keys
        try:
            with self.db_conn.cursor() as cursor:
                cursor.execute('SELECT COUNT(*) FROM "APIKey" WHERE is_active = true')
                apikey_db_count = cursor.fetchone()[0]
        except Exception as e:
            self.logger.error(f"Failed to get API key database count: {e}")
            return False, {}
        
        # Get cache counts
        try:
            identity_cache_keys = self.redis_conn.keys('identity:*')
            identity_cache_count = len(identity_cache_keys)
            apikey_cache_keys = self.redis_conn.keys('api_key:*')
            apikey_cache_count = len(apikey_cache_keys)
        except Exception as e:
            self.logger.error(f"Failed to get cache counts: {e}")
            return False, {}
        
        # Sample verification for identities
        try:
            with self.db_conn.cursor() as cursor:
                cursor.execute('''
                    SELECT identity_id 
                    FROM "Identity" 
                    WHERE is_active = true 
                    ORDER BY RANDOM()
                    LIMIT 50
                ''')
                sample_identities = [row[0] for row in cursor.fetchall()]
        except Exception as e:
            self.logger.error(f"Failed to get sample identities: {e}")
            return False, {}
        
        # Sample verification for API keys
        try:
            with self.db_conn.cursor() as cursor:
                cursor.execute('''
                    SELECT api_id 
                    FROM "APIKey" 
                    WHERE is_active = true 
                    ORDER BY RANDOM()
                    LIMIT 50
                ''')
                sample_apikeys = [row[0] for row in cursor.fetchall()]
        except Exception as e:
            self.logger.error(f"Failed to get sample API keys: {e}")
            return False, {}
        
        # Check sample identities
        identity_found_in_cache = 0
        for identity_id in sample_identities:
            if self.verify_cached_identity(identity_id):
                identity_found_in_cache += 1
        
        # Check sample API keys  
        apikey_found_in_cache = 0
        for api_id in sample_apikeys:
            if self.verify_cached_api_key(api_id):
                apikey_found_in_cache += 1
        
        # Calculate rates
        identity_sample_rate = (identity_found_in_cache / len(sample_identities)) * 100 if sample_identities else 0
        identity_coverage_rate = (identity_cache_count / identity_db_count) * 100 if identity_db_count > 0 else 0
        
        apikey_sample_rate = (apikey_found_in_cache / len(sample_apikeys)) * 100 if sample_apikeys else 0
        apikey_coverage_rate = (apikey_cache_count / apikey_db_count) * 100 if apikey_db_count > 0 else 0
        
        verification_data = {
            'identity_db_count': identity_db_count,
            'identity_cache_count': identity_cache_count,
            'identity_sample_tested': len(sample_identities),
            'identity_sample_found': identity_found_in_cache,
            'identity_sample_rate': identity_sample_rate,
            'identity_coverage_rate': identity_coverage_rate,
            'apikey_db_count': apikey_db_count,
            'apikey_cache_count': apikey_cache_count,
            'apikey_sample_tested': len(sample_apikeys),
            'apikey_sample_found': apikey_found_in_cache,
            'apikey_sample_rate': apikey_sample_rate,
            'apikey_coverage_rate': apikey_coverage_rate
        }
        
        # Log results
        self.logger.info(f"IDENTITIES - Database: {identity_db_count}, Cache: {identity_cache_count}")
        self.logger.info(f"IDENTITIES - Sample: {identity_found_in_cache}/{len(sample_identities)} found ({identity_sample_rate:.1f}%)")
        self.logger.info(f"IDENTITIES - Coverage: {identity_coverage_rate:.1f}%")
        
        self.logger.info(f"API KEYS - Database: {apikey_db_count}, Cache: {apikey_cache_count}")
        self.logger.info(f"API KEYS - Sample: {apikey_found_in_cache}/{len(sample_apikeys)} found ({apikey_sample_rate:.1f}%)")
        self.logger.info(f"API KEYS - Coverage: {apikey_coverage_rate:.1f}%")
        
        # Consider verified if both sample rates >= 95%
        identity_verified = identity_sample_rate >= 95.0 or identity_db_count == 0
        apikey_verified = apikey_sample_rate >= 95.0 or apikey_db_count == 0
        overall_verified = identity_verified and apikey_verified
        
        if overall_verified:
            self.logger.info("✅ Migration verification PASSED")
        else:
            self.logger.error("❌ Migration verification FAILED")
            if not identity_verified:
                self.logger.error("  - Identity sample rate below 95%")
            if not apikey_verified:
                self.logger.error("  - API key sample rate below 95%")
        
        return overall_verified, verification_data
    
    def cleanup_cache(self, force: bool = False, dry_run: bool = False) -> int:
        """Clean up all identity and API key cache entries"""
        if not force and not dry_run:
            self.logger.error("Cleanup requires --force flag for safety")
            return 0
        
        self.logger.warning("⚠️  Starting cache cleanup...")
        
        try:
            # Get identity keys
            identity_keys = self.redis_conn.keys('identity:*')
            identity_count = len(identity_keys)
            
            # Get API key keys
            apikey_keys = self.redis_conn.keys('api_key:*')
            apikey_count = len(apikey_keys)
            
            total_keys = identity_count + apikey_count
            
            if dry_run:
                self.logger.info(f"DRY RUN: Would delete:")
                self.logger.info(f"  - {identity_count} identity cache keys")
                self.logger.info(f"  - {apikey_count} API key cache keys")
                self.logger.info(f"  - {total_keys} total keys")
                return total_keys
            
            if total_keys == 0:
                self.logger.info("No cache keys found")
                return 0
            
            deleted_count = 0
            
            # Delete identity keys
            if identity_keys:
                self.logger.info(f"Deleting {identity_count} identity cache keys...")
                deleted = self.redis_conn.delete(*identity_keys)
                deleted_count += deleted
                self.logger.info(f"Successfully deleted {deleted} identity cache entries")
            
            # Delete API key keys
            if apikey_keys:
                self.logger.info(f"Deleting {apikey_count} API key cache keys...")
                deleted = self.redis_conn.delete(*apikey_keys)
                deleted_count += deleted
                self.logger.info(f"Successfully deleted {deleted} API key cache entries")
            
            self.logger.info(f"Total cache entries deleted: {deleted_count}")
            return deleted_count
            
        except Exception as e:
            self.logger.error(f"Failed to cleanup cache: {e}")
            return 0
    
    def run(self, args):
        """Main execution method"""
        try:
            # Connect to databases
            if not self.connect_database():
                return 1
            
            if not self.connect_redis():
                return 1
            
            # Execute based on arguments
            if args.cleanup:
                deleted = self.cleanup_cache(force=args.force, dry_run=args.dry_run)
                if deleted > 0 or args.dry_run:
                    self.logger.info("Cache cleanup completed")
                return 0
            
            elif args.verify_only:
                verified, data = self.verify_migration()
                return 0 if verified else 1
            
            else:
                # Default: run migration for both identities and API keys
                self.logger.info("Starting migration for identities and API keys...")
                
                # Migrate both identities and API keys in one operation
                mode = 'skip-existing' if args.skip_existing else 'default'
                stats = self.migrate_identities(dry_run=args.dry_run, batch_size=args.batch_size, mode=mode)
                
                # Log final summary  
                self.logger.info("")
                self.logger.info("=== MIGRATION SUMMARY ===")
                self.logger.info(f"IDENTITIES: {stats.successful} successful, {stats.failed} failed")
                self.logger.info(f"API KEYS: {stats.api_keys_successful} successful, {stats.api_keys_failed} failed")
                total_successful = stats.successful + stats.api_keys_successful
                total_failed = stats.failed + stats.api_keys_failed
                self.logger.info(f"TOTAL: {total_successful} successful, {total_failed} failed")
                
                # Run verification unless skipped
                if not args.dry_run:
                    self.logger.info("")
                    verified, _ = self.verify_migration()
                
                return 0 if total_failed == 0 else 1
                
        except KeyboardInterrupt:
            self.logger.info("Migration interrupted by user")
            return 1
        except Exception as e:
            self.logger.error(f"Migration failed: {e}")
            self.logger.debug(traceback.format_exc())
            return 1
        finally:
            self.cleanup_connections()
    
    def cleanup_connections(self):
        """Clean up database connections"""
        if self.db_conn:
            self.db_conn.close()
        if self.redis_conn:
            self.redis_conn.close()


def main():
    parser = argparse.ArgumentParser(
        description='Migrate identity and API key data from PostgreSQL to Redis cache',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Configuration:
  Edit the DB_CONFIG and REDIS_CONFIG sections at the top of this file
  with your database and Redis connection details.

Examples:
  python identity_cache_migration.py                    # Run migration for identities and API keys
  python identity_cache_migration.py --verify-only      # Verify only
  python identity_cache_migration.py --dry-run          # Show what would be done
  python identity_cache_migration.py --cleanup --force  # Clean cache

Before running:
  1. Edit DB_CONFIG with your PostgreSQL connection details
  2. Edit REDIS_CONFIG with your Redis connection details
  3. Install dependencies: pip install psycopg2-binary redis
        """
    )
    
    parser.add_argument(
        '--verify-only',
        action='store_true',
        help='Only verify existing cache, do not migrate'
    )
    
    parser.add_argument(
        '--cleanup',
        action='store_true',
        help='Clean up all identity and API key cache entries (requires --force)'
    )
    
    parser.add_argument(
        '--force',
        action='store_true',
        help='Force cleanup operation'
    )
    
    parser.add_argument(
        '--batch-size',
        type=int,
        default=100,
        help='Number of identities to process per batch (default: 100)'
    )
    
    parser.add_argument(
        '--dry-run',
        action='store_true',
        help='Show what would be done without making changes'
    )
    
    parser.add_argument(
        '--skip-existing',
        action='store_true',
        help='Skip identities and API keys that already exist in cache'
    )
    
    args = parser.parse_args()
    
    # Validate arguments
    if args.cleanup and not args.force and not args.dry_run:
        print("Error: --cleanup requires --force flag for safety")
        return 1
    
    if args.batch_size < 1:
        print("Error: --batch-size must be at least 1")
        return 1
    
    # Run migration
    migration = IdentityApiKeyMigration()
    return migration.run(args)


if __name__ == '__main__':
    sys.exit(main())