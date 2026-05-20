from src.services.database_service import DatabaseService
from src.services.redis_service import RedisService

class CacheFlush:
    """This is a service class to flush the device_serial keys from the cache."""

    def __init__(self, redis_client: RedisService, database_client: DatabaseService):
        self.redis_client = redis_client
        self.database_client = database_client

    def get_devices_from_db(self):
        """Fetch all active device serials from the database."""
        
        query = """
            select 
                i.mac_address as device_serial, 
                i.org_id, 
                i.venue_id, 
                i.infra_item_id as infra_id, 
                i.infra_category, 
                i.infra_display_name as infra_name, 
                i.real_infra as is_real_infra, 
                v.name as venue_name, 
                o.display_name as org_name, 
                o.org_type_id,
                i.enabled,
                i.infra_type_id,
                i.infra_type,
                o.parent_org_id,
                o.msp_id,
                v.parent_venue_id,
                v.site_id as site_venue_id
                from "Infrastructure" i join "Venue" v on i.venue_id = v.venue_id join "Organization" o
                on i.org_id = o.org_id where i.is_active = true and i.status in ('pending', 'connected', 'disconnected')
            """
        result = self.database_client.get_database_data(query, ())
        
        # Convert tuples to dictionaries
        column_names = ['device_serial', 'org_id', 'venue_id', 'infra_id', 'infra_category', 
                       'infra_name', 'is_real_infra', 'venue_name', 'org_name', 'org_type_id',
                       'enabled', 'infra_type_id', 'infra_type', 'parent_org_id', 'msp_id',
                       'parent_venue_id', 'site_venue_id']
        
        devices = [dict(zip(column_names, row)) for row in result]
        
        print(f"Fetched {len(devices)} devices from database")
        return devices
    
    def get_stale_devices_from_cache(self):
        """Fetch all stale device serials from the cache."""
        
        db_devices = self.get_devices_from_db()
        stale_devices = []

        for device in db_devices:
            device_serial = device['device_serial']
            cached_device_data = self.redis_client.get_hash_all(device_serial)
            
            if not cached_device_data:
                print(f"Device with device_serial {device_serial} found in DB but not in cache")
                continue
            
            # Compare keys and find mismatches
            mismatched_keys = []
            
            for key, db_value in device.items():
                
                # Convert cache key to match DB key format if needed
                cache_key = key
                cache_value = cached_device_data.get(cache_key)
                
                # Convert values to strings for comparison
                db_value_str = str(db_value) if db_value is not None else 'null'
                cache_value_str = cache_value.decode('utf-8') if isinstance(cache_value, bytes) else str(cache_value) if cache_value is not None else 'null'
                
                # Handle boolean conversion
                if isinstance(db_value, bool):
                    db_value_str = str(db_value).lower()
                
                # Compare values
                if db_value_str != cache_value_str:
                    mismatched_keys.append({
                        'key': key,
                        'db_value': db_value_str,
                        'cache_value': cache_value_str
                    })
                    1   2   3   5   6
            
            if mismatched_keys:
                print(f"\nDevice Serial: {device_serial}")
                print(f"Mismatched Keys: {[m['key'] for m in mismatched_keys]}")
                for mismatch in mismatched_keys:
                    print(f"  {mismatch['key']}: DB='{mismatch['db_value']}' vs Cache='{mismatch['cache_value']}'")
                
                stale_devices.append({
                    'device_serial': device_serial,
                    'mismatched_keys': mismatched_keys
                })
        
        print(f"\nTotal devices with mismatches: {len(stale_devices)}")
        return stale_devices
    
    def flush_stale_devices_from_cache(self):
        """Flush stale device serials from the cache."""
        
        stale_devices = self.get_stale_devices_from_cache()
        for device in stale_devices:
            device_serial = device['device_serial']
            # self.redis_client.delete_key(device_serial)
            print(f"Flushed device with device_serial {device_serial} from cache")