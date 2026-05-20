# Firmware Upgrade Reboot Detection - Implementation Summary

## Overview
This implementation adds the ability to correctly identify device reboots caused by firmware upgrades by correlating firmware update success events with reboot detected events, rather than relying solely on potentially incorrect reboot reasons from connect messages.

## Files Modified

### 1. `/src/services/redis_service.py`
**Changes:**
- Added `set_with_expiry()` method - Sets a key with TTL (Time-To-Live)
- Added `delete()` method - Deletes a key from Redis

**Purpose:** Provides Redis operations needed for caching firmware upgrade events with automatic expiration.

### 2. `/src/services/events_service.py`
**Changes:**
- Added `_cache_firmware_update_for_reboot_detection()` method - Caches firmware update success events in Redis
- Modified `process_standard_events()` - Calls the caching method when `shasta.firmware_update_success` event is processed

**Purpose:** Captures firmware update success events and stores them temporarily for correlation with subsequent reboots.

### 3. `/src/services/connection_service.py` **(CRITICAL)**
**Changes:**
- Modified `connect()` method to check for pending firmware upgrades before updating reboot_reason
- Prevents connect message from overwriting firmware upgrade correlation data
- Skips reboot_reason update in both database and Redis cache when firmware upgrade is pending

**Purpose:** Protects firmware upgrade correlation from being overwritten by connect messages, regardless of message arrival order.

### 4. `/src/services/state_service.py`
**Changes:**
- Added imports: `pytz`, `datetime`
- Modified `send_reboot_event()` - Added firmware upgrade correlation logic at the beginning of the method

**Purpose:** Checks for cached firmware upgrade events when a reboot is detected and overrides the reboot reason if a correlation is found within the configured time window.

## Documentation Files Created

### 1. `FIRMWARE_UPGRADE_REBOOT_DETECTION.md`
Comprehensive design document covering:
- Problem statement and current flow
- Proposed solution architecture
- Implementation details with code examples
- Advantages and edge cases
- Testing strategy and monitoring

### 2. `ENVIRONMENT_VARIABLES.md`
Configuration guide covering:
- Environment variable descriptions
- Default values and examples
- Deployment instructions
- Tuning recommendations
- Monitoring log messages

### 3. `IMPLEMENTATION_SUMMARY.md` (this file)
Quick reference for:
- Files modified and changes made
- How the feature works
- Testing and validation steps

## How It Works

### Step 1: Firmware Update Success Event Received
1. Firmware service sends `shasta.firmware_update_success` event to Kafka
2. `events_service.process_standard_events()` processes the event
3. Event is stored in database (existing behavior)
4. **NEW:** Event is cached in Redis with key `firmware_upgrade_pending:<device_serial>`
5. Cache includes: timestamp, previous version, current version
6. Redis key expires after configured TTL (default: 10 minutes)

### Step 2: Connect Message Arrives (Before or After Firmware Success)
1. Device sends connect message after reboot
2. `connection_service.connect()` receives the message
3. **NEW:** Check Redis for `firmware_upgrade_pending:<device_serial>` key
4. If found (firmware upgrade pending):
   - **Skip updating reboot_reason** from connect message
   - Log: "Firmware upgrade pending, skipping reboot_reason update"
   - Proceed with other connection processing
5. If not found:
   - Update reboot_reason from connect message as normal

**Why this matters**: Connect messages can arrive BEFORE the firmware success event (if caps change triggers firmware success) OR AFTER. This protection ensures the firmware upgrade correlation is never overwritten by potentially incorrect connect message data.

### Step 3: Device Reboots
Device undergoes firmware upgrade process and reboots (physical reboot happens)

### Step 4: Reboot Detected in State Message
1. `state_service.send_reboot_event()` is called when uptime reset is detected
2. **NEW:** Check Redis for `firmware_upgrade_pending:<device_serial>` key
3. If found:
   - Calculate time difference between firmware success and current reboot
   - If within configured window (default: 10 minutes):
     - Set reboot reason to configured value (default: "user-initiated")
     - Log the correlation with version details
     - **Delete the Redis key** (consume it - ensures only FIRST reboot uses upgrade reason)
     - Update Redis cache with correct reboot reason
4. If not found or expired:
   - Fall back to existing logic (fetch from Redis/DB)
5. Generate reboot event with determined reason

### Step 5: Subsequent Reboots
1. Next reboot occurs (e.g., power cycle, configuration change)
2. Connect message updates reboot_reason (no firmware upgrade pending)
3. State service detects reboot (no firmware upgrade pending)
4. Uses normal reboot reason from connect message/database

**Result**: First reboot after firmware upgrade = firmware upgrade reason. All subsequent reboots = connect message reason.

## Message Ordering Scenarios

The implementation correctly handles all possible message ordering scenarios:

### Scenario 1: Firmware Success → Connect Message → State Message (Reboot Detection)
```
Timeline:
1. Firmware Update Success event received → Cached in Redis
2. Device reboots (physical reboot)
3. Connect message arrives → Checks Redis, finds firmware_upgrade_pending → SKIPS reboot_reason update
4. State message detects reboot → Finds firmware_upgrade_pending → Uses upgrade reason → Deletes key
5. Next reboot → Connect message updates reboot_reason normally → State uses connect reason

✅ Result: First reboot = upgrade reason, subsequent reboots = connect reason
```

### Scenario 2: Connect Message → Firmware Success → State Message
```
Timeline:
1. Device reboots (physical reboot)
2. Connect message arrives → No firmware_upgrade_pending in Redis → Updates reboot_reason normally
3. Firmware Update Success event received → Cached in Redis (this happens because firmware service listens to connect)
4. State message detects reboot → Finds firmware_upgrade_pending → OVERRIDES with upgrade reason → Deletes key
5. Next reboot → Connect message updates reboot_reason normally → State uses connect reason

✅ Result: First reboot = upgrade reason (overrides connect), subsequent reboots = connect reason
```

### Scenario 3: Connect Message → State Message → Firmware Success (Edge Case)
```
Timeline:
1. Device reboots (physical reboot)
2. Connect message arrives → Updates reboot_reason normally
3. State message detects reboot → No firmware_upgrade_pending → Uses connect reason
4. Firmware Update Success arrives late → Cached in Redis but never used (TTL expires)

⚠️ Result: First reboot = connect reason (firmware success too late)
Note: This is acceptable as it means the firmware success was significantly delayed
```

### Scenario 4: Firmware Success → State Message → Connect Message (Edge Case)
```
Timeline:
1. Firmware Update Success event received → Cached in Redis
2. State message detects reboot → Finds firmware_upgrade_pending → Uses upgrade reason → Deletes key
3. Connect message arrives → No firmware_upgrade_pending → Updates reboot_reason normally

✅ Result: First reboot = upgrade reason, next reboot will use updated connect reason
Note: Subsequent connect updates won't affect the already-processed reboot event
```

### Scenario 5: Multiple Reboots After One Firmware Upgrade
```
Timeline:
1. Firmware Update Success → Cached in Redis
2. First reboot detected → Uses upgrade reason → Deletes key
3. Device reboots again (power cycle, config change, etc.)
4. Connect message for 2nd reboot → No firmware_upgrade_pending → Updates reboot_reason normally
5. State detects 2nd reboot → No firmware_upgrade_pending → Uses connect reason

✅ Result: Only first reboot = upgrade reason, all subsequent = actual reasons
```

## Key Design Decisions

1. **One-Time Consumption**: The `firmware_upgrade_pending` key is deleted after the first reboot detection, ensuring only the immediate post-upgrade reboot is marked as firmware-related.

2. **Connect Message Protection**: The connection service checks for pending firmware upgrades BEFORE updating reboot_reason, preventing overwrites regardless of message order.

3. **Override Capability**: Even if connect message arrives first and updates the reboot_reason, the state service can override it when it detects the reboot (Scenario 2).

4. **TTL Safety Net**: If something goes wrong and the reboot is never detected, the Redis key expires automatically after the configured TTL.

5. **Idempotent Processing**: Multiple connect messages for the same connection event won't cause issues - they'll all skip or all update based on the firmware_upgrade_pending key state.

## Decision Flow Diagrams

### Connect Message Processing Flow
```
Connect Message Received
         |
         v
Check: firmware_upgrade_pending exists?
         |
    ┌────┴────┐
    |         |
   YES       NO
    |         |
    v         v
  SKIP      UPDATE
  reboot    reboot_reason
  _reason   in DB & Redis
  update    
    |         |
    └────┬────┘
         v
   Process other
   connection data
```

### Reboot Detection Flow
```
State Message Detects Reboot
         |
         v
Check: firmware_upgrade_pending exists?
         |
    ┌────┴────┐
    |         |
   YES       NO
    |         |
    v         v
   Check    Fetch reboot_reason
   time     from Redis/DB
   window   
    |         |
    v         |
  Within?     |
    |         |
┌───┴───┐     |
|       |     |
YES    NO     |
|       |     |
v       v     v
Use    Use   Use
upgrade cached/ cached/
reason  DB    DB
|      reason reason
v       |     |
DELETE  |     |
key     |     |
|       |     |
└───┬───┴─────┘
    v
Generate reboot event
with determined reason
```

## Configuration

### Required Environment Variables
```bash
# Default values (can be customized)
FIRMWARE_UPGRADE_REBOOT_WINDOW=600        # 10 minutes
FIRMWARE_UPGRADE_REDIS_TTL=600            # 10 minutes
FIRMWARE_UPGRADE_REBOOT_REASON=user-initiated
```

### Deployment
1. Set environment variables in your deployment configuration
2. Restart the pipeline service
3. No database migrations required
4. No code changes needed beyond what's implemented

## Testing

### Manual Testing Steps

#### 1. Test Firmware Upgrade Correlation
```bash
# 1. Trigger a firmware upgrade on a test device
# 2. Monitor logs for firmware success caching:
grep "Cached firmware upgrade event" logs/main/*.log

# 3. Wait for device to reboot
# 4. Monitor logs for correlation:
grep "Reboot correlated with firmware upgrade" logs/state/*.log

# 5. Verify reboot event has correct reason:
# Check events table or webhook for reboot event with reason="user-initiated"
```

#### 2. Test Fallback Logic (No Firmware Upgrade)
```bash
# 1. Reboot a device WITHOUT firmware upgrade
# 2. Monitor logs:
grep "No firmware upgrade correlation found" logs/state/*.log

# 3. Verify existing reboot reason logic is used
```

#### 3. Test Time Window Expiration
```bash
# 1. Trigger firmware upgrade
# 2. Wait MORE than configured window (e.g., 15 minutes with default 10 min window)
# 3. Reboot the device
# 4. Monitor logs:
grep "outside time window" logs/state/*.log

# 5. Verify fallback logic is used
```

### Validation Queries

#### Check if firmware upgrade events are being cached
```bash
# In Redis CLI
redis-cli
> KEYS firmware_upgrade_pending:*
> GET firmware_upgrade_pending:<device_serial>
> TTL firmware_upgrade_pending:<device_serial>
```

#### Check reboot events in database
```sql
SELECT 
    device_serial, 
    event_type, 
    payload->>'reason' as reboot_reason,
    timestamp 
FROM events 
WHERE event_type = 'pipeline.unit.boot-up' 
ORDER BY timestamp DESC 
LIMIT 10;
```

#### Check firmware success events
```sql
SELECT 
    device_serial,
    event_type,
    payload->>'previous_version' as old_version,
    payload->>'current_version' as new_version,
    timestamp
FROM events
WHERE event_type = 'shasta.firmware_update_success'
ORDER BY timestamp DESC
LIMIT 10;
```

## Monitoring

### Key Log Messages to Monitor

#### Success Cases
```
INFO - Cached firmware upgrade event | Device: <serial> | From: 1.0.0 | To: 2.0.0 | TTL: 600s
INFO - Reboot correlated with firmware upgrade | Device: <serial> | Time delta: 45.23s | From: 1.0.0 | To: 2.0.0 | Reboot reason set to: user-initiated
```

#### Normal Cases (No Correlation)
```
DEBUG - No firmware upgrade correlation found. Fetching reboot reason from Redis/DB
DEBUG - Final reboot reason: power-cycle
```

#### Edge Cases
```
DEBUG - Firmware upgrade event found but outside time window | Device: <serial> | Time delta: 750.00s | Max window: 600s
ERROR - Error processing firmware upgrade correlation: <error details>
```

### Metrics to Track
1. **Correlation Rate**: Number of reboots correlated vs total reboots
2. **Time Delta Distribution**: How long between firmware success and reboot
3. **Cache Hit Rate**: How often firmware upgrade keys are found in Redis
4. **Expiration Rate**: How often keys expire before being used

## Rollback Plan

If issues arise, the feature can be disabled without code changes:

### Option 1: Increase Time Window to Impossible Value
```bash
FIRMWARE_UPGRADE_REBOOT_WINDOW=0  # No correlations will match
```

### Option 2: Disable Redis Caching
The feature gracefully handles missing Redis keys - if keys aren't created or are immediately deleted, the system falls back to existing logic.

## Troubleshooting

### Issue: Reboots not being correlated
**Check:**
1. Firmware update success events are being received and processed
2. Redis keys are being created: `redis-cli KEYS firmware_upgrade_pending:*`
3. Time window configuration is appropriate for your network
4. Device serial numbers match between firmware success and state messages
5. Check if connect messages are clearing the correlation: Look for logs "Firmware upgrade pending, skipping reboot_reason update"

### Issue: Connect message overwriting firmware correlation
**This should NOT happen with the current implementation, but if it does:**
1. Check connection_service.py has the firmware upgrade check before updating reboot_reason
2. Verify `has_pending_firmware_upgrade` variable is being checked correctly
3. Look for log: "Firmware upgrade pending for <serial>. Skipping reboot_reason update from connect message."
4. If log is missing, the protection logic may not be executing

### Issue: All reboots showing as firmware upgrades
**Check:**
1. Verify the firmware_upgrade_pending key is being deleted after first reboot
2. Check logs for: "Reboot correlated with firmware upgrade" - should appear only once per upgrade
3. Redis command: `redis-cli GET firmware_upgrade_pending:<serial>` should return (nil) after first reboot

### Issue: Second reboot after upgrade not using connect reason
**Check:**
1. Verify firmware_upgrade_pending key was deleted after first reboot
2. Connect message for second reboot should update reboot_reason normally (no skip log)
3. Check Redis: `redis-cli HGET <serial>_stats reboot_reason` should show the new reason

### Issue: Too many false positives
**Solution:**
- Reduce `FIRMWARE_UPGRADE_REBOOT_WINDOW` to a smaller value (e.g., 300 seconds)

### Issue: Redis memory growing
**Check:**
1. TTL is set correctly on keys: `redis-cli TTL firmware_upgrade_pending:<serial>`
2. Keys are being consumed (deleted) after correlation
3. Consider reducing `FIRMWARE_UPGRADE_REDIS_TTL` if many upgrades fail to complete

## Performance Impact

- **Redis Operations**: 2 additional Redis operations per firmware upgrade (1 SET with expiry, 1 GET/DELETE)
- **CPU Impact**: Minimal - simple timestamp comparison
- **Memory Impact**: ~200 bytes per pending firmware upgrade in Redis (auto-expires)
- **Database Impact**: None - no additional queries or schema changes

## Future Enhancements

1. **Version Validation**: Compare firmware versions in success event vs connect message
2. **Failure Tracking**: Track firmware upgrade attempts that don't result in reboots
3. **Metrics Dashboard**: Grafana dashboard showing upgrade success rates and timing
4. **Multiple Reboot Handling**: Handle devices that reboot multiple times during upgrade
5. **Scheduled Upgrades**: Pre-load upgrade schedule data for better correlation

## Support

For issues or questions:
1. Check logs for error messages
2. Verify environment variable configuration
3. Test Redis connectivity and key operations
4. Review [FIRMWARE_UPGRADE_REBOOT_DETECTION.md](FIRMWARE_UPGRADE_REBOOT_DETECTION.md) for detailed design
5. Review [ENVIRONMENT_VARIABLES.md](ENVIRONMENT_VARIABLES.md) for configuration guidance
