# Firmware Upgrade Reboot Detection - Design Document

## Problem Statement
The system currently relies on the `reboot_reason` field from connect messages to determine why a device rebooted. However, connect messages may contain incorrect reboot reasons, especially for firmware upgrade scenarios. We need a more reliable method to detect when a reboot is actually caused by a firmware upgrade.

## Current Flow

### Firmware Upgrade Process
1. **Firmware Update Change Event** → Triggered when upgrade is initiated
2. **Device Upgrade Process** → Device downloads and applies firmware
3. **Device Reboot** → Device reboots as part of the upgrade process
4. **Post-Reboot Messages**:
   - Device sends **Capabilities Change Message**
   - Device sends **Connect Message**
5. **Firmware Service Processing**:
   - Listens to Capabilities Change from a different service
   - Listens to Connect Message from this pipeline service
   - Sends **Firmware Update Success** event based on whichever is received first

### Reboot Detection Process (Current)
1. **State Message** with uptime reset is received
2. System detects reboot and generates "Device Reboot Detected" event
3. Reboot reason is fetched from:
   - Redis cache (`<device_serial>_stats` → `reboot_reason`)
   - If not in cache, from database (`Infrastructure` table → `last_reboot_reason`)
4. Reboot reason comes from the most recent **Connect Message**

## Problem
- Connect messages may report incorrect reboot reasons
- A firmware upgrade reboot might be misclassified as "unknown" or other reasons
- No correlation between firmware update success/failure events and reboot detected events
- **Failed firmware upgrades can also cause device reboots** and need to be correctly identified

## Proposed Solution

### Approach: Redis-Based Firmware Update Tracking with Connect Message Protection

#### 1. Track Firmware Update Events (Success AND Failure)
When a `shasta.firmware_update_success` OR `shasta.firmware_update_failure` event is received:
- Check if key `firmware_upgrade_pending:<device_serial>` exists in Redis
- **If key exists**: Update the key and reset `reboot_consumed` to false (handles multiple upgrades)
- **If key doesn't exist**: Create new key
- Key format: `firmware_upgrade_pending:<device_serial>`
- Value: JSON containing:
  - `timestamp`: Event timestamp
  - `event_type`: "success" or "failure" (for logging/debugging only)
  - `reboot_consumed`: Boolean flag (default/reset to: **false**), set to true when first reboot is processed
- Set TTL (Time To Live): **10 minutes** (configurable)

**Why track both success and failure:**
- Failed upgrades often cause device reboots (rollback, error recovery, etc.)
- These reboots should also be identified as firmware-related (same "upgrade" reason)
- Connect message may not distinguish between successful upgrade reboot and failed upgrade reboot
- event_type is stored for logging/debugging purposes, but both use same reboot reason
- Provides complete picture of firmware upgrade impact

**Why use reboot_consumed flag instead of deleting key:**
- Prevents race conditions if multiple state messages arrive
- Key naturally expires via TTL (no explicit delete needed)
- Allows checking if reboot was already processed
- Subsequent reboots after first are handled by checking the flag
- Multiple firmware events can reset the flag (new upgrade cycle)

**Why TTL handles time window automatically:**
- Redis TTL (10 minutes) IS the time window validation
- If key exists, reboot is automatically within the window
- If key expired, reboot is outside the window (fall back to DB/cache)
- No need for explicit timestamp checking - simpler and more reliable

#### 2. Protect Against Connect Message Overwrite
When a **Connect Message** is received (in `connection_service.py`):
1. Check if `firmware_upgrade_pending:<device_serial>` exists in Redis
2. **If key exists AND `reboot_consumed` = false**:
   - Firmware upgrade in progress, first reboot not yet detected
   - **Skip updating reboot_reason** from connect message to database
   - **Skip updating reboot_reason** in Redis cache
   - Log: "Firmware upgrade pending for {device_serial}. Skipping reboot_reason update."
3. **If key doesn't exist OR `reboot_consumed` = true**:
   - No pending upgrade OR first reboot already processed
   - Proceed with normal reboot_reason update from connect message (update DB and cache)

**Why this is critical**: 
- Prevents connect message from overwriting correlation when firmware upgrade is in progress
- Connect messages often have incorrect/generic reboot reasons
- State service will later override with correct "upgrade" reason

#### 3. Enhanced Reboot Detection Logic (State Service)
When **State Service** detects a reboot (uptime reset detected):
1. Check if `firmware_upgrade_pending:<device_serial>` exists in Redis
2. **If key exists AND `reboot_consumed` = false**:
   - Key exists = automatically within time window (TTL enforces this)
   - **Override reboot_reason** to `"upgrade"` or configured firmware upgrade reason
   - Log the correlation with event_type (success/failure), versions
   - **Update the Redis key** to set `reboot_consumed` = true (marks first reboot as processed)
   - Keep the same TTL (let it expire naturally)
3. **If key doesn't exist OR `reboot_consumed` = true**:
   - No pending upgrade OR first reboot already processed OR key expired (outside time window)
   - Use existing logic (fetch reboot_reason from Redis cache → if not found, fetch from database)

**Why use same reason for both success and failure:**
- Both successful and failed firmware upgrades cause device reboots
- Reboot reason should indicate "upgrade" regardless of outcome
- Event type (success/failure) is logged for debugging but doesn't change reboot categorization
- Simplifies filtering - all firmware upgrade reboots have same reason
- Outcome (success/failure) can be determined from firmware events table if needed

**Why use flag-based approach:**
- First reboot after upgrade: `reboot_consumed` = false → Use "upgrade" reason, set flag to true
- Second reboot after upgrade: `reboot_consumed` = true → Use normal reason from connect message
- Third+ reboots: Either flag is true OR key expired (TTL) → Use normal reason
- Prevents issues with key deletion timing and race conditions

## Advantages of This Approach

1. **Reliable Detection**: Uses actual firmware success/failure events instead of potentially incorrect connect message reasons
2. **Complete Coverage**: Handles both successful and failed firmware upgrades
3. **Time-Window Based**: Redis TTL provides automatic time window (10 min) - if key exists, reboot is within window
4. **Non-Intrusive**: Falls back to existing logic if no firmware upgrade is detected
5. **Configurable**: TTL and reboot reasons are configurable via environment variables
6. **Automatic Cleanup**: Redis TTL automatically removes stale entries
7. **Simple Logic**: No explicit timestamp checking needed - TTL handles time validation
2. **Multiple Firmware Events (Sequential Upgrades)**: New firmware event resets reboot_consumed to false, starting new upgrade cycle
3. **Delayed Reboot (Outside Window)**: If device reboots more than 10 min after firmware event, key expires (TTL) and falls back to DB/cache reason
4. **Connect Message Before Firmware Event**: Connect updates DB normally, state service will override later if firmware event arrives
5. **Connect Message After Firmware Event**: Connect message skipped if reboot_consumed = false, preventing overwrite
6. **Multiple Connect Messages**: All connect messages before first reboot are skipped if reboot_consumed = false
7. **Duplicate State Messages**: First sets reboot_consumed = true, subsequent ones skip firmware logic (idempotent)
8. **TTL Expiration**: If key expires before reboot detected, falls back to DB/cache reboot reason (automatic time window enforcement)
9. **Failed Upgrades**: Firmware failure events tracked same as success, using "upgrade" reason for both
10. **Out-of-Order Messages**: TTL and flag checks handle any message ordering
11. **Firmware Event After Connect But Before State**: State service still correlates correctly and overrides connect data
1. **Multiple Reboots**: Only the first reboot after firmware event is correlated (reboot_consumed flag set to true); subsequent reboots check flag and use connect message reason
2. **Delayed Reboot Detection**: TTL ensures events don't persist indefinitely (auto time window)
3. **Missing Firmware Event**: Falls back to existing logic
4. **Out-of-Order Messages**: TTL and flag checks ensure reasonable correlation
5. **Stale Data**: Redis TTL automatically cleans up old entries
6. **Connect Before Firmware Event**: Connect message protection prevents overwriting correlation data
7. **Connect After Firmware Event**: Connect message is ignored when firmware upgrade is pending
8. **Firmware Event After Connect**: Firmware upgrade key is still created and will be used for reboot detection
9. **Failed Upgrades**: Firmware failure events are tracked and correlated just like success events, using same "upgrade" reboot reason
10. **Consistent Categorization**: All firmware upgrade reboots use same reason; event_type stored for debugging

## Critical Timing Analysis: What If Firmware Success Arrives After Connect Message?

This is a critical scenario that needs careful analysis. Let's examine all possible timing sequences:

### Scenario A: Connect → Firmware Success → State Detection ✅ WORKS

**Timeline:**
```
1. Device reboots (physical reboot)
2. Connect message arrives → No firmware_upgrade_pending yet → Updates reboot_reason in DB/Redis to "unknown" (or whatever connect says)
3. Firmware success arrives → Creates firmware_upgrade_pending in Redis
4. State message detects reboot → Finds firmware_upgrade_pending → OVERRIDES with "user-initiated" → Deletes key
```

**Result:** ✅ First reboot correctly marked as firmware upgrade

**Why it works:**
- State service checks Redis for firmware_upgrade_pending FIRST, before using cached/DB reboot_reason
- Even though connect message updated the reboot_reason, state service OVERRIDES it
- The reboot event sent to Kafka will have "user-initiated" (firmware upgrade reason)

### Scenario B: Firmware Success → Connect → State Detection ✅ WORKS

**Timeline:**
```
1. Device reboots (physical reboot)
2. Firmware success arrives → Creates firmware_upgrade_pending in Redis
3. Connect message arrives → Finds firmware_upgrade_pending → SKIPS reboot_reason update
4. State message detects reboot → Finds firmware_upgrade_pending → Uses "user-initiated" → Deletes key
```

**Result:** ✅ First reboot correctly marked as firmware upgrade

**Why it works:**
- Connect message protection prevents overwriting
- State service finds firmware_upgrade_pending and uses upgrade reason

### Scenario C: Connect → State Detection → Firmware Success ⚠️ PROBLEM

**Timeline:**
```
1. Device reboots (physical reboot)
2. Connect message arrives → No firmware_upgrade_pending → Updates reboot_reason to "unknown"
3. State message detects reboot → No firmware_upgrade_pending → Uses "unknown" from connect
4. Firmware success arrives late → Creates firmware_upgrade_pending (but reboot already processed)
```

**Result:** ⚠️ First reboot NOT marked as firmware upgrade (uses connect reason)

**Why it fails:**
- State detection happened before firmware success arrived
- Reboot event already sent with wrong reason
- Firmware_upgrade_pending key created but never used (will expire)

**Likelihood:** 
- ❌ **NOT POSSIBLE IN PRACTICE** - State messages arrive ~60 seconds after connect/reboot
- Firmware success is triggered by connect or caps change and arrives within seconds
- This scenario would require firmware success to be delayed by more than 60 seconds after connect
- This extreme delay is unlikely in normal operations

### Scenario D: State Detection → Firmware Success → Connect ⚠️ PROBLEM  

**Timeline:**
```
1. Device reboots (physical reboot)
2. State message detects reboot immediately → No firmware_upgrade_pending → Uses cached/DB reason
3. Firmware success arrives → Creates firmware_upgrade_pending
4. Connect message arrives → Finds firmware_upgrade_pending → SKIPS reboot_reason update
```

**Result:** ⚠️ First reboot NOT marked as firmware upgrade

**Why it fails:**
- State detection happened before firmware success
- Reboot already processed and event sent

**Likelihood:**
- ❌ **NOT POSSIBLE** - State messages arrive ~60 seconds after reboot, well after connect message
- Connect message is sent immediately upon connection (within seconds of reboot)
- State detection cannot happen before connect message

### Summary of Timing Scenarios

| Scenario | Timeline | Result | Likelihood | Reason |
|----------|----------|--------|------------|---------|
| A | Connect → FW Success → State | ✅ Works | **COMMON** | Normal flow, state arrives ~60s after connect |
| B | FW Success → Connect → State | ✅ Works | **COMMON** | Normal flow, state arrives ~60s after connect |
| C | Connect → State → FW Success | ⚠️ Fails | ❌ **IMPOSSIBLE** | State comes 60s after connect, firmware success is much faster |
| D | State → FW Success → Connect | ⚠️ Fails | ❌ **IMPOSSIBLE** | State cannot arrive before connect message |
