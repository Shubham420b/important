# Debug Mode: Infra Traffic Aggregation for MAC 885a23508134

## Overview
Modified `BatchDbWriter30Minute.scala` to debug the infra traffic aggregation issue where data for MAC address `885a23508134` was present in Delta Lake (5-minute data) but not being aggregated properly for the 30-minute window.

## Changes Made

### 1. Debug Mode Enabled
- Added debug flags at the start of `startExecution()`:
  - `debugMode = true`
  - `debugDate = "2026-05-11"`
  - `debugHour = "11"`
  - `debugMacAddress = "885a23508134"`

### 2. Time Window Override
- Modified `sourceDeltalakeCondition` to only filter by date and hour (not timestamp range) for debugging
- This ensures all data for hour 11 on 2026-05-11 is loaded

### 3. Limited Delta Lake Reads
- **ONLY reading**:
  - `linkstateStats` (infra link state stats)
  - `interfacesStats` (infra interfaces stats)
- All other delta reads are commented out
- Added debug logging to show:
  - Total count of records loaded
  - Count of records for the specific MAC address
  - `.show()` calls to display the data

### 4. Limited Aggregations
- **ONLY performing**:
  - `infraLinkState` aggregation (via `aggregateInfraTraffic30Minutes`)
  - `infraInterfaces` aggregation (via `aggregateInfraInterfaces30Minutes`)
- All other aggregations are commented out
- Added debug logging in each aggregation to show before/after counts

### 5. Infra Traffic Calculation
- After aggregations complete, the code:
  1. Filters `aggregatedInfraInterfacesDF` for `infra_category === 2` (switches)
  2. Calls `agg.getInfraTraffic(aggregatedInfraLinkStateDF, switchInterfacesDF)`
  3. Logs the count and shows the final traffic data
  4. Filters for the specific MAC address and displays results

### 6. Early Exit
- Code exits with `return` after showing the debug data
- All database writes and remaining logic is skipped

## What to Look For in Output

When you run this code, you should see:

1. **Delta Lake Load**:
   ```
   DEBUG: LinkState Stats loaded, count before filter: <total_count>
   DEBUG: LinkState Stats for MAC 885a23508134: <filtered_count> records
   <data shown>
   
   DEBUG: Interface Stats loaded, count before filter: <total_count>
   DEBUG: Interface Stats for MAC 885a23508134: <filtered_count> records
   <data shown>
   ```

2. **Aggregation Results**:
   ```
   DEBUG: Starting infraLinkState aggregation
   DEBUG: infraLinkStateDeltaResult count: <count>
   <data shown>
   DEBUG: After aggregation count: <count>
   <data shown>
   
   DEBUG: Starting infraInterfaces aggregation
   DEBUG: infraInterfaceDeltaResult count: <count>
   <data shown>
   DEBUG: After aggregation count: <count>
   <data shown>
   ```

3. **Final Infra Traffic**:
   ```
   DEBUG: aggregatedInfraLinkStateDF count: <count>
   DEBUG: aggregatedInfraInterfacesDF count: <count>
   DEBUG: switchInterfacesDF (infra_category=2) count: <count>
   DEBUG: infraTrafficDF count: <count>
   ================================================================
   DEBUG: FINAL INFRA TRAFFIC FOR MAC: 885a23508134
   ================================================================
   DEBUG: Filtered infraTrafficDF for MAC 885a23508134 count: <count>
   <final aggregated traffic data shown>
   ```

## Key Things to Check

1. **Is data being loaded from Delta Lake?**
   - Check if the MAC appears in the initial delta load

2. **Is data surviving the join with infraStateDatabaseDF?**
   - Compare counts before and after the join

3. **Is aggregation working?**
   - Check if data appears after aggregation calls

4. **Is infra_category correct?**
   - For MAC 885a23508134, check if it's category 1 (AP) or 2 (Switch)
   - If it's an AP, it won't appear in switch interfaces!

5. **Is `getInfraTraffic()` combining data correctly?**
   - Check the final output to see if traffic is calculated

## How to Run

Simply execute the BatchDbWriter30Minute job as usual. The debug mode is hard-coded in the file.

## To Disable Debug Mode

Set `debugMode = false` in the code and uncomment all the commented-out sections.

