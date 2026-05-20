# DEBUG MODE CONFIGURATION - Infra Traffic Aggregation Issue

## Overview
The pipeline has been configured in DEBUG mode to investigate the infra traffic aggregation issue for MAC address `885a23508134` (date: 2026-05-11, hour: 11).

## Files Modified

### 1. Main.scala
**Location**: `src/main/scala/app/Main.scala`

**Changes**:
- Added clear DEBUG MODE header indicating investigation purpose
- No functional changes needed - already properly configured to run batch mode

**What Runs**:
- ✅ Container initialization
- ✅ Batch pipeline execution
- ❌ Streaming pipelines (ap-clients, switch-clients) - not applicable

### 2. BatchPipelineApp.scala
**Location**: `src/main/scala/app/BatchPipelineApp.scala`

**Changes**:
- Added DEBUG MODE header with clear documentation
- **Hardcoded job scheduling**:
  - `is5MinuteAggRequired = false` (disabled)
  - `is15MinuteAggRequired = false` (disabled)
  - `is30MinuteAggRequired = true` (force enabled)
- **30-Minute Job**: Uncommented and enabled ONLY BatchDbWriter30Minute
- **Commented out**:
  - 5-minute Kafka source job
  - 5-minute Delta writer job
  - 15-minute jobs (all)
  - 30-minute Delta writer job

**What Runs**:
- ✅ 30-minute BatchDbWriter (with debug logging for MAC 885a23508134)
- ❌ All other jobs disabled

### 3. BatchDbWriter30Minute.scala
**Location**: `src/main/scala/jobs/batch/BatchDbWriter30Minute.scala`

**Previous Changes** (already applied):
- Debug mode enabled with hardcoded date/hour/MAC filter
- Only reads linkstate and interfaces stats from Delta Lake
- Only performs linkstate and interfaces aggregations
- Calculates and displays infra traffic for MAC 885a23508134
- Early exit after showing debug data (returns before DB writes)

## What Gets Executed

When you run the pipeline now, this is the complete flow:

```
Main.scala
  └─> BatchPipelineApp.run()
        └─> 30-Minute Job ONLY
              └─> BatchDbWriter30Minute.startExecution()
                    ├─> Load linkstate stats from Delta Lake (2026-05-11, hour 11)
                    ├─> Load interfaces stats from Delta Lake (2026-05-11, hour 11)
                    ├─> Filter for MAC: 885a23508134
                    ├─> Perform aggregations
                    ├─> Calculate infra traffic
                    ├─> Show debug output with .show()
                    └─> Exit (no DB writes)
```

## Expected Output

You will see debug logs showing:

1. **Delta Lake Load**:
   - Total records loaded from linkstate stats
   - Records filtered for MAC 885a23508134
   - Total records loaded from interfaces stats
   - Records filtered for MAC 885a23508134

2. **Aggregation Process**:
   - Record counts before aggregation
   - Record counts after aggregation
   - Data shown via `.show()` for the specific MAC

3. **Final Traffic Calculation**:
   - Switch interfaces filtered (infra_category=2)
   - Infra traffic calculated and displayed
   - Shows if data exists for MAC 885a23508134 or not

## How to Restore Normal Operation

To restore normal pipeline operation:

### BatchPipelineApp.scala:
```scala
// Change from:
val is5MinuteAggRequired: Boolean = false
val is15MinuteAggRequired: Boolean = false  
val is30MinuteAggRequired: Boolean = true

// Back to:
val is5MinuteAggRequired: Boolean = shouldRun(jobSubmittedAt, 5)
val is15MinuteAggRequired: Boolean = shouldRun(jobSubmittedAt, 15)
val is30MinuteAggRequired: Boolean = shouldRun(jobSubmittedAt, 30)
```

Uncomment the jobs you want to run (5-min, 15-min, 30-min Delta writer, etc.)

### BatchDbWriter30Minute.scala:
Set `debugMode = false` and restore the normal delta reads and aggregations.

## Compilation Status

✅ **All files compile successfully**
- 0 errors
- Only minor warnings (unused imports, code style)
- Ready to run

## Next Steps

1. Run the pipeline
2. Check logs for the debug output
3. Look for the MAC address 885a23508134 in the results
4. Identify at which stage the data is lost or filtered out
5. Check if infra_category is correct for this device

