# Venue Health Alarms Documentation

## Overview

The Venue Health Alarm system monitors critical infrastructure health issues across venues and raises alarms when more than 30% of infrastructure devices experience the same problem. This system aggregates infrastructure-level alerts to venue-level alarms, providing a comprehensive view of venue-wide issues.

---

## Alert Information

### venue_alr_1: Infrastructure Connectivity Loss
- **Display Name**: "Cloud has lost connection to more than 30% of the venue infrastructures"
- **Alert Impact**: Major
- **Alert Code**: `venue_alr_1`
- **Infrastructure Code**: `alr_1`
- **Threshold**: ≥30% of venue infrastructure disconnected

### venue_alr_6: AAA Server Not Responding
- **Display Name**: "AAA server not responding"
- **Alert Impact**: Major
- **Alert Code**: `venue_alr_6`
- **Infrastructure Code**: `alr_6`
- **Threshold**: ≥30% of venue infrastructure experiencing AAA failures

### venue_alr_7: AAA Server Slow Response
- **Display Name**: "AAA server slow response"
- **Alert Impact**: Major
- **Alert Code**: `venue_alr_7`
- **Infrastructure Code**: `alr_7`
- **Threshold**: ≥30% of venue infrastructure experiencing slow AAA responses

### venue_alr_8: DNS Server Unreachable
- **Display Name**: "DNS server is unreachable"
- **Alert Impact**: Major
- **Alert Code**: `venue_alr_8`
- **Infrastructure Code**: `alr_8`
- **Threshold**: ≥30% of venue infrastructure unable to reach DNS

---

## Implementation Details

### Location
- **File**: `/src/main/scala/sparkJobs/batch/Batch5Minute.scala`
- **Job**: Batch 5-Minute Data Pipeline
- **Execution Frequency**: Every 5 minutes
- **Processing Function**: `processVenueAlarms()` (lines 957-1092)

### Key Components

#### 1. Data Sources
The alarm system uses multiple data sources:

- **alerts table** (PostgreSQL): Contains active infrastructure-level alerts
  - Filters: `alert_type = 'alarm'` AND `alert_code IN ('alr_1', 'alr_6', 'alr_7', 'alr_8')`
  - Each row represents an infrastructure device with an active issue

- **Infrastructure table** (PostgreSQL): Current infrastructure status
  - Columns: `infra_id`, `venue_id`, `is_real`, `status`
  - Used to determine total infrastructure count per venue

- **Venue table** (PostgreSQL): Venue hierarchy and information
  - Columns: `venue_id`, `org_id`, `name`, `venue_type_id`, `children`
  - Used for distributed venue aggregation and venue names

---

## Detection Logic

### Step 1: Load Infrastructure-Level Alerts
```scala
// Lines 964-969
```

The system loads all active infrastructure-level alerts:
1. Queries `alerts` table for active alarms
2. Filters for alert codes: `alr_1`, `alr_6`, `alr_7`, `alr_8`
3. Joins with Infrastructure table to ensure valid infrastructure
4. Results in dataset of: `venue_id`, `infra_id`, `alert_code`

### Step 2: Count Affected Infrastructure per Venue
```scala
// Lines 971-982
```

Aggregates infrastructure alerts by venue and alert type:
- Groups by: `venue_id`, `alert_code`
- Counts distinct infrastructure IDs with alerts
- Result: Number of affected infrastructure per venue per alert type

**Example**:
```
venue_id | alert_code | alerts_infra_count
---------|------------|-------------------
100      | alr_1      | 15
100      | alr_6      | 8
200      | alr_1      | 22
```

### Step 3: Calculate Total Infrastructure per Venue
```scala
// Lines 984-997
```

Determines total eligible infrastructure count:
1. Gets distinct venues with any alerts
2. Joins with Infrastructure table
3. Filters: `is_real = true` AND `status != 'pending'`
4. Counts distinct infrastructure per venue
5. Result: Total infrastructure count per venue

**Filters Explained**:
- `is_real = true`: Excludes test/demo infrastructure
- `status != 'pending'`: Excludes infrastructure not yet deployed

**Example**:
```
venue_id | total_infra_count
---------|------------------
100      | 50
200      | 80
```

### Step 4: Join and Calculate Percentage
```scala
// Lines 999-1003
```

Combines alert counts with total counts:
- Joins alert counts with total infrastructure counts
- Calculates percentage: `(alerts_infra_count / total_infra_count) * 100`
- Rounds to 2 decimal places

**Example**:
```
venue_id | alert_code | alerts_infra_count | total_infra_count | percentage
---------|------------|-------------------|--------------------|------------
100      | alr_1      | 15                | 50                 | 30.00%
100      | alr_6      | 8                 | 50                 | 16.00%
200      | alr_1      | 22                | 80                 | 27.50%
```

### Step 5: Handle Distributed Venue Hierarchy
```scala
// Lines 1005-1033
```

Aggregates data to parent (site) level for distributed venues:

1. **Identify Site Venues**: Venues with `venue_type_id = 1` (sites)
2. **Get Children**: Explode `children` array to get building/floor venues
3. **Roll Up Data**: For each child venue in alerts:
   - If child of a site → aggregate to site level
   - If standalone venue → keep as-is
4. **Group by Parent**: Sum alert counts and total counts at parent level
5. **Recalculate Percentage**: At aggregated parent level

**Example Hierarchy**:
```
Site 100 (Main Campus)
├── Building 101
│   ├── Floor 102 (15 alerts, 30 total)
│   └── Floor 103 (5 alerts, 20 total)
└── Building 104 (10 alerts, 50 total)

Result:
Site 100: 30 alerts, 100 total → 30.00%
```

### Step 6: Add Organization and Venue Information
```scala
// Lines 1038-1044
```

Enriches data with venue metadata:
- Joins with Venue table to get `org_id` and `venue_name`
- Transforms alert code from infrastructure level to venue level
  - `alr_1` → `venue_alr_1`
  - `alr_6` → `venue_alr_6`
  - `alr_7` → `venue_alr_7`
  - `alr_8` → `venue_alr_8`

### Step 7: Threshold Check and Filtering
```scala
// Lines 1046-1061
```

Determines which alarms to raise:
1. **Threshold Filter**: `percentage >= 30%`
2. **Validation Filter**: Ensures data quality
   - `org_id IS NOT NULL`
   - `venue_id IS NOT NULL`
   - `venue_name IS NOT NULL`
3. **Metadata Creation**: Creates JSON payload with counts

**Metadata Structure**:
```json
{
  "alerts_infra_count": 15,
  "total_infra_count": 50
}
```

---

## Alarm Raising Process

### Function: `raiseAlarms()`
**Location**: Lines 351-453

#### Process:
1. **Check for Existing Alarm**: Queries database for active alarm
   ```sql
   SELECT * FROM alerts 
   WHERE venue_id = ? 
     AND alert_code = ? 
     AND is_active = true
   ```

2. **If Alarm Doesn't Exist** (lines 385-445):
   - Inserts new alarm into `alerts` table
   - Creates affected entities JSON
   - Publishes Kafka event with category "alert"
   - Sets status to "open" and "active"

3. **If Alarm Already Exists** (lines 447-451):
   - **Updates metadata payload** with latest counts
   - **Important**: Does NOT create duplicate alarm
   - Allows tracking of changing impact over time
   ```sql
   UPDATE alerts 
   SET metadata_payload = ?::jsonb 
   WHERE venue_id = ? 
     AND is_active = true 
     AND alert_code = ?
   ```

### Special Behavior: Metadata Updates

Unlike other alarms, venue health alarms **update their metadata** when they already exist:
- Reflects changing numbers of affected infrastructure
- Shows trend (getting better or worse)
- Maintains single alarm per venue per issue type

**Example Timeline**:
```
10:00 - 15/50 devices (30%) → Alarm raised
10:05 - 18/50 devices (36%) → Metadata updated
10:10 - 22/50 devices (44%) → Metadata updated
10:15 - 12/50 devices (24%) → Alarm acknowledged
```

### Affected Entities JSON
```json
[
  {
    "org_id": 1000,
    "venues": [
      {
        "venue_id": 100,
        "venue_name": "Main Campus"
      }
    ]
  }
]
```

### Kafka Event Structure (Alarm Raised)
```json
{
  "id": "",
  "message": {
    "category": "alert",
    "alert_code": "venue_alr_1",
    "data": {
      "system": {},
      "payload": {
        "payload": {
          "org": {
            "id": 1000
          },
          "venue": {
            "id": 100,
            "name": "Main Campus"
          },
          "alarm_id": 5001,
          "status": "active",
          "metadata": {
            "alerts_infra_count": 15,
            "total_infra_count": 50
          }
        },
        "timestamp": 1234567890,
        "alert_type": "n3",
        "impact": "Major",
        "display_name": "Cloud has lost connection to more than 30% of the venue infrastructures"
      }
    }
  }
}
```

---

## Alarm Acknowledgement Process

### Function: `ackAlarms()`
**Location**: Lines 455-533

#### When Alarms Are Acknowledged:
Alarms are automatically acknowledged when:
1. **Percentage drops below 30%** threshold
2. **All infrastructure-level alerts cleared** for that venue/code combination
3. **Venue no longer appears** in the alerts dataset

#### Process:

**Step 1: Identify Alarms to Acknowledge**
```scala
// Lines 1065-1086
```

Two scenarios trigger acknowledgement:

1. **Previously Raised, Now Gone**:
   - Alarm existed before but venue not in current detection results
   - Left anti-join: Active venue alarms NOT IN current detections

2. **Percentage Below Threshold**:
   - Venue still has issues but percentage < 30%
   - Explicitly filtered: `percentage < 30%`

**Step 2: Database Transaction**
```scala
// Lines 460-475
```

Performs atomic transaction:
```sql
WITH update_rows AS (
  UPDATE alerts 
  SET is_active = false, 
      alert_status = 'acknowledge', 
      updated_at = now() 
  WHERE venue_id = ? 
    AND is_active = true 
    AND alert_code = ?
  RETURNING *
)
INSERT INTO closed_alerts
SELECT * FROM update_rows
ON CONFLICT (id) DO UPDATE
SET is_active = excluded.is_active
RETURNING *;
```

**Step 3: Publish Kafka Acknowledgement Event**
```scala
// Lines 477-532
```

Publishes event with:
- Category: `alert_ack`
- Status: `inactive`
- Timestamp of acknowledgement
- Original metadata preserved

### Kafka Event Structure (Alarm Acknowledged)
```json
{
  "id": "",
  "message": {
    "category": "alert_ack",
    "alert_code": "venue_alr_1",
    "data": {
      "system": {},
      "payload": {
        "payload": {
          "org": {
            "id": 1000
          },
          "venue": {
            "id": 100,
            "name": "Main Campus"
          },
          "alarm_id": 5001,
          "status": "inactive",
          "metadata": {
            "alerts_infra_count": 12,
            "total_infra_count": 50
          }
        },
        "timestamp": 1234567900,
        "alert_type": "n3",
        "impact": "Major",
        "display_name": "Cloud has lost connection to more than 30% of the venue infrastructures"
      }
    }
  }
}
```

---

## Timing and Scheduling

### Execution Schedule:
- **Frequency**: Every 5 minutes
- **Function**: `processVenueAlarms()`
- **Trigger**: Part of `Batch5Minute` job
- **Time Boundaries**: Rounded to nearest 5-minute mark
- **Timezone**: **ALL PROCESSING IN UTC** (no venue-specific timezone conversions)

### Processing Windows:
1. **Data Collection**: Reads current snapshot from database
2. **Detection Window**: Analyzes current state (point-in-time)
3. **Comparison**: Compares with previously raised alarms
4. **Action**: Raise new alarms or acknowledge resolved ones

### Time Boundaries Calculation:
```scala
// Lines 97-136
val currentTimestamp: LocalDateTime = LocalDateTime.now(ZoneOffset.UTC)
val upperBound: LocalDateTime = {
  val minute = (minutesInCurrentTimestamp / 5) * 5
  currentTimestamp.withMinute(minute).withSecond(0).withNano(0)
}
val lowerBound: LocalDateTime = upperBound.minusMinutes(5)
```

**Example**:
- Current time: 10:23:47 UTC
- Upper bound: 10:20:00 UTC
- Lower bound: 10:15:00 UTC

### Important: No Timezone Conversions

**Venue health alarms (venue_alr_1, venue_alr_6, venue_alr_7, venue_alr_8) do NOT use venue-specific timezone conversions.**

#### Key Points:
1. **All Processing in UTC**: Time boundaries calculated using `ZoneOffset.UTC`
2. **No Venue Timezone Lookups**: Unlike reboot alarms, venue timezone is not queried
3. **Real-time Monitoring**: Issues detected immediately regardless of local time
4. **Infrastructure Alert Basis**: Aggregates existing infrastructure-level alerts (which are also in UTC)
5. **Database Timestamps**: All `created_at`, `updated_at` timestamps stored in UTC

#### Why No Timezone?
- Infrastructure health issues require immediate detection, not time-of-day based monitoring
- Threshold is percentage-based (30%), not time-based
- Infrastructure-level alerts (`alr_1`, `alr_6`, `alr_7`, `alr_8`) are raised in UTC
- No business hours dependency - monitoring is 24/7
- Aggregation processes current snapshot, not historical time windows

#### Contrast with Reboot Alarms:
Reboot alarms (`alr_14`, `venue_alr_14`) **DO use venue timezone** because:
- Count reboots over "1 day" period (midnight to midnight in venue's local time)
- Acknowledgment logic tied to specific times (midnight for infra, 2-hour boundaries for venue)
- Query structure: `(ts AT TIME ZONE 'UTC') AT TIME ZONE time_zone AS local_time`

**Code Reference for Reboot Alarms (lines 242-273)**:
```scala
val lowerBoundLocal = if (level == "infra") {
  s"date_trunc('day', ('$lowerBoundTimestamp'::timestamp without time zone at time zone 'UTC') at time zone time_zone)"
} else {
  s"date_trunc('hour', (('$lowerBoundTimestamp'::timestamp without time zone at time zone 'UTC') at time zone time_zone)) - ..."
}
```

#### Example: Multiple Venues at Same UTC Moment

**Scenario**: Job runs at 10:20:00 UTC

| Venue | Location | Local Time | UTC Offset | Processed At |
|-------|----------|------------|------------|--------------|
| Venue A | New York | 05:20:00 | UTC-5 | 10:20:00 UTC |
| Venue B | London | 10:20:00 | UTC+0 | 10:20:00 UTC |
| Venue C | Tokyo | 19:20:00 | UTC+9 | 10:20:00 UTC |
| Venue D | Sydney | 21:20:00 | UTC+11 | 10:20:00 UTC |

**All venues**:
- Evaluated at exactly the same UTC moment (10:20:00 UTC)
- Use same time window (10:15:00 - 10:20:00 UTC)
- No adjustment for local time of day
- Alarms raised/acknowledged based on current infrastructure state, not local time

#### Database Queries Do Not Include Timezone

**Venue Health Alarms** (No timezone in queries):
```sql
SELECT * FROM alerts 
WHERE alert_code IN ('alr_1', 'alr_6', 'alr_7', 'alr_8') 
  AND is_active = true
  AND alert_type = 'alarm'
```

**Reboot Alarms** (Timezone in queries):
```sql
SELECT
  (ts AT TIME ZONE 'UTC') AT TIME ZONE time_zone AS local_time,
  *
FROM reboots_5_m
WHERE local_time >= lower_bound_local
  AND local_time < upper_bound_local
```

---

## Database Tables

### Input Tables:

#### 1. **alerts** (PostgreSQL)
Contains infrastructure-level active alerts
- Primary key: `alert_id`
- Key columns: `org_id`, `venue_id`, `infra_id`, `alert_code`, `is_active`, `alert_status`
- Used to count affected infrastructure
- Infrastructure codes: `alr_1`, `alr_6`, `alr_7`, `alr_8`

#### 2. **Infrastructure** (PostgreSQL)
Infrastructure device information
- Key columns: `infra_id`, `venue_id`, `org_id`, `is_real`, `status`, `is_active`, `enabled`
- Used to calculate total infrastructure count
- Filters:
  - `is_active = true`
  - `enabled = true`
  - `is_real = true` (excludes test/demo)
  - `status != 'pending'` (excludes undeployed)

#### 3. **Venue** (PostgreSQL)
Venue information and hierarchy
- Key columns: `venue_id`, `org_id`, `name`, `venue_type_id`, `parent_venue_id`, `children`, `is_active`
- Used for:
  - Venue names
  - Organization IDs
  - Distributed venue aggregation
  - Site-level roll-up

#### 4. **Organization** (PostgreSQL)
Organization information (used in joins)
- Key columns: `org_id`, `org_type_id`, `is_active`
- Filter: `org_type_id != 4` (excludes demo organizations)

### Output Tables:

#### 1. **alerts** (PostgreSQL)
Active venue-level alarms
- Venue codes: `venue_alr_1`, `venue_alr_6`, `venue_alr_7`, `venue_alr_8`
- Status: `open` when active
- Metadata contains infrastructure counts

#### 2. **closed_alerts** (PostgreSQL)
Historical record of acknowledged alarms
- Same schema as `alerts`
- Status: `acknowledge`
- Maintains audit trail

---

## Kafka Integration

### Topic:
- Configuration key: `CLOUD_EVENT_QUEUE_TOPIC`
- Used for both raise and acknowledge events

### Message Categories:
1. **alert**: When alarm is raised
2. **alert_ack**: When alarm is acknowledged

### Event Properties:
- `alert_type`: "n3"
- `impact`: "Major"
- `category`: "alert" or "alert_ack"
- `status`: "active" or "inactive"

---

## Scenarios and Examples

### Scenario 1: venue_alr_1 - Connectivity Loss

#### Situation:
- Venue "Main Campus" (ID: 100) has 50 infrastructure devices
- Network outage affects one building
- 15 devices lose cloud connectivity

#### Infrastructure-Level Alerts:
```
infra_id | venue_id | alert_code | status
---------|----------|------------|-------
1001     | 100      | alr_1      | open
1002     | 100      | alr_1      | open
1003     | 100      | alr_1      | open
...      | ...      | ...        | ...
1015     | 100      | alr_1      | open
```

#### Detection:
1. System counts 15 infrastructure with `alr_1` alerts
2. Total infrastructure count: 50 (real, non-pending)
3. Percentage: 15/50 = 30.00%
4. Threshold met: 30% ≥ 30%

#### Alarm Raised:
- **venue_id**: 100
- **alert_code**: venue_alr_1
- **Display**: "Cloud has lost connection to more than 30% of the venue infrastructures"
- **Metadata**: `{"alerts_infra_count": 15, "total_infra_count": 50}`

#### Resolution:
- Network issue fixed
- Infrastructure devices reconnect
- Infrastructure-level `alr_1` alerts auto-acknowledge
- Affected count drops: 15 → 10 → 5 → 0
- When count reaches 14 or below (28%), venue alarm acknowledged

---

### Scenario 2: venue_alr_6 - AAA Server Failure

#### Situation:
- Venue "Building A" (ID: 200) has 80 APs
- AAA server becomes unresponsive
- 30 APs report AAA failures

#### Detection Process:
1. Infrastructure-level alerts: 30 APs with `alr_6`
2. Total APs in venue: 80
3. Percentage: 30/80 = 37.50%
4. Threshold exceeded: 37.5% > 30%

#### Alarm Raised:
- **alert_code**: venue_alr_6
- **Display**: "AAA server not responding"
- **Metadata**: `{"alerts_infra_count": 30, "total_infra_count": 80}`

#### Progression (Metadata Updates):
```
10:00 - 30/80 (37.5%) → Initial alarm raised
10:05 - 40/80 (50.0%) → Metadata updated (worsening)
10:10 - 50/80 (62.5%) → Metadata updated (still worsening)
10:15 - AAA server restored
10:20 - 20/80 (25.0%) → Alarm acknowledged (below threshold)
```

#### Resolution:
- AAA server fixed and operational
- APs successfully authenticate
- Infrastructure alerts clear
- Venue alarm auto-acknowledged when < 24 APs affected

---

### Scenario 3: venue_alr_7 - AAA Slow Response

#### Situation:
- Venue "Campus Center" (ID: 150) has 60 devices
- AAA server experiencing high load
- 20 devices report slow AAA responses

#### Detection:
1. Infrastructure alerts: 20 devices with `alr_7`
2. Total devices: 60
3. Percentage: 20/60 = 33.33%
4. Threshold met: 33.33% > 30%

#### Alarm Raised:
- **alert_code**: venue_alr_7
- **Display**: "AAA server slow response"
- **Impact**: Major
- **Metadata**: `{"alerts_infra_count": 20, "total_infra_count": 60}`

#### Troubleshooting Actions:
1. Check AAA server load
2. Review authentication queue
3. Scale AAA server resources
4. Optimize authentication policies

#### Resolution:
- AAA server performance improved
- Response times normalize
- Infrastructure alerts clear gradually
- Venue alarm acknowledged when < 18 devices affected (30%)

---

### Scenario 4: venue_alr_8 - DNS Unreachable

#### Situation:
- Venue "Tech Building" (ID: 175) has 100 infrastructure devices
- DNS server network issue
- 35 devices cannot resolve DNS queries

#### Detection:
1. Infrastructure alerts: 35 devices with `alr_8`
2. Total devices: 100
3. Percentage: 35/100 = 35.00%
4. Threshold exceeded: 35% > 30%

#### Alarm Raised:
- **alert_code**: venue_alr_8
- **Display**: "DNS server is unreachable"
- **Metadata**: `{"alerts_infra_count": 35, "total_infra_count": 100}`

#### Impact:
- Devices cannot resolve hostnames
- May affect cloud connectivity
- Can impact client authentication
- Potential service disruption

#### Resolution:
- DNS server connectivity restored
- Devices resume normal DNS operations
- Infrastructure alerts auto-clear
- Venue alarm acknowledged when < 30 devices affected

---

### Scenario 5: Distributed Venue Aggregation

#### Situation:
- Site "Corporate Campus" (ID: 1000) with 3 buildings
  - Building A (ID: 1001): 40 devices, 15 with alr_1
  - Building B (ID: 1002): 30 devices, 8 with alr_1
  - Building C (ID: 1003): 30 devices, 0 with alr_1

#### Individual Building Percentages:
```
Building A: 15/40 = 37.5% ✓ (above threshold)
Building B: 8/30 = 26.7%  ✗ (below threshold)
Building C: 0/30 = 0%     ✗ (below threshold)
```

#### Site-Level Aggregation:
```
Site 1000: (15 + 8 + 0) / (40 + 30 + 30) = 23/100 = 23%
```

#### Result:
- **NO venue alarm raised at site level** (23% < 30%)
- Building A might raise its own alarm if processed individually
- Site-level view shows overall campus health is acceptable
- Provides perspective: localized issue, not campus-wide

#### Benefits of Aggregation:
- Prevents alarm fatigue from per-building alarms
- Focuses attention on truly widespread issues
- Distinguishes localized vs. campus-wide problems

---

### Scenario 6: Multiple Alarm Types Simultaneously

#### Situation:
- Venue "Medical Center" (ID: 250) has 75 devices
- Complex infrastructure issue affecting multiple services:
  - 25 devices: alr_1 (connectivity loss)
  - 20 devices: alr_6 (AAA server issue)
  - 10 devices: alr_8 (DNS issue)

#### Detection Results:
```
alert_code   | affected | total | percentage | alarm?
-------------|----------|-------|------------|--------
venue_alr_1  | 25       | 75    | 33.33%     | YES ✓
venue_alr_6  | 20       | 75    | 26.67%     | NO ✗
venue_alr_8  | 10       | 75    | 13.33%     | NO ✗
```

#### Alarms Raised:
- **Only venue_alr_1** raised (connectivity)
- Other issues present but below threshold
- **Multiple independent alarms possible** for same venue
- Each alarm type evaluated separately

#### Advantage:
- Clear identification of primary issue (connectivity)
- Avoids overwhelming with minor issues
- Focus remediation efforts effectively

---

## Edge Cases and Handling

### 1. Zero Infrastructure in Venue
**Issue**: Venue has no active, real, non-pending infrastructure
**Handling**: 
- Division by zero prevented
- No alarm raised (no infrastructure to monitor)
- Venue filtered out in total count calculation

### 2. All Infrastructure Affected (100%)
**Issue**: Every device in venue has the same issue
**Handling**:
- Percentage = 100%
- Alarm definitely raised (well above 30%)
- Metadata shows full extent: e.g., `{"alerts_infra_count": 50, "total_infra_count": 50}`
- Critical situation for operations team

### 3. Infrastructure Count Changes
**Scenario**: New infrastructure added or removed during alarm lifecycle
**Handling**:
- Total count recalculated every cycle
- Percentage automatically adjusts
- Metadata updates reflect new counts
- Example:
  ```
  Initial: 15/50 = 30% → Alarm raised
  5 devices added: 15/55 = 27.27% → Alarm acknowledged
  (Same number affected, but percentage dropped)
  ```

### 4. Oscillating Threshold
**Scenario**: Infrastructure flapping around 30% threshold
```
10:00 - 31% → Alarm raised
10:05 - 29% → Alarm acknowledged
10:10 - 31% → Alarm raised again
10:15 - 28% → Alarm acknowledged again
```
**Handling**:
- System behavior is correct (follows threshold)
- Indicates unstable infrastructure condition
- Metadata updates track oscillation
- Operations should investigate root cause of flapping

### 5. Missing Venue Information
**Issue**: `org_id`, `venue_id`, or `venue_name` is NULL
**Handling**:
- Alarm NOT raised (lines 1057-1061)
- Filtered out: `col("org_id").isNotNull && col("venue_id").isNotNull && col("venue_name").isNotNull`
- Prevents incomplete alarm records
- Data quality safeguard

### 6. Pending Infrastructure
**Issue**: Infrastructure in "pending" state (not yet deployed)
**Handling**:
- Excluded from total count: `status != 'pending'`
- Cannot have infrastructure-level alerts yet
- Only counts production infrastructure
- Prevents false high percentages during deployment

### 7. Demo/Test Infrastructure
**Issue**: Demo or test devices mixed with production
**Handling**:
- Excluded: `is_real = true`
- Joins exclude: `org_type_id != 4` (demo organizations)
- Production alarms only
- No test noise

### 8. Orphaned Infrastructure-Level Alerts
**Issue**: Infrastructure-level alert exists but infrastructure deleted
**Handling**:
- Inner join with Infrastructure table (line 969)
- Orphaned alerts automatically excluded
- Counts only reflect current valid infrastructure
- Prevents ghost alarms

---

## Performance Considerations

### Optimization Techniques:

#### 1. Efficient Joins
- Inner joins to filter early
- Reduces data volume in subsequent operations
- Infrastructure table join eliminates orphaned records

#### 2. Distinct Operations
- `countDistinct` for infrastructure IDs
- Prevents duplicate counting
- Handles multiple alerts per infrastructure

#### 3. Aggregation Strategy
- Groups early to reduce row count
- Aggregates at venue level before percentage calculation
- Minimizes data shuffling

#### 4. Database Reads
- Single snapshot read per execution
- Point-in-time consistency
- No repeated database queries in loop

#### 5. Conditional Updates
- Only updates metadata when alarm exists (lines 447-451)
- Skips unnecessary database operations
- Reduces write load

### Typical Processing Times:
- **Database snapshot load**: 5-10 seconds
- **Aggregation and calculation**: 2-5 seconds
- **Alarm raise/acknowledge**: 1-2 seconds per alarm
- **Total venue alarms processing**: 10-20 seconds

### Scalability Considerations:
- **Small deployments** (< 100 venues): Sub-second processing
- **Medium deployments** (100-1000 venues): 5-15 seconds
- **Large deployments** (> 1000 venues): 15-30 seconds
- Scales linearly with number of venues and infrastructure

---

## Monitoring and Troubleshooting

### Key Metrics to Monitor:

#### 1. Execution Metrics
- Total execution time per cycle
- Number of venue alarms raised per cycle
- Number of venue alarms acknowledged per cycle
- Processing time for `processVenueAlarms()`

#### 2. Alarm Metrics
- Active venue alarm count by type
- Average time to acknowledgement
- Frequency of metadata updates
- Oscillating alarm count (raised/ack in quick succession)

#### 3. Data Quality Metrics
- Percentage of venues with NULL values (filtered out)
- Orphaned infrastructure-level alerts count
- Infrastructure count per venue distribution

### Troubleshooting Guide:

#### Issue: Alarm not raised when expected
**Check**:
1. Infrastructure-level alerts active? Query alerts table
2. Percentage actually ≥ 30%?
3. Total infrastructure count correct? Check `is_real = true` and `status != 'pending'`
4. Venue information complete? Check for NULL `org_id` or `venue_name`
5. Distributed venue? Check if aggregated to parent

**Debug Query**:
```sql
SELECT 
  v.venue_id,
  v.name,
  COUNT(DISTINCT a.infra_id) as alert_count,
  COUNT(DISTINCT i.infra_id) as total_count,
  ROUND(COUNT(DISTINCT a.infra_id) * 100.0 / COUNT(DISTINCT i.infra_id), 2) as percentage
FROM "Venue" v
LEFT JOIN alerts a ON v.venue_id = a.venue_id 
  AND a.alert_code = 'alr_1' 
  AND a.is_active = true
LEFT JOIN "Infrastructure" i ON v.venue_id = i.venue_id 
  AND i.is_real = true 
  AND i.status != 'pending'
  AND i.is_active = true
WHERE v.venue_id = ?
GROUP BY v.venue_id, v.name;
```

#### Issue: Alarm not acknowledging
**Check**:
1. Infrastructure-level alerts actually cleared?
2. Percentage dropped below 30%?
3. Database transaction successful?
4. Kafka acknowledgement event published?

**Debug Query**:
```sql
-- Check remaining infrastructure-level alerts
SELECT COUNT(*) 
FROM alerts 
WHERE venue_id = ? 
  AND alert_code = 'alr_1' 
  AND is_active = true;

-- Check venue-level alarm status
SELECT * 
FROM alerts 
WHERE venue_id = ? 
  AND alert_code = 'venue_alr_1' 
  AND is_active = true;
```

#### Issue: Metadata not updating
**Check**:
1. Is alarm already active? (Update logic only runs if alarm exists)
2. Is percentage still ≥ 30%?
3. Database update query executing?
4. Check line 447-451 logic

#### Issue: Wrong infrastructure count
**Check**:
1. Infrastructure table filters:
   - `is_real = true`
   - `status != 'pending'`
   - `is_active = true`
   - `enabled = true`
2. Organization filter: `org_type_id != 4`
3. Recent infrastructure additions/deletions

#### Issue: Distributed venue not aggregating correctly
**Check**:
1. Parent venue `venue_type_id = 1` (site)?
2. Children array populated correctly?
3. Child venue IDs in alerts dataset?
4. Join logic working (lines 1005-1033)

---

## Configuration

### Required Application Configuration:

```scala
appConfig.DATABASE_URL               // PostgreSQL connection URL
appConfig.DATABASE_USER              // Database username
appConfig.DATABASE_PASSWORD          // Database password
appConfig.CLOUD_EVENT_QUEUE_TOPIC    // Kafka topic for events
appConfig.DEPLOYMENT_ENV             // Environment (dev/test/staging/prod)
appConfig.WINDOW_TIME_5M             // 5-minute window definition
```

### Database Permissions Required:
- **SELECT**: `alerts`, `Infrastructure`, `Venue`, `Organization`
- **INSERT**: `alerts`, `closed_alerts`
- **UPDATE**: `alerts`

### Kafka Permissions:
- **WRITE**: `CLOUD_EVENT_QUEUE_TOPIC`

---

## Dependencies

### External Libraries:
- Apache Spark (SQL, DataFrame API)
- PostgreSQL JDBC Driver
- Kafka Client Library

### Internal Dependencies:
- `Service.DatabaseService`: Database read/write operations
- `Service.KafkaService`: Kafka message publishing
- `utilsManager.CustomUtils`: Alert code mappings
- `configManager.AppConfig`: Configuration management

### Database Schema Dependencies:
- `alerts` table with columns: `alert_id`, `org_id`, `venue_id`, `infra_id`, `alert_code`, `alert_type`, `alert_status`, `is_active`, `metadata_payload`, `affected_entities`, `alert_impact`, `display_name`
- `closed_alerts` table (same schema as alerts)
- `Infrastructure` table
- `Venue` table
- `Organization` table

---

## Comparison: Infrastructure vs. Venue Alarms

### Infrastructure-Level Alerts (`alr_X`)
- **Scope**: Single infrastructure device
- **Raised by**: Individual device reporting issue
- **Example**: AP-1001 cannot reach AAA server
- **Table**: `alerts` with `infra_id`
- **Granularity**: Per-device
- **Volume**: Potentially hundreds per venue

### Venue-Level Alarms (`venue_alr_X`)
- **Scope**: Entire venue
- **Raised by**: Aggregation system (this implementation)
- **Example**: 30% of venue infrastructure experiencing AAA issues
- **Table**: `alerts` without `infra_id` (NULL)
- **Granularity**: Per-venue
- **Volume**: One per venue per issue type maximum

### Relationship:
```
Infrastructure Alerts (Many) → Aggregated → Venue Alarm (One)

Example:
AP-1001: alr_6 ─┐
AP-1002: alr_6 ─┤
AP-1003: alr_6 ─┼─→ Venue 100: venue_alr_6
     ...       ─┤    (15/50 = 30% threshold met)
AP-1015: alr_6 ─┘
```

---

## Maintenance Notes

### Regular Maintenance Tasks:

#### Weekly:
- Review closed_alerts table growth
- Check for oscillating alarms (raise/ack cycles)
- Validate infrastructure count accuracy

#### Monthly:
- Analyze alarm patterns by venue
- Review threshold appropriateness (30%)
- Check metadata update frequency
- Validate distributed venue aggregation

#### Quarterly:
- Performance tuning based on scale
- Review database query efficiency
- Validate alert code mappings
- Audit alarm lifecycle completeness

### Schema Changes:
If modifying alarm schema, update:
1. Venue alarm query (lines 957-1092)
2. Infrastructure alarm join (line 969)
3. Metadata payload structure (lines 1049-1055)
4. Raise alarms logic (lines 351-453)
5. Acknowledge alarms logic (lines 455-533)

---

## Future Enhancements

### Potential Improvements:

#### 1. Configurable Threshold
- Make 30% threshold configurable per venue or organization
- Different thresholds for different alarm types
- Dynamic threshold based on historical patterns

#### 2. Severity Escalation
- Start as "Major" at 30%
- Escalate to "Critical" at 50%
- Escalate to "Emergency" at 75%
- Update impact value in metadata updates

#### 3. Trend Analysis
- Track rate of change (improving vs. worsening)
- Include trend in metadata: `{"trend": "worsening", "rate": "+5% per 5min"}`
- Predictive alerting: "Projected to reach 50% in 15 minutes"

#### 4. Correlated Alarm Detection
- Detect when multiple alarm types occur together
- Example: alr_1 + alr_6 + alr_8 = Network infrastructure issue
- Suggest root cause based on patterns

#### 5. Time-Based Thresholds
- Different thresholds for business hours vs. off-hours
- Lower threshold during critical business times
- Higher threshold during maintenance windows

#### 6. Historical Context
- Include duration in metadata: "Active for 45 minutes"
- Track previous occurrences
- Add recurrence frequency to metadata

#### 7. Automated Remediation Suggestions
- Based on alarm type, suggest actions
- Include troubleshooting steps in metadata
- Link to runbooks or documentation

#### 8. Integration with Incident Management
- Automatic ticket creation for Critical alarms
- Update tickets with metadata changes
- Close tickets when acknowledged

---

## Best Practices

### For Operations Teams:

#### 1. Understanding Thresholds
- 30% is significant but not catastrophic
- Focus remediation on Critical (if implemented)
- Prioritize based on venue importance

#### 2. Investigating Alarms
- Start with metadata: Check counts and percentage
- Review infrastructure-level alerts for details
- Check if issue is localized (one building) or widespread
- Correlate with other alarms at same time

#### 3. Preventing False Acknowledgements
- Don't manually acknowledge unless issue confirmed resolved
- Let auto-acknowledgement handle normal resolution
- Manual acknowledgement for maintenance/known issues

#### 4. Using Metadata Updates
- Track trend: Is it getting better or worse?
- Metadata updates every 5 minutes provide trend
- Example: 30% → 35% → 40% = Worsening (escalate)
- Example: 40% → 35% → 30% → 25% = Improving (continue monitoring)

### For Development Teams:

#### 1. Testing Changes
- Test with various infrastructure counts
- Test distributed venue scenarios
- Test threshold boundary conditions (exactly 30%)
- Validate metadata update logic

#### 2. Code Modifications
- Preserve aggregation logic carefully
- Maintain distributed venue handling
- Keep metadata structure consistent
- Update all three documents after changes

#### 3. Performance Optimization
- Monitor query execution times
- Optimize joins for scale
- Consider caching for large deployments
- Index database appropriately

---

## Glossary

| Term | Definition |
|------|------------|
| **venue_alr_X** | Venue-level alarm codes (X = 1, 6, 7, 8) |
| **alr_X** | Infrastructure-level alert codes |
| **Infrastructure** | Physical or virtual network devices (APs, switches) |
| **Real Infrastructure** | Production devices (`is_real = true`) |
| **Pending Status** | Infrastructure not yet fully deployed |
| **Distributed Venue** | Venue hierarchy with parent-child relationships |
| **Site Venue** | Parent venue in hierarchy (`venue_type_id = 1`) |
| **Threshold** | 30% - minimum percentage to raise alarm |
| **Metadata Payload** | JSON containing alarm details and counts |
| **Affected Entities** | JSON describing impacted organizations and venues |
| **Aggregation** | Process of combining infrastructure alerts to venue level |
| **Roll-up** | Combining child venue data to parent site level |

---

## Contact and Support

For questions or issues with Venue Health Alarms:
- **Code**: `/src/main/scala/sparkJobs/batch/Batch5Minute.scala`
- **Function**: `processVenueAlarms()` (lines 957-1092)
- **Configuration**: `/src/main/scala/utilsManager/CustomUtils.scala` (lines 14-34)
- **Database**: `alerts`, `closed_alerts`, `Infrastructure`, `Venue`
- **Kafka Topic**: `CLOUD_EVENT_QUEUE_TOPIC`

---

**Document Version**: 1.0  
**Last Updated**: 2026-05-13  
**Author**: Based on implementation in spark_codepush repository  
**Related Systems**: Infrastructure Monitoring, Venue Management, Alert Notification

