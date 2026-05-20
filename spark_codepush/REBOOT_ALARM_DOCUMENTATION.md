# Reboot Alarm Documentation

## ⚠️ **IMPORTANT: Understanding Alarm Timing** ⚠️

**Key Behavioral Distinction:**

The reboot alarm system has **TWO DIFFERENT** behaviors for alarm operations:

1. **NEW Alarms (INSERT)**: 
   - ✅ Raised **IMMEDIATELY** when threshold is crossed
   - ✅ No timing restriction - happens at any time during the day
   - ✅ Enables **real-time alerting** (e.g., 2:35 PM if threshold crossed at 2:30 PM)
   - ✅ Example: 4 reboots detected at 2:30 PM → Alarm inserted at 2:35 PM ✓

2. **EXISTING Alarms (UPDATE)**:
   - ⏰ Updated only at **scheduled times** (midnight for infra, even hours for venue)
   - ⏰ Uses `shouldExecute` timing check
   - ⏰ Prevents database spam (updating every 5 minutes)
   - ⏰ Refreshes metadata/counts at daily/bi-hourly intervals

**Why This Matters:**
- The alarm **does NOT wait for midnight** to notify operations teams
- First detection triggers immediate insert
- Subsequent checks update existing alarm only at scheduled times
- This design balances real-time alerting with database efficiency

---

## Overview

The Reboot Alarm system monitors excessive infrastructure reboots and raises alarms when devices reboot more frequently than expected. This system operates at two levels:

1. **Infrastructure-Level Alarms (`alr_14`)**: Detects when a single infrastructure device reboots more than 3 times in a day
2. **Venue-Level Alarms (`venue_alr_14`)**: Detects when venue infrastructure experiences more than 10 total reboots in a 2-hour period

The system helps identify infrastructure stability issues, hardware failures, power problems, and configuration issues that cause frequent restarts.

---

## Alert Information

### alr_14: Infrastructure Reboot
- **Display Name**: "Infrastructure Reboot"
- **Alert Code**: `alr_14`
- **Alert Impact**: Critical
- **Level**: Infrastructure (per device)
- **Threshold**: > 3 reboots in 24 hours
- **Detection Window**: Daily (midnight to midnight in venue timezone)
- **Acknowledgement Window**: 7 days after alarm raised

### venue_alr_14: Venue Infrastructure Excessive Reboots
- **Display Name**: "Cloud has more than 10 reboots for venue infrastructure"
- **Alert Code**: `venue_alr_14`
- **Alert Impact**: Critical
- **Level**: Venue (aggregate)
- **Threshold**: > 10 reboots in 2 hours
- **Detection Window**: 2-hour periods (in venue timezone)
- **Acknowledgement Window**: 24 hours after alarm raised

---

## Implementation Details

### Location
- **File**: `/src/main/scala/sparkJobs/batch/Batch5Minute.scala`
- **Job**: Batch 5-Minute Data Pipeline
- **Execution Frequency**: Every 5 minutes
- **Processing Function**: `processRebootEvents()` (lines 1094-1231)

### Key Components

#### 1. Data Sources

**Reboot Data** (`reboots_5_m` table - PostgreSQL):
- Contains aggregated reboot counts per infrastructure device
- Columns: `org_id`, `venue_id`, `site_id`, `infra_id`, `device_serial`, `infra_name`, `infra_category`, `time_zone`, `ts`
- Reboot type columns:
  - `total_reboots`: Total count of all reboots
  - `factory_reboots`: Factory reset reboots
  - `admin_reboots`: Administrator-initiated reboots
  - `upgrade_reboots`: Firmware upgrade reboots
  - `transfer_reboots`: Configuration transfer reboots
  - `certupdate_reboots`: Certificate update reboots
  - `fixedconfig_reboots`: Fixed configuration reboots

**Venue Table** (PostgreSQL):
- Venue information including timezone
- Columns: `venue_id`, `name`, `time_zone`, `state`
- Used for timezone conversion and venue state validation

**Infrastructure Table** (PostgreSQL):
- Infrastructure device information
- Used to validate active devices

---

## Timezone Handling

### Critical: Venue-Specific Timezone Conversion

Unlike venue health alarms (venue_alr_1, venue_alr_6, venue_alr_7, venue_alr_8), **reboot alarms use venue-specific timezone conversions**.

#### Why Timezone Matters for Reboot Alarms:

1. **Daily Counting Window**: Infrastructure-level alarms count reboots from midnight to midnight in the venue's local time
2. **Business Hours Alignment**: Acknowledgement logic tied to specific times (midnight for infra, 2-hour boundaries for venue)
3. **Accurate Period Definition**: "1 day" and "2 hours" are defined in the venue's local timezone, not UTC

#### Timezone Query Structure:

```sql
-- Convert UTC timestamp to venue's local time
(ts AT TIME ZONE 'UTC') AT TIME ZONE time_zone AS local_time

-- Example: Venue in New York (America/New_York timezone)
-- UTC: 2024-01-15 05:00:00
-- Local: 2024-01-15 00:00:00 (midnight in New York)
```

#### Infrastructure-Level Time Boundaries (lines 243-244):
```scala
// For infra level: Start of day in venue timezone
val lowerBoundLocal = 
  "date_trunc('day', ('$lowerBoundTimestamp'::timestamp without time zone at time zone 'UTC') at time zone time_zone)"

// Result: midnight in venue's local timezone
```

#### Venue-Level Time Boundaries (lines 246-248):
```scala
// For venue level: Start of 2-hour period in venue timezone
val lowerBoundLocal = 
  """date_trunc('hour', (('$lowerBoundTimestamp'::timestamp without time zone at time zone 'UTC') at time zone time_zone)) 
     - (EXTRACT(hour FROM (('$lowerBoundTimestamp'::timestamp without time zone at time zone 'UTC') at time zone time_zone))::int % 2) 
     * interval '1 hour'"""

// Result: Start of 2-hour period (00:00, 02:00, 04:00, etc.) in venue timezone
```

### Example: Multiple Venues at Same UTC Moment

**Scenario**: Job runs at 05:00:00 UTC

| Venue | Location | Timezone | Local Time | Day Start (Local) | Reboots Counted From |
|-------|----------|----------|------------|-------------------|---------------------|
| Venue A | New York | America/New_York (UTC-5) | 00:00:00 | 00:00 (now) | 00:00 - 00:05 (5 min) |
| Venue B | London | Europe/London (UTC+0) | 05:00:00 | 00:00 (5h ago) | 00:00 - 05:00 (5 hours) |
| Venue C | Tokyo | Asia/Tokyo (UTC+9) | 14:00:00 | 00:00 (14h ago) | 00:00 - 14:00 (14 hours) |
| Venue D | Sydney | Australia/Sydney (UTC+11) | 16:00:00 | 00:00 (16h ago) | 00:00 - 16:00 (16 hours) |

**Key Insight**:
- Each venue's "day" starts at its own local midnight
- Reboots counted from each venue's respective local midnight
- Venues processed at the same UTC moment but with different time windows
- New York venue just started its day, Tokyo venue halfway through its day

---

## Detection Logic

### Infrastructure-Level Alarms (alr_14)

#### Step 1: Query Reboot Counts (lines 1125-1151)

```scala
// Lines 242-273: Build query with timezone conversion
val query = s"""
  (SELECT *
  FROM (
    SELECT
      (ts AT TIME ZONE 'UTC') AT TIME ZONE time_zone AS local_time,
      ('$upperBoundTimestamp'::timestamp without time zone at time zone 'UTC') at time zone time_zone AS upper_bound_local,
      date_trunc('day', ('$lowerBoundTimestamp'::timestamp without time zone at time zone 'UTC') at time zone time_zone) AS lower_bound_local,
      *
    FROM reboots_5_m
  ) AS temp
  WHERE local_time >= lower_bound_local
    AND local_time < upper_bound_local) as rebootCounts
"""
```

**Process**:
1. Reads from `reboots_5_m` table
2. Converts UTC timestamps to venue timezone
3. Filters for reboots within current day (local timezone)
4. Groups by: `org_id`, `venue_id`, `infra_id`, `device_serial`

#### Step 2: Aggregate Reboot Counts (lines 1126-1151)

**Aggregation**:
```scala
.groupBy("org_id", "venue_id", "infra_id", "device_serial")
.agg(
  sum(
    col("total_reboots") - 
    col("factory_reboots") - 
    col("admin_reboots") - 
    col("upgrade_reboots") - 
    col("transfer_reboots") - 
    col("certupdate_reboots") - 
    col("fixedconfig_reboots")
  ).alias("total_reboots"),
  last(col("upper_bound_local")).alias("upper_bound_local"),
  last(col("lower_bound_local")).alias("lower_bound_local"),
  last(col("infra_name")).alias("infra_name"),
  last(col("infra_category")).alias("infra_category")
)
```

**Excluded Reboot Types**:
- Factory reboots (legitimate reset)
- Admin reboots (intentional by administrator)
- Upgrade reboots (firmware updates)
- Transfer reboots (configuration transfers)
- Certificate update reboots (SSL/TLS cert updates)
- Fixed config reboots (configuration corrections)

**Counted Reboot Types** (unexpected/problematic):
- Power failures
- Crashes
- Hardware errors
- Watchdog timeouts
- Kernel panics
- Other unplanned reboots

#### Step 3: Calculate Acknowledgement Time (lines 1134-1144)

**For Infrastructure Level**:
```scala
.withColumn("ack_time", expr("lower_bound_local + interval 1 day"))
.withColumn("duration", lit("7 days"))
```

**Logic**:
- `ack_time`: Next midnight after alarm raised (lower_bound_local + 1 day)
- `duration`: Alarm remains active for 7 days
- **Acknowledgement condition**: Device must have ≤ 1 reboot for entire day

#### Step 4: Create Metadata Payload (lines 1136-1147)

```scala
.withColumn(
  "metadata_payload",
  to_json(
    struct(
      col("infra_id"),
      col("infra_name"),
      col("infra_category"),
      col("ack_time"),
      col("duration")
    )
  )
)
```

**Metadata Structure**:
```json
{
  "infra_id": 12345,
  "infra_name": "AP-Floor1-01",
  "infra_category": "access_point",
  "ack_time": "2024-01-16T00:00:00",
  "duration": "7 days"
}
```

#### Step 5: Venue State Validation (lines 1153-1163)

```scala
infraRebootCountsDF = infraRebootCountsDF
  .join(venueDBSnapshot, ...)
  .select(..., venueDBSnapshot("state"))

val infraRebootsAboveThreshold = infraRebootCountsDF
  .where(col("total_reboots") > 3 && col("state") === 4)
```

**Filters**:
- `total_reboots > 3`: More than 3 unexpected reboots in 24 hours
- `state === 4`: Venue must be in active/production state

---

### Venue-Level Alarms (venue_alr_14)

**Note**: Venue-level reboot alarms are currently **commented out** in the codebase (lines 1177-1230) but the logic is preserved for documentation.

#### Step 1: Query Reboot Counts

Similar to infrastructure level but:
- Uses 2-hour time windows instead of daily
- Groups by site_id (parent venue)

```scala
val lowerBoundLocal = 
  """date_trunc('hour', (('$lowerBoundTimestamp'::timestamp without time zone at time zone 'UTC') at time zone time_zone)) 
     - (EXTRACT(hour FROM (('$lowerBoundTimestamp'::timestamp without time zone at time zone 'UTC') at time zone time_zone))::int % 2) 
     * interval '1 hour'"""
```

**Time Windows**: 00:00-02:00, 02:00-04:00, 04:00-06:00, ... (in venue timezone)

#### Step 2: Aggregate to Site Level (lines 1179-1185)

```scala
.groupBy("org_id", "site_id")
.agg(
  sum(
    col("total_reboots") - 
    col("factory_reboots") - 
    col("admin_reboots") - 
    col("upgrade_reboots") - 
    col("transfer_reboots") - 
    col("certupdate_reboots") - 
    col("fixedconfig_reboots")
  ).alias("total_reboots"),
  last(col("upper_bound_local")).alias("upper_bound_local"),
  last(col("lower_bound_local")).alias("lower_bound_local"),
  last(col("site_venue_name")).alias("venue_name")
)
```

#### Step 3: Calculate Acknowledgement Time (lines 1189-1190)

```scala
.withColumn("ack_time", expr("lower_bound_local + interval 2 hours"))
.withColumn("duration", lit("24 hours"))
```

**Logic**:
- `ack_time`: End of current 2-hour window
- `duration`: Alarm remains active for 24 hours
- **Acknowledgement condition**: ≤ 1 reboot in 2-hour window AND at even hour boundary (00:00, 02:00, 04:00, etc.)

#### Step 4: Threshold Check (lines 1215-1217)

```scala
val venueRebootsAboveThreshold = venueRebootCountsDF
  .where(col("total_reboots") > 10 && col("state") === 4)
```

**Threshold**: > 10 total reboots across all venue infrastructure in 2-hour period

---

## Alarm Raising Process

### ⚠️ **CRITICAL: Understanding Alarm Timing Behavior** ⚠️

The reboot alarm system has **TWO DIFFERENT** behaviors for alarm operations:

1. **NEW Alarms (INSERT)**: 
   - ✅ Raised **IMMEDIATELY** when threshold is crossed
   - ✅ No timing restriction - happens at any time during the day
   - ✅ Enables **real-time alerting** (e.g., 2:35 PM if threshold crossed at 2:30 PM)
   - ✅ Example: 4 reboots detected at 2:30 PM → Alarm inserted at 2:35 PM ✓

2. **EXISTING Alarms (UPDATE)**:
   - ⏰ Updated only at **scheduled times** (midnight for infra, even hours for venue)
   - ⏰ Uses `shouldExecute` timing check
   - ⏰ Prevents database spam (updating every 5 minutes)
   - ⏰ Refreshes metadata/counts at daily/bi-hourly intervals

**Why This Matters:**
- The alarm **does NOT wait for midnight** to notify operations teams
- First detection triggers immediate insert
- Subsequent checks update existing alarm only at scheduled times
- This design balances real-time alerting with database efficiency

---

### Function: `raiseRebootAlarm()`
**Location**: Lines 535-689

#### Process:

**Step 1: Extract Row Data** (lines 536-569)
```scala
val venueId = if (level == "infra") row.getAs[Long]("venue_id") else row.getAs[Integer]("venue_id")
val infraId = if (level == "infra") row.getAs[Integer]("infra_id") else 0
val alertCode = row.getAs[String]("alert_code")  // "alr_14" or "venue_alr_14"
val metadataPayload = row.getAs[String]("metadata_payload")
val upperBoundLocal = row.getAs[java.sql.Timestamp]("upper_bound_local")
```

**Step 2: Determine Execution Timing** (lines 561-568)

```scala
val shouldExecute = level match {
  case "infra" =>
    // Execute only at midnight (00:00:00) in venue timezone
    upperBoundLocalDT.toLocalTime.equals(java.time.LocalTime.MIDNIGHT)
  case "venue" =>
    // Execute at even hour boundaries (00:00, 02:00, 04:00, ...)
    upperBoundLocalDT.getMinute == 0 && 
    upperBoundLocalDT.getSecond == 0 &&
    upperBoundLocalDT.getHour % 2 == 0
  case _ => false
}
```

**IMPORTANT**: The `shouldExecute` flag is used for:
- **UPDATE operations** on existing alarms (prevents update spam)
- **NOT used for INSERT operations** (new alarms raised immediately)
- Infrastructure updates: only at midnight (00:00:00) in venue timezone
- Venue updates: only at even hour boundaries (00:00, 02:00, 04:00, ...)
- Aligns with acknowledgement logic timing

**Step 3: Check for Existing Alarm** (lines 594-596)

```scala
val checkDbQuery = s"""
  (select * from $tableName 
   where $entityCondition 
     and alert_code = '$alertCode' 
     and is_active = true) as temp
"""
val existsDF = DatabaseService.readDataFromDatabase(sparkClient, checkDbQuery)
```

**Entity Conditions**:
- Infrastructure level: `infra_id = <id>`
- Venue level: `venue_id = <id>`

**This check determines the behavior:**
- **If NOT EXISTS** → INSERT new alarm **IMMEDIATELY** (no timing check)
- **If EXISTS** → UPDATE only if `shouldExecute` is true (timing restriction)

**Step 4: Insert New Alarm - IMMEDIATE (if not exists)** (lines 598-607)

```scala
if (existsDF.isEmpty) {
  // ✅ NO TIMING CHECK - Alarm raised IMMEDIATELY when threshold crossed
  val insertQuery = s"""
    Insert into $tableName (
      org_id, venue_id, alert_type, created_at, updated_at, 
      alert_status, affected_entities, alert_impact, alert_code, 
      ${if (level == "infra") "infra_id," else ""} 
      display_name, is_active, metadata_payload
    )
    VALUES (
      $orgId, $venueId, 'alarm', now(), now(), 'open', 
      '$affectedEntitiesJson'::jsonb, $alertImpactValue, '$alertCode', 
      ${if (level == "infra") s"$infraId," else ""} 
      '$displayName', true, '$metadataPayload'::jsonb
    )
    returning *
  """
  writeToDatabase(insertQuery)
}
```

**Key Point**: New alarms are inserted **immediately** at any time during the day (e.g., 2:35 PM) when threshold is first crossed. This enables real-time alerting to operations teams.

**Step 5: Update Existing Alarm - SCHEDULED (if exists and shouldExecute)** (lines 678-686)

**Step 5: Update Existing Alarm - SCHEDULED (if exists and shouldExecute)** (lines 678-686)

```scala
else {
  if (shouldExecute) {  // ⏰ TIMING CHECK - Only updates at midnight/even hours
    val updateQuery = s"""
      Update $tableName 
      set metadata_payload = '$metadataPayload'::jsonb, 
          alert_impact = $alertImpactValue 
      where $entityCondition 
        and is_active = true 
        and alert_code = '$alertCode' 
        and ((metadata_payload->>'ack_time')::timestamp + interval '$intervalStr') 
            <= '$upperBoundLocalStr'
    """
    writeToDatabase(updateQuery)
  }
  // If shouldExecute is false, skip update (prevents spam)
}
```

**Update Conditions**:
- Alarm already exists
- Correct timing (midnight for infra, even hour for venue) ← **shouldExecute = true**
- Alarm not yet past acknowledgement window

**Update Purpose**:
- Extends alarm lifetime if reboots continue
- Updates metadata with latest reboot counts
- Potentially escalates severity
- **ONLY happens at scheduled times to prevent database spam**

### Affected Entities JSON

**Infrastructure Level**:
```json
[{
  "infra_id": 12345,
  "infra_name": "AP-Floor1-01",
  "infra_category": "access_point"
}]
```

**Venue Level**:
```json
[{
  "org_id": 1000,
  "venues": [{
    "venue_id": 100,
    "venue_name": "Main Campus"
  }]
}]
```

---

## Alarm Acknowledgement Process

### Function: `ackRebootAlarm()`
**Location**: Lines 691-800

#### When Alarms Are Acknowledged:

**Infrastructure-Level (alr_14)**:
1. Reboots drop to ≤ 1 in entire day (midnight to midnight)
2. Check performed at midnight (00:00:00) in venue timezone
3. Acknowledgement window: After `ack_time + duration` (7 days after alarm raised)

**Venue-Level (venue_alr_14)**:
1. Reboots drop to ≤ 1 in 2-hour window
2. Check performed at even hour boundaries (00:00, 02:00, 04:00, ...)
3. Acknowledgement window: After `ack_time + duration` (24 hours after alarm raised)

#### Process:

**Step 1: Severity Downgrade** (lines 706-707)

```scala
var updateSeverity = s"""
  Update $tableName 
  set alert_impact = 0 
  where $entityCondition 
    and is_active = true 
    and alert_code = '$alertCode' 
    and ((metadata_payload->>'ack_time')::timestamp < '$upperBoundLocalStr')
"""
writeToDatabase(updateSeverity)
```

**Purpose**:
- Downgrades alarm from Critical (2) to Minor (0)
- Happens when ack_time reached but before full duration expires
- Signals improving situation

**Step 2: Acknowledge and Close Alarm** (lines 709-724)

```scala
var upsertQuery = s"""
  with update_rows as (
    Update $tableName 
    set is_active = false, 
        alert_status = 'acknowledge', 
        updated_at = now() 
    where $entityCondition 
      and is_active = true 
      and alert_code = '$alertCode' 
      and ((metadata_payload->>'ack_time')::timestamp + (metadata_payload->>'duration')::interval) 
          <= '$upperBoundLocalStr'
    returning *
  )
  insert into closed_alerts
  select * from update_rows
  on conflict (id) do update
  set is_active = excluded.is_active
  returning *;
"""

val deleted = writeAlertsTransactionToDatabase(upsertQuery, level)
```

**Transaction Steps**:
1. Update alarm status to 'acknowledge'
2. Set is_active = false
3. Delete from alerts table (RETURNING *)
4. Insert into closed_alerts table
5. Publish Kafka acknowledgement event

**Acknowledgement Conditions**:
- Current time >= (ack_time + duration)
- Device meets threshold:
  - Infrastructure: ≤ 1 reboot in day
  - Venue: ≤ 1 reboot in 2-hour period
- Check performed at correct timing:
  - Infrastructure: at midnight
  - Venue: at even hour boundaries

**Step 3: Publish Kafka Acknowledgement Event** (lines 726-798)

```scala
deleted.foreach { row =>
  val alarmId = row("alert_id").asInstanceOf[Int]
  val timestamp = row("updated_at").asInstanceOf[java.sql.Timestamp].getTime / 1000
  val orgId = row("org_id").asInstanceOf[Long]
  val metadataPayload = row("metadata_payload")
  
  val payload = s"""
    {
      "id": "",
      "message": {
        "category": "alert_ack",
        "alert_code": "$alertCode",
        "data": {
          "system": {},
          "payload": {
            "payload": {
              "org": { "id": $orgId },
              "venue": { "id": $venueId, "name": "$venueName" },
              $infraObject
              "alarm_id": $alarmId,
              "status": "inactive",
              "metadata": $metadataPayload
            },
            "timestamp": $timestamp,
            "alert_type": "n3",
            "impact": "$alertImpact",
            $serial
            "display_name": "$displayName"
          }
        }
      }
    }
  """
  
  KafkaService.sendToKafka(payload, appConfig.CLOUD_EVENT_QUEUE_TOPIC)
}
```

---

## Timing and Scheduling

### Execution Schedule:
- **Job Frequency**: Every 5 minutes
- **Job Name**: `Batch5Minute`
- **Function**: `processRebootEvents()`

### Time Boundaries Calculation (lines 97-136):

```scala
val currentTimestamp: LocalDateTime = LocalDateTime.now(ZoneOffset.UTC)
val upperBound: LocalDateTime = {
  val minute = (minutesInCurrentTimestamp / 5) * 5
  currentTimestamp.withMinute(minute).withSecond(0).withNano(0)
}
val lowerBound: LocalDateTime = upperBound.minusMinutes(5)
```

**Example**:
- Current UTC time: 10:23:47
- Upper bound: 10:20:00 UTC
- Lower bound: 10:15:00 UTC
- Processing window: 10:15:00 - 10:20:00 UTC

### Detection Windows by Alarm Type:

#### Infrastructure-Level (alr_14):
```
Window Type: Daily (24 hours)
Window Start: Midnight in venue timezone (00:00:00)
Window End: Midnight next day (23:59:59)
Check Frequency: Every 5 minutes
  - NEW alarms: Raised IMMEDIATELY when threshold crossed (no timing restriction)
  - EXISTING alarms: Updated only at midnight (scheduled updates)
Example: 
  - Venue in EST (UTC-5)
  - Window: 05:00 UTC to 04:59 UTC next day
  - New alarm: Raised immediately upon detection (e.g., 2:35 PM if 4th reboot at 2:30 PM)
  - Updates: Only at 05:00 UTC (midnight EST)
```

#### Venue-Level (venue_alr_14):
```
Window Type: 2-hour periods
Window Start: Even hours in venue timezone (00:00, 02:00, 04:00, ...)
Window End: Next even hour
Check Frequency: Every 5 minutes
  - NEW alarms: Raised IMMEDIATELY when threshold crossed (no timing restriction)
  - EXISTING alarms: Updated only at even hours (scheduled updates)
Example:
  - Venue in EST (UTC-5)
  - Window 1: 05:00-07:00 UTC (00:00-02:00 EST)
  - Window 2: 07:00-09:00 UTC (02:00-04:00 EST)
  - New alarm: Raised immediately upon detection (e.g., 10:50 AM if 11th reboot at 10:45 AM)
  - Updates: Only at even hours (07:00 UTC = 02:00 EST, 09:00 UTC = 04:00 EST, etc.)
```

### Acknowledgement Timing:

#### Infrastructure-Level:
```
Raise Condition: > 3 reboots detected in daily window (raised immediately upon detection)
Ack Time: Next midnight (lower_bound_local + 1 day)
Duration: 7 days
Ack Condition: ≤ 1 reboot at midnight AND (ack_time + 7 days) <= current_time

Timeline Example:
Day 1 (Jan 15) 14:25 - 5 reboots detected → Alarm raised immediately (real-time)
                       ack_time = Jan 16 00:00
Day 2 (Jan 16) 00:00 - 2 reboots detected → Alarm remains (> 1)
Day 3 (Jan 17) 00:00 - 1 reboot detected → Alarm remains (not past ack_time + 7 days)
Day 8 (Jan 22) 00:00 - 1 reboot detected → Alarm remains (not past ack_time + 7 days)
Day 9 (Jan 23) 00:00 - 1 reboot detected → Alarm ACKNOWLEDGED ✓
```

#### Venue-Level:
```
Raise Condition: > 10 reboots detected in 2-hour window (raised immediately upon detection)
Ack Time: End of current 2-hour window (lower_bound_local + 2 hours)
Duration: 24 hours
Ack Condition: ≤ 1 reboot at even hour boundary AND (ack_time + 24 hours) <= current_time

Timeline Example:
Day 1 10:45 - 12 reboots detected → Alarm raised immediately (real-time)
              ack_time = Day 1 12:00
Day 1 12:00 - 8 reboots detected → Alarm remains (not past ack_time + 24h)
Day 1 14:00 - 3 reboots detected → Alarm remains (not past ack_time + 24h)
Day 2 10:00 - 9 reboots detected → Alarm remains (not past ack_time + 24h)
Day 2 12:00 - 1 reboot detected → Alarm ACKNOWLEDGED ✓ (past ack_time + 24h)
```

---

## Database Tables

### Input Tables:

#### 1. **reboots_5_m** (PostgreSQL)
Aggregated reboot counts per infrastructure device
- **Key Columns**: `org_id`, `venue_id`, `site_id`, `infra_id`, `device_serial`, `ts`
- **Reboot Columns**: `total_reboots`, `factory_reboots`, `admin_reboots`, `upgrade_reboots`, `transfer_reboots`, `certupdate_reboots`, `fixedconfig_reboots`
- **Metadata**: `infra_name`, `infra_category`, `time_zone`
- **Purpose**: Source data for reboot counting

#### 2. **Venue** (PostgreSQL)
Venue information and timezone
- **Key Columns**: `venue_id`, `name`, `time_zone`, `state`, `parent_venue_id`
- **Purpose**: 
  - Timezone conversion for accurate day/period calculation
  - Venue state validation (state = 4 for active)
  - Parent-child venue relationships

#### 3. **events** (PostgreSQL)
Boot-up events (not currently used but referenced)
- **Key Columns**: `timestamp`, `org_id`, `venue_id`, `device_serial`, `event_type`
- **Filter**: `event_type = 'pipeline.unit.boot-up'`
- **Purpose**: Historical source for reboot events

### Output Tables:

#### 1. **alerts** (PostgreSQL)
Active alarms
- **Alarm Columns**: `alert_id`, `org_id`, `venue_id`, `infra_id` (for infra level), `alert_code`, `alert_status`, `is_active`
- **Metadata**: `metadata_payload`, `affected_entities`, `alert_impact`, `display_name`
- **Status**: 'open' when active
- **Purpose**: Track active reboot alarms

#### 2. **closed_alerts** (PostgreSQL)
Historical record of acknowledged alarms
- **Schema**: Same as alerts table
- **Status**: 'acknowledge'
- **Purpose**: Audit trail and historical analysis

---

## Kafka Integration

### Topic:
- Configuration key: `CLOUD_EVENT_QUEUE_TOPIC`

### Message Structure (Alarm Acknowledged):

**Infrastructure-Level**:
```json
{
  "id": "",
  "message": {
    "category": "alert_ack",
    "alert_code": "alr_14",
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
          "infra": {
            "id": 12345,
            "name": "AP-Floor1-01",
            "mac": "aa:bb:cc:dd:ee:ff",
            "type": "access_point"
          },
          "alarm_id": 5001,
          "status": "inactive",
          "metadata": {
            "infra_id": 12345,
            "infra_name": "AP-Floor1-01",
            "infra_category": "access_point",
            "ack_time": "2024-01-16T00:00:00",
            "duration": "7 days"
          }
        },
        "timestamp": 1705363200,
        "alert_type": "n3",
        "impact": "Critical",
        "serial": "aa:bb:cc:dd:ee:ff",
        "display_name": "Infrastructure Reboot"
      }
    }
  }
}
```

**Venue-Level**:
```json
{
  "id": "",
  "message": {
    "category": "alert_ack",
    "alert_code": "venue_alr_14",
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
          "alarm_id": 5002,
          "status": "inactive",
          "metadata": {
            "venue_id": 100,
            "venue_name": "Main Campus",
            "ack_time": "2024-01-15T12:00:00",
            "duration": "24 hours"
          }
        },
        "timestamp": 1705363200,
        "alert_type": "n3",
        "impact": "Critical",
        "display_name": "Cloud has more than 10 reboots for venue infrastructure"
      }
    }
  }
}
```

**Note**: Kafka events for alarm raising are currently commented out in the code (lines 608-675), but the structure would be similar with `category: "alert"` and `status: "active"`.

---

## Scenarios and Examples

### Scenario 1: Single Infrastructure Device - Multiple Reboots

**Situation**:
- AP "Floor1-AP-01" in New York office (EST timezone)
- Device experiences power issues
- Multiple unexpected reboots throughout the day

**Timeline (Local EST Time)**:

```
Day 1 - January 15, 2024
────────────────────────────
00:00 - Day starts, reboot count reset to 0
02:30 - Power glitch → Reboot #1
05:15 - Power glitch → Reboot #2
09:45 - Power glitch → Reboot #3
14:20 - Power glitch → Reboot #4

UTC Times (EST + 5 hours):
00:00 EST = 05:00 UTC (midnight)
02:30 EST = 07:30 UTC
05:15 EST = 10:15 UTC
09:45 EST = 14:45 UTC
14:20 EST = 19:20 UTC
```

**Detection Process**:

```
Job runs every 5 minutes in UTC
At 05:00 UTC (00:00 EST - midnight in venue):

Step 1: Query reboots from reboots_5_m table
  - Filter: local_time >= 00:00:00 EST (today)
  - Filter: local_time < 05:00:00 EST (now)
  - Result: 0 reboots found (day just started)
  - Action: No alarm

At 08:00 UTC (03:00 EST):
  - Reboots in window: 1 (02:30 EST)
  - Action: No alarm (≤ 3)

At 11:00 UTC (06:00 EST):
  - Reboots in window: 2 (02:30, 05:15 EST)
  - Action: No alarm (≤ 3)

At 15:00 UTC (10:00 EST):
  - Reboots in window: 3 (02:30, 05:15, 09:45 EST)
  - Action: No alarm (≤ 3, threshold is > 3)

At 19:25 UTC (14:25 EST) - Next job cycle after 4th reboot:
  - Reboots in window: 4 (02:30, 05:15, 09:45, 14:20 EST)
  - Total unexpected reboots: 4
  - Threshold: 4 > 3 ✓
  - Check if alarm exists: NO
  - Action: INSERT NEW ALARM IMMEDIATELY ✓
  - ✅ Alarm raised at 2:25 PM (14:25 EST) - REAL-TIME ALERTING

Day 2 - January 16, 2024
────────────────────────────
05:00 UTC (00:00 EST - midnight):
  - Alarm already exists (raised yesterday at 14:25 EST)
  - Check shouldExecute: midnight ✓
  - Total reboots yesterday: 4
  - Action: UPDATE alarm metadata (refresh counts)
```

**Alarm Raised**:
```json
{
  "alert_code": "alr_14",
  "infra_id": 12345,
  "total_reboots": 4,
  "raised_at": "2024-01-15T14:25:00",
  "ack_time": "2024-01-16T00:00:00",
  "duration": "7 days"
}
```

**Resolution Path 1: Quick Fix**:
```
Day 1 (Jan 15) 14:25 EST - Alarm raised immediately when 4th reboot detected
Day 1 (Jan 15) Rest of day - IT team begins investigation
Day 2 (Jan 16) 00:00 EST - Midnight check
  - Alarm already exists
  - shouldExecute: true (midnight)
  - Action: UPDATE metadata (Day 1 had 4 reboots)
Day 2 (Jan 16) 08:00 EST - IT team fixes power issue
Day 2 (Jan 16) - Rest of day: 1 reboot (planned firmware update)

Day 3 (Jan 17) 00:00 EST - Check reboots
  - Reboots yesterday: 1 (admin reboot, excluded from count)
  - Unexpected reboots: 0
  - Threshold: 0 ≤ 1 ✓
  - ack_time: Jan 16 00:00
  - Current: Jan 17 00:00
  - Not yet past ack_time + 7 days (Jan 23 00:00)
  - Severity: Downgraded to Minor
  - Alarm: Remains active

Day 9 (Jan 23) 00:00 EST - Check reboots
  - Reboots yesterday: 0
  - Unexpected reboots: 0 ≤ 1 ✓
  - Ack window: Jan 23 00:00 >= Jan 16 00:00 + 7 days ✓
  - Action: ACKNOWLEDGE ALARM ✓
```

**Resolution Path 2: Persistent Issue**:
```
Day 2-8 (Jan 16-22) - Power issues continue
Each day at midnight:
  - 3-5 unexpected reboots per day
  - Threshold: > 3 ✓
  - Alarm: Updated with new counts, remains Critical
  - Duration: Extended (metadata updated)

Day 9 (Jan 23) 00:00 EST - Finally fixed
  - Reboots yesterday: 1
  - Threshold: 1 ≤ 1 ✓
  - But not past ack_time + 7 days yet
  - Alarm: Remains active

Day 16 (Jan 30) 00:00 EST - Acknowledgement eligible
  - Stable for 7 days
  - Ack window passed
  - Action: ACKNOWLEDGE ALARM ✓
```

---

### Scenario 2: Venue-Wide Issue - Multiple Devices

**Situation**:
- Campus "Tech Building" (Site ID: 200) in London (GMT timezone)
- Building-wide power surge affects multiple APs
- 15 APs experience simultaneous reboots

**Timeline (Local GMT Time)**:

```
Day 1 - January 15, 2024
────────────────────────────
10:00-12:00 Window:
  10:00 - Window starts
  10:45 - Power surge affects entire floor
         - 15 APs reboot simultaneously
  10:50 - Next job cycle (5 minutes later)
         - Detects 15 reboots > 10 threshold
         - Check if alarm exists: NO
         - Action: INSERT NEW ALARM IMMEDIATELY ✓
         - ✅ Alarm raised at 10:50 GMT - REAL-TIME ALERTING

12:00 - Window check (even hour boundary)
  - Alarm already exists (raised at 10:50)
  - shouldExecute: true (even hour)
  - Action: UPDATE alarm metadata (refresh counts)
```

**Alarm Raised**:
```json
{
  "alert_code": "venue_alr_14",
  "venue_id": 200,
  "venue_name": "Tech Building",
  "total_reboots": 15,
  "raised_at": "2024-01-15T10:50:00",
  "ack_time": "2024-01-15T12:00:00",
  "duration": "24 hours"
}
```

**Detection Across Multiple Windows**:
```
10:45 GMT - 15 reboots occur
10:50 GMT - Job cycle detects threshold breach
  - 15 reboots > 10 → INSERT NEW ALARM immediately ✓
  - Alarm raised at 10:50 AM (not waiting for 12:00)

Window 2: 12:00-14:00
  12:00 - Even hour boundary
  - Alarm already exists from previous window
  - shouldExecute: true (even hour)
  - 2 reboots (stragglers in new window)
  - Action: UPDATE alarm metadata
  
  14:00 - Even hour boundary
  - Check current window (12:00-14:00): 2 ≤ 10 → Below threshold
  - Existing alarm still active (not past ack_time + 24h)
  - Action: Keep alarm active

Window 3: 14:00-16:00
  - 0 reboots
  - Check at 16:00: 0 ≤ 10 → No alarm
  - Existing alarm still active

Day 2 - January 16, 2024
Window at 12:00-14:00 (24 hours later):
  - 1 reboot (maintenance)
  - Check at 14:00: 1 ≤ 1 ✓
  - Ack window: Jan 16 14:00 >= Jan 15 12:00 + 24h ✓
  - Action: ACKNOWLEDGE ALARM ✓
```

---

### Scenario 3: Distributed Venue Hierarchy

**Situation**:
- Site "Corporate Campus" (ID: 1000) with 3 buildings
  - Building A (ID: 1001): 40 APs
  - Building B (ID: 1002): 30 APs
  - Building C (ID: 1003): 30 APs
- Building A experiences cooling failure

**Timeline**:

```
Building A - 10:00-12:00 Window:
  - Cooling failure causes 12 APs to overheat and reboot
  - Other buildings: normal operation (2 planned reboots each)

Site-Level Aggregation at 12:00:
  Building A: 12 reboots
  Building B: 2 reboots (firmware updates)
  Building C: 2 reboots (firmware updates)
  ────────────────────────
  Site Total: 16 reboots

Threshold Check:
  - Total: 16 > 10 ✓
  - venue_id: 1000 (site level)
  - Action: RAISE ALARM venue_alr_14 at site level ✓
```

**Benefit**:
- Single alarm at site level
- Metadata shows building-specific details
- Operations team sees site-wide impact
- Can drill down to identify Building A as source

---

### Scenario 4: Timezone Edge Cases

**Situation**: Multiple venues checked at same UTC moment

```
UTC Time: 05:00:00
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

Venue A (New York, EST, UTC-5)
  Local Time: 00:00:00 (midnight)
  Window: 00:00:00 - 00:00:00 (just started)
  Reboots counted: 0 (day just reset)
  Previous day reboots: 5
  Action: CHECK PREVIOUS DAY → ALARM if > 3 ✓

Venue B (London, GMT, UTC+0)
  Local Time: 05:00:00 (5am)
  Window: 00:00:00 - 05:00:00 (5 hours into day)
  Reboots counted: 4 (from midnight to now)
  Action: Count accumulating, not yet midnight → NO ACTION

Venue C (Tokyo, JST, UTC+9)
  Local Time: 14:00:00 (2pm)
  Window: 00:00:00 - 14:00:00 (14 hours into day)
  Reboots counted: 6 (from midnight to now)
  Action: Count accumulating, not yet midnight → NO ACTION

Venue D (Sydney, AEDT, UTC+11)
  Local Time: 16:00:00 (4pm)
  Window: 00:00:00 - 16:00:00 (16 hours into day)
  Reboots counted: 2 (from midnight to now)
  Action: Count accumulating, not yet midnight → NO ACTION
```

**Key Insights**:
- Each venue's day is independent
- New York just hit midnight → alarm eligibility check
- Other venues accumulating counts throughout their day
- Next check for London: at 00:00 GMT (05:00 UTC tomorrow)
- Timezone conversion critical for accurate "daily" counting

---

## Edge Cases and Handling

### 1. Venue Not in Production State
**Issue**: Venue in setup, testing, or inactive state  
**Handling**: Alarm NOT raised even if threshold exceeded (state != 4)  
**Reason**: Prevent false positives during setup/testing where reboots are expected

### 2. Legitimate Reboot Types Excluded
**Issue**: Distinguish planned vs. unplanned reboots  
**Handling**: Subtract legitimate reboot types from total:
- Factory reboots
- Admin reboots
- Upgrade reboots
- Transfer reboots
- Certificate update reboots
- Fixed config reboots

**Example**:
```
Total reboots: 10
- Factory: 1
- Admin: 2
- Upgrade: 3
- Other (unexpected): 4

Counted for alarm: 10 - 1 - 2 - 3 = 4
Threshold: 4 > 3 → ALARM RAISED
```

### 3. Timing-Based Execution
**Issue**: Job runs every 5 minutes but updates should only happen at specific times  
**Handling**: `shouldExecute` flag checks timing  
**Infrastructure**: Only UPDATE at midnight (00:00:00) in venue timezone  
**Venue**: Only UPDATE at even hour boundaries (00:00, 02:00, 04:00, ...)

**IMPORTANT**: This timing restriction applies to:
- ✅ **UPDATE operations** (existing alarms) - prevents database spam
- ❌ **NOT INSERT operations** (new alarms) - raised immediately

**Example**:
```
Job executions in venue timezone:
23:55 → Detects 4 reboots > 3
      → No existing alarm
      → INSERT NEW ALARM immediately ✓ (real-time alerting)

00:00 → Detects 5 reboots > 3
      → Alarm exists (raised at 23:55)
      → shouldExecute = true (midnight)
      → UPDATE alarm metadata ✓

00:05 → Detects 5 reboots > 3
      → Alarm exists
      → shouldExecute = false (not midnight)
      → Skip update (prevents spam)
...
```

### 4. Daylight Saving Time Transitions
**Issue**: Clock changes affect timezone calculations  
**Handling**: PostgreSQL AT TIME ZONE handles DST automatically  
**Spring Forward**: 2am → 3am (1-hour window skipped)  
**Fall Back**: 2am → 1am (2-hour window repeated)

**Example** (EST → EDT transition):
```
March 10, 2024 - Spring Forward
01:59:59 EST → 03:00:00 EDT (skips 02:00-02:59)

Reboot at 01:30 EST → Counted
Reboot at 03:30 EDT → Counted
Window: 00:00 EST to 23:59 EDT (23-hour day)
Impact: Slightly shorter counting window, no false alarms
```

### 5. Acknowledgement Window Edge Cases

**Scenario**: Alarm raised, then reboots stop, but acknowledgement delayed

```
Day 1 (Jan 15) 14:30 - 5 reboots detected → Alarm raised immediately (real-time)
                       ack_time = Jan 16 00:00

Days 2-8 - Device stable (1 reboot per day)
  - Each midnight check: ≤ 1 reboots ✓
  - But NOT past ack_time + 7 days
  - Severity: Downgraded to Minor at Jan 16 00:00
  - Alarm: Remains active

Day 9 (Jan 23) 00:00 - Still stable
  - Reboots: 1 ≤ 1 ✓
  - Current: Jan 23 00:00
  - Ack window: Jan 16 00:00 + 7 days = Jan 23 00:00 ✓
  - Action: ACKNOWLEDGE ✓
```

**Purpose**: 7-day window ensures device stability before closing alarm

### 6. Missing Timezone Data
**Issue**: Venue record missing time_zone  
**Handling**: Query uses venue's time_zone column directly  
**If NULL**: Query may fail or use UTC default  
**Mitigation**: Venue creation requires timezone; validated in application layer

### 7. Alarm Update vs. New Alarm
**Issue**: Device continues rebooting after alarm raised  
**Handling**:
- Check for existing alarm before insert
- If NOT exists → INSERT new alarm **immediately** (no timing check)
- If exists AND timing correct → UPDATE metadata (timing check applies)
- If exists AND timing wrong → SKIP update (prevent spam)

**Example**:
```
Day 1 14:25 - 4 reboots detected
            → No existing alarm
            → INSERT NEW ALARM immediately ✓ (real-time)

Day 1 23:55 - 5 reboots detected
            → Alarm exists (raised at 14:25)
            → shouldExecute = false (not midnight)
            → Skip update

Day 2 00:00 - 5 reboots detected
            → Alarm exists
            → shouldExecute = true (midnight)
            → UPDATE existing alarm (metadata refresh) ✓

Day 3 00:00 - 6 reboots detected
            → Alarm exists
            → shouldExecute = true (midnight)
            → UPDATE existing alarm (still problematic) ✓

Day 4 00:00 - 1 reboot detected
            → Downgrade severity (improving)

Day 11 00:00 - 0 reboots detected
             → Acknowledge alarm (resolved)
```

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
- **SELECT**: `reboots_5_m`, `alerts`, `Venue`, `events`
- **INSERT**: `alerts`, `closed_alerts`
- **UPDATE**: `alerts`
- **DELETE**: `alerts` (for move to closed_alerts)

### Kafka Permissions:
- **WRITE**: `CLOUD_EVENT_QUEUE_TOPIC`

---

## Monitoring and Troubleshooting

### Key Metrics to Monitor:

#### 1. Execution Metrics
- Job execution time per 5-minute cycle
- Reboot alarm processing time
- Database query performance

#### 2. Alarm Metrics
- Active reboot alarms by type (infra vs. venue)
- Alarm raise rate (alarms per day)
- Alarm acknowledge rate
- Average alarm duration

#### 3. Data Quality Metrics
- Venues missing timezone data
- Reboots with unknown types
- Orphaned alarms (venue/infra deleted)

### Troubleshooting Guide:

#### Issue: Alarm not raised when expected

**Check**:
1. Is venue state = 4 (active)?
   ```sql
   SELECT venue_id, state FROM "Venue" WHERE venue_id = ?
   ```

2. Are reboots actually above threshold?
   ```sql
   SELECT 
     infra_id,
     sum(total_reboots - factory_reboots - admin_reboots - upgrade_reboots - 
         transfer_reboots - certupdate_reboots - fixedconfig_reboots) as unexpected_reboots
   FROM reboots_5_m
   WHERE venue_id = ? AND ts >= date_trunc('day', current_timestamp)
   GROUP BY infra_id
   HAVING unexpected_reboots > 3
   ```

3. Is timing correct?
   - **NEW alarms**: Raised immediately at ANY time when threshold crossed (no timing restriction)
   - **EXISTING alarms**: Updated only at scheduled times
     - Infrastructure: Updates at midnight in venue timezone
     - Venue: Updates at even hour boundaries
   
4. Is timezone data correct?
   ```sql
   SELECT venue_id, time_zone FROM "Venue" WHERE venue_id = ?
   ```

5. Check if alarm already exists (prevents duplicate inserts):
   ```sql
   SELECT * FROM alerts 
   WHERE alert_code = 'alr_14' 
     AND infra_id = ? 
     AND is_active = true
   ```

#### Issue: Alarm not acknowledging

**Check**:
1. Are reboots actually below threshold?
   ```sql
   -- For infrastructure level
   SELECT infra_id, total_reboots FROM reboots_5_m
   WHERE infra_id = ? 
     AND ts >= date_trunc('day', current_timestamp)
   ```

2. Is acknowledgement window passed?
   ```sql
   SELECT 
     alert_id,
     metadata_payload->>'ack_time' as ack_time,
     metadata_payload->>'duration' as duration,
     (metadata_payload->>'ack_time')::timestamp + 
      (metadata_payload->>'duration')::interval as ack_deadline
   FROM alerts
   WHERE alert_code IN ('alr_14', 'venue_alr_14')
     AND is_active = true
     AND infra_id = ?  -- or venue_id for venue level
   ```

3. Is timing correct for acknowledgement check?
   - Infrastructure: Must be at midnight
   - Venue: Must be at even hour boundary

#### Issue: Wrong timezone applied

**Check**:
1. Venue timezone setting:
   ```sql
   SELECT venue_id, name, time_zone FROM "Venue" WHERE venue_id = ?
   ```

2. Test timezone conversion:
   ```sql
   SELECT 
     (current_timestamp AT TIME ZONE 'UTC') AT TIME ZONE time_zone as local_time,
     time_zone
   FROM "Venue"
   WHERE venue_id = ?
   ```

#### Issue: Alarms updated every 5 minutes instead of at scheduled times

**Check**:
1. `shouldExecute` logic (lines 561-568)
2. Verify alarm already exists (this is an UPDATE issue, not INSERT)
3. Verify timing conditions:
   ```scala
   // Infrastructure: only UPDATE at midnight
   upperBoundLocalDT.toLocalTime.equals(java.time.LocalTime.MIDNIGHT)
   
   // Venue: only UPDATE at even hours
   upperBoundLocalDT.getMinute == 0 && 
   upperBoundLocalDT.getSecond == 0 &&
   upperBoundLocalDT.getHour % 2 == 0
   ```

**Note**: NEW alarms (first detection) are correctly raised immediately at any time. This issue only applies to repeated UPDATE operations on existing alarms.

#### Issue: Legitimate reboots triggering alarms

**Check**:
1. Reboot type classification in reboots_5_m table
2. Verify exclusion logic:
   ```sql
   SELECT 
     total_reboots,
     factory_reboots,
     admin_reboots,
     upgrade_reboots,
     transfer_reboots,
     certupdate_reboots,
     fixedconfig_reboots,
     (total_reboots - factory_reboots - admin_reboots - upgrade_reboots - 
      transfer_reboots - certupdate_reboots - fixedconfig_reboots) as unexpected
   FROM reboots_5_m
   WHERE infra_id = ?
   ```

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
- `reboots_5_m` table with reboot counters
- `alerts` table
- `closed_alerts` table
- `Venue` table with timezone information
- `events` table (optional, for historical data)

---

## Best Practices

### For Operations Teams:

#### 1. Understanding Thresholds
- **Infrastructure (alr_14)**: > 3 unexpected reboots/day indicates hardware/power issues
- **Venue (venue_alr_14)**: > 10 reboots in 2 hours indicates site-wide emergency
- Both are Critical impact - require immediate investigation

#### 2. Investigating Reboot Alarms

**Step 1: Check Alarm Metadata**
```json
{
  "infra_id": 12345,
  "infra_name": "AP-Floor1-01",
  "infra_category": "access_point",
  "ack_time": "2024-01-16T00:00:00",
  "duration": "7 days"
}
```

**Step 2: Query Detailed Reboots**
```sql
SELECT ts, total_reboots, factory_reboots, admin_reboots, upgrade_reboots
FROM reboots_5_m
WHERE infra_id = 12345
  AND ts >= date_trunc('day', current_timestamp - interval '7 days')
ORDER BY ts DESC
```

**Step 3: Check Patterns**
- Time of day (night = power issues, day = environment)
- Frequency (regular = scheduled, sporadic = hardware)
- Multiple devices = site-wide (power, cooling, network)

#### 3. Common Root Causes

**Infrastructure-Level (alr_14)**:
- Power supply failures
- Overheating (cooling issues)
- Hardware defects (RAM, CPU)
- Firmware bugs
- Watchdog timer issues

**Venue-Level (venue_alr_14)**:
- Building power outage
- HVAC failure (overheating multiple devices)
- Network infrastructure failure
- Configuration push gone wrong
- Physical security breach (devices unplugged)

#### 4. Severity Changes
- Alarm starts as **Critical** when raised
- Downgrades to **Minor** at ack_time (if reboots stop)
- Indicates improving situation
- Still monitored until full duration expires

### For Development Teams:

#### 1. Testing Timezone Logic
```scala
// Test venues in different timezones
val testVenues = Seq(
  ("America/New_York", "2024-01-15 05:00:00"),  // Should be midnight EST
  ("Europe/London", "2024-01-15 00:00:00"),     // Should be midnight GMT
  ("Asia/Tokyo", "2024-01-14 15:00:00")         // Should be midnight JST
)

// Verify each converts correctly to local midnight
```

#### 2. Testing Threshold Logic
```scala
// Test edge cases
assert(calculateUnexpectedReboots(total=3) <= 3)  // Should not alarm
assert(calculateUnexpectedReboots(total=4) > 3)   // Should alarm
assert(calculateUnexpectedReboots(total=4, admin=1) <= 3)  // Admin excluded
```

#### 3. Testing Acknowledgement Windows
```scala
// Test 7-day infrastructure window
val raiseTime = LocalDateTime.parse("2024-01-15T00:00:00")
val ackTime = raiseTime.plusDays(1)
val ackDeadline = ackTime.plusDays(7)

// Should not ack before deadline
assert(LocalDateTime.now().isBefore(ackDeadline))

// Should ack after deadline
assert(LocalDateTime.now().isAfter(ackDeadline))
```

---

## Future Enhancements

### Potential Improvements:

#### 1. Predictive Alerting
- Analyze reboot patterns over weeks/months
- Predict impending failures before threshold reached
- "Warning: This device has rebooted 3 times today by 2pm, historically leads to 5+ reboots"

#### 2. Root Cause Classification
- Categorize reboot reasons automatically
- Link to logs/events for context
- Suggest likely causes based on patterns

#### 3. Configurable Thresholds
- Per-venue or per-organization thresholds
- Device-type specific thresholds (APs vs. switches)
- Time-of-day based thresholds (higher at night, lower during business hours)

#### 4. Automated Remediation
- Auto-reboot recovery procedures
- Ticket creation with runbooks
- Integration with monitoring systems (SNMP, syslog)

#### 5. Trend Analysis Dashboard
- Reboot frequency over time
- Top rebooting devices
- Venue-level reboot health score
- Predictive maintenance scheduling

#### 6. Integration with Hardware Vendors
- Automatic RMA creation for failing devices
- Warranty checking
- Known issue lookups (firmware bugs)

---

## Comparison: Infrastructure vs. Venue Alarms

| Aspect | Infrastructure (alr_14) | Venue (venue_alr_14) |
|--------|------------------------|----------------------|
| **Scope** | Single device | Entire venue/site |
| **Threshold** | > 3 reboots | > 10 reboots |
| **Window** | 24 hours (midnight-midnight) | 2 hours (even hour boundaries) |
| **Granularity** | Per-device detail | Aggregate view |
| **Ack Time** | Next midnight + 7 days | Next 2-hour boundary + 24 hours |
| **Use Case** | Hardware troubleshooting | Site-wide incident detection |
| **Volume** | Many (one per device) | Few (one per site) |
| **Timezone Dependency** | Critical (daily window) | Critical (2-hour windows) |

---

## Maintenance Notes

### Regular Maintenance Tasks:

#### Weekly:
- Review closed_alerts table growth
- Analyze reboot patterns by venue
- Check for venues with recurring alarms

#### Monthly:
- Validate timezone data for all venues
- Review threshold appropriateness
- Analyze false positive rate
- Update reboot type classifications

#### Quarterly:
- Performance tuning based on data volume
- Review and optimize database queries
- Validate acknowledgement logic
- Audit alarm lifecycle completeness

### Schema Changes:
If modifying alarm schema, update:
1. Reboot count query (lines 242-273)
2. Metadata payload structure (lines 1136-1147, 1191-1200)
3. Alarm raise logic (lines 535-689)
4. Alarm acknowledgement logic (lines 691-800)
5. Kafka message format (lines 759-793)

---

## Glossary

| Term | Definition |
|------|------------|
| **alr_14** | Infrastructure-level reboot alarm code |
| **venue_alr_14** | Venue-level reboot alarm code |
| **Unexpected Reboots** | Reboots excluding legitimate types (admin, upgrade, etc.) |
| **Ack Time** | Time when alarm becomes eligible for acknowledgement |
| **Duration** | Period alarm remains active after ack_time |
| **Local Time** | Time in venue's timezone (converted from UTC) |
| **Upper Bound Local** | Current time in venue's local timezone |
| **Lower Bound Local** | Start of counting window in venue's local timezone |
| **shouldExecute** | Flag determining if alarm operations should run at this time |
| **Venue State 4** | Active/production venue state |
| **Even Hour Boundary** | 00:00, 02:00, 04:00, etc. in local time |

---

## Contact and Support

For questions or issues with Reboot Alarms:
- **Code**: `/src/main/scala/sparkJobs/batch/Batch5Minute.scala`
- **Function**: `processRebootEvents()` (lines 1094-1231)
- **Configuration**: `/src/main/scala/utilsManager/CustomUtils.scala` (lines 30-38)
- **Database**: `reboots_5_m`, `alerts`, `closed_alerts`, `Venue`
- **Kafka Topic**: `CLOUD_EVENT_QUEUE_TOPIC`

---

**Document Version**: 1.0  
**Last Updated**: 2026-05-13  
**Author**: Based on implementation in spark_codepush repository  
**Related Systems**: Infrastructure Monitoring, Venue Management, Reboot Tracking, Alert Notification


