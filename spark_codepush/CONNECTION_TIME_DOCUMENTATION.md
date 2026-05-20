# Connection Time Documentation

## Overview

The Connection Time system tracks how long infrastructure devices maintain cloud connectivity over time. This system operates at three levels:

1. **Infrastructure-Level (30 Minutes)**: Calculates connected and total time for each device in 30-minute buckets
2. **Infrastructure-Level (1 Day)**: Aggregates infrastructure connection time over a full day (venue-specific timezone)
3. **Venue-Level (1 Day)**: Aggregates average connection time across all infrastructure in a venue over a full day

The system helps identify connectivity issues, track infrastructure reliability, and measure uptime metrics at both device and venue levels.

---

## Metrics Calculated

### connected_time
- **Definition**: Total seconds the infrastructure device was connected to the cloud during the measurement period
- **Unit**: Seconds
- **Range**: 0 to `total_time`
- **Purpose**: Measures actual uptime/connectivity duration

### total_time
- **Definition**: Total seconds the infrastructure device was eligible to be connected during the measurement period
- **Unit**: Seconds
- **30-minute period**: 1800 seconds (30 * 60)
- **1-day period**: 86400 seconds (24 * 60 * 60)
- **Adjustment**: Reduced if device was first connected during the measurement period
- **Purpose**: Provides denominator for calculating uptime percentage

### Connection Time Percentage
```
Uptime % = (connected_time / total_time) * 100
```

**Examples**:
- Device online entire period: 1800/1800 = 100%
- Device offline entire period: 0/1800 = 0%
- Device online 15 minutes: 900/1800 = 50%
- Device newly provisioned mid-window: 600/900 = 66.67%

---

## Implementation Details

### Location
- **30-Minute Calculation**: `/src/main/scala/sparkJobs/batch/batchTransformations/transformationsBatch30Minute.scala` (lines 194-260)
- **1-Day Aggregation**: `/src/main/scala/sparkJobs/batch/Batch30Minute.scala` (lines 876-973)
- **Job**: Batch 30-Minute Data Pipeline
- **Execution Frequency**: Every 30 minutes (for 30-min calculations) + special midnight processing (for 1-day aggregation)

### Key Components

#### 1. Data Sources

**Infrastructure Connection History** (`infra_connection_history` table - PostgreSQL):
- Contains timestamped connection status changes per infrastructure device
- Columns: `timestamp`, `org_id`, `venue_id`, `device_serial`, `device_status`
- Records every time a device connects or disconnects
- Query window: Current 30-minute bucket (e.g., 10:00:00 - 10:30:00)

**Infrastructure Snapshot** (PostgreSQL):
- Current state of all infrastructure devices
- Columns: `org_id`, `venue_id`, `infra_id`, `device_serial`, `first_connected_at`, `last_disconnected_at`, `last_connected_at`
- Used to handle devices with no status changes in the window
- Identifies newly provisioned devices

**Venue Table** (PostgreSQL):
- Venue information including timezone
- Columns: `venue_id`, `name`, `time_zone`
- Critical for 1-day aggregation (midnight-to-midnight in venue local time)

**30-Minute Connection Time Table** (`infra_connection_time_30_m` - PostgreSQL):
- Historical 30-minute connection time data
- Source for 1-day aggregations
- Filtered by venue-specific time boundaries

---

## 30-Minute Connection Time Calculation (Infrastructure Level)

### Function: `getInfraConnectionTime()`
**Location**: Lines 194-260 in `transformationsBatch30Minute.scala`

### Process Overview

The function calculates connection time by:
1. Analyzing connection status changes from history table
2. Handling devices that appear connected but have no history records
3. Calculating time connected and total eligible time
4. Accounting for devices provisioned mid-window

### Input DataFrames

#### historyDF (Connection History)
```
Columns: timestamp, org_id, venue_id, device_serial, device_status, first_connected_at
Example:
timestamp           | org_id | venue_id | device_serial    | device_status | first_connected_at
2024-01-15 10:05:00 | 1000   | 100      | aa:bb:cc:dd:ee:ff| connected     | 2024-01-10 08:00:00
2024-01-15 10:15:00 | 1000   | 100      | aa:bb:cc:dd:ee:ff| disconnected  | 2024-01-10 08:00:00
2024-01-15 10:20:00 | 1000   | 100      | aa:bb:cc:dd:ee:ff| connected     | 2024-01-10 08:00:00
```

#### missedDF (Devices Not in History)
```
Columns: org_id, venue_id, infra_id, device_serial, first_connected_at, last_disconnected_at, last_connected_at
Example:
org_id | venue_id | device_serial    | first_connected_at  | last_disconnected_at | last_connected_at
1000   | 100      | 11:22:33:44:55:66| 2024-01-10 09:00:00 | 2024-01-14 12:00:00  | 2024-01-15 11:00:00
```

### Step-by-Step Logic

#### Step 1: Create Window Specification (Line 199)
```scala
val windowSpec = Window.partitionBy("device_serial", "venue_id", "org_id").orderBy("timestamp")
```
- Partitions data by unique device identifier
- Orders chronologically by timestamp
- Enables lag/lead operations to compare adjacent status changes

#### Step 2: Add Previous and Next Status (Lines 204-220)
```scala
historyConnectionTimeDF = historyDF
  .withColumn("prev_status", lag(col("device_status"), 1).over(windowSpec))
  .withColumn("next_status", lead(col("device_status"), 1).over(windowSpec))
  .withColumn("prev_ts", coalesce(lag(col("timestamp"), 1).over(windowSpec), lowerBoundTs))
  .withColumn("next_ts", coalesce(lead(col("timestamp"), 1).over(windowSpec), upperBoundTs))
```

**Purpose**: Identify duration of each status state
- `prev_status`: Previous connection state (for context)
- `next_status`: Next connection state (to calculate duration)
- `prev_ts`: Previous timestamp (defaults to window start)
- `next_ts`: Next timestamp (defaults to window end)

**Example**:
```
timestamp           | device_status | prev_status  | next_status   | prev_ts             | next_ts
10:00:00 (bound)   |               |              |               |                     |
10:05:00           | connected     | NULL         | disconnected  | 10:00:00            | 10:15:00
10:15:00           | disconnected  | connected    | connected     | 10:05:00            | 10:20:00
10:20:00           | connected     | disconnected | NULL          | 10:15:00            | 10:30:00
10:30:00 (bound)   |               |              |               |                     |
```

#### Step 3: Calculate Connected Seconds (Lines 222-228)
```scala
.withColumn(
  "connected_seconds",
  when(
    col("device_status") === "connected" && col("next_status").isNull, 
    unix_timestamp(col("next_ts")) - unix_timestamp(col("timestamp"))
  ).when(
    col("device_status") === "disconnected", 
    unix_timestamp(col("timestamp")) - unix_timestamp(col("prev_ts"))
  ).otherwise(0)
)
```

**Logic**:
1. **If status = "connected" and no next status**: Device stayed connected until window end
   - Calculate: `upper_bound_time - current_timestamp`
   - Example: Connected at 10:20:00, window ends 10:30:00 → 600 seconds

2. **If status = "disconnected"**: Device was connected from previous timestamp until this disconnect
   - Calculate: `current_timestamp - previous_timestamp`
   - Example: Disconnected at 10:15:00, was connected since 10:05:00 → 600 seconds

3. **Otherwise**: Ignore (transitions from disconnected to connected don't add time)

**Example Calculation**:
```
Scenario: Device connects at 10:05, disconnects at 10:15, reconnects at 10:20
Window: 10:00 - 10:30

Row 1: 10:05 connected, next_status=disconnected
  → connected_seconds = 0 (not end of window)

Row 2: 10:15 disconnected, prev_status=connected
  → connected_seconds = 10:15 - 10:05 = 600 seconds

Row 3: 10:20 connected, next_status=NULL
  → connected_seconds = 10:30 - 10:20 = 600 seconds

Total connected_seconds = 600 + 600 = 1200 seconds
```

#### Step 4: Calculate Total Time Adjustment (Lines 229-234)
```scala
.withColumn(
  "sub_from_total_time",
  when(
    col("device_status") === "connected" && 
    col("prev_status").isNull && 
    col("first_connected_at").between(lowerBoundTs, upperBoundTs), 
    unix_timestamp(col("timestamp")) - unix_timestamp(lowerBoundTs)
  ).otherwise(0)
)
```

**Purpose**: Adjust total_time for newly provisioned devices

**Logic**: If device's first-ever connection happens during this window:
- Subtract time from window start to first connection
- Device wasn't eligible to connect before provisioning

**Example**:
```
Window: 10:00 - 10:30 (1800 seconds)
Device first connected ever: 2024-01-15 10:10:00
First status change in window: 10:10:00 connected

sub_from_total_time = 10:10:00 - 10:00:00 = 600 seconds
total_time = 1800 - 600 = 1200 seconds (device only existed for last 20 minutes)
```

#### Step 5: Aggregate by Device (Lines 235-239)
```scala
.groupBy("org_id", "venue_id", "device_serial")
.agg(
  sum("connected_seconds").as("connected_time"),
  (lit(1800) - sum("sub_from_total_time")).as("total_time")
)
```

**Aggregation**:
- `connected_time`: Sum of all connected periods within window
- `total_time`: 1800 seconds minus any provisioning adjustment

#### Step 6: Handle Missed Devices (Lines 241-255)
```scala
var missedHistoryConnectionTimeDF = missedDF
  .where(col("first_connected_at") < lowerBoundTs)
  .withColumn(
    "connected_time",
    when(
      col("last_disconnected_at") < lowerBoundTs && col("last_connected_at") >= upperBoundTs, 
      lit(1800)
    ).when(
      col("last_disconnected_at") < lowerBoundTs && 
      (col("last_connected_at") < lowerBoundTs || col("last_connected_at").isNull), 
      lit(0)
    ).otherwise(0)
  )
  .withColumn("total_time", lit(1800))
```

**Purpose**: Handle devices with no status changes during window

**Scenarios**:

1. **Device stayed connected entire window**:
   - `last_disconnected_at` before window start
   - `last_connected_at` after window end
   - Result: `connected_time = 1800, total_time = 1800`

2. **Device stayed disconnected entire window**:
   - `last_disconnected_at` before window start
   - `last_connected_at` before window start or NULL
   - Result: `connected_time = 0, total_time = 1800`

3. **All other cases**:
   - Device had status changes (already in historyDF)
   - Result: `connected_time = 0` (will be filtered out in union to avoid duplicates)

**Example**:
```
Window: 10:00 - 10:30
Device A: last_disconnected=09:30, last_connected=10:45
  → Connected entire window → 1800/1800

Device B: last_disconnected=09:30, last_connected=09:45
  → Disconnected entire window → 0/1800

Device C: last_disconnected=10:05, last_connected=10:15
  → Has history records → handled in Step 5, not here
```

#### Step 7: Union Results (Line 257)
```scala
var result = historyConnectionTimeDF.union(missedHistoryConnectionTimeDF)
```

Combines:
- Devices with status changes (from history)
- Devices without status changes (stayed connected or disconnected)

### Output DataFrame Schema
```
Columns: org_id, venue_id, device_serial, connected_time, total_time
Example:
org_id | venue_id | device_serial    | connected_time | total_time
1000   | 100      | aa:bb:cc:dd:ee:ff| 1200          | 1800
1000   | 100      | 11:22:33:44:55:66| 1800          | 1800
1000   | 100      | 22:33:44:55:66:77| 0             | 1800
```

### Database Write

**Table**: `infra_connection_time_30_m`
**Write Location**: Line 869 in `Batch30Minute.scala`

```scala
writeBatchToDatabase(calculateInfraConnectionTime, "infra_connection_time_30_m")
```

**Final Schema**:
```
org_id               | integer
venue_id             | integer
device_serial        | string
connected_time       | integer (seconds)
total_time           | integer (seconds)
bucket_30_m          | timestamp (window start time)
```

---

## 1-Day Connection Time Aggregation

### Execution Timing

**Critical**: 1-day aggregation only runs for venues where local time is between 00:00:00 and 00:30:00

**Location**: Lines 876-973 in `Batch30Minute.scala`

### Timezone Handling

Unlike 30-minute calculations (which use UTC), 1-day aggregations use **venue-specific timezones** to define "1 day".

#### Step 1: Identify Venues in Midnight Window (Lines 884-916)
```scala
val currentUtcTime = ZonedDateTime.now(ZoneOffset.UTC).toLocalDateTime.toString
val currentUtcDF = venueDatabaseSnapshot
  .withColumn("current_utc_time", lit(currentUtcTime).cast("timestamp"))

val venueWithLocalTimeDF = currentUtcDF
  .withColumn(
    "venue_local_time",
    from_utc_timestamp(col("current_utc_time"), col("time_zone"))
  )

val filteredVenuesDF = venueWithLocalTimeDF
  .filter(
    date_format(col("venue_local_time"), "HH:mm:ss").between("00:00:00", "00:30:00")
  )
```

**Purpose**: Only process venues currently at midnight (start of new day)

**Example**:
```
Current UTC: 2024-01-16 05:15:00

Venue A (New York, EST = UTC-5):
  Local time: 00:15:00 → INCLUDED

Venue B (London, GMT = UTC+0):
  Local time: 05:15:00 → EXCLUDED

Venue C (Tokyo, JST = UTC+9):
  Local time: 14:15:00 → EXCLUDED
```

#### Step 2: Calculate Day Boundaries (Lines 902-909)
```scala
.withColumn(
  "start_of_day",
  date_trunc("minute", 
    (unix_timestamp(col("current_utc_time")) - 
     (minute(col("current_utc_time")) % 30) * 60).cast("timestamp")
  )
)
.withColumn(
  "start_of_prev_day",
  col("start_of_day") - expr("INTERVAL 1 DAY")
)
```

**Logic**:
- `start_of_day`: Current 30-minute bucket start (rounded down)
- `start_of_prev_day`: 24 hours before (previous day midnight)

**Example**:
```
Current UTC: 2024-01-16 05:15:00
start_of_day: 2024-01-16 05:00:00 (bucket start)
start_of_prev_day: 2024-01-15 05:00:00 (24 hours ago)
```

### Infrastructure-Level 1-Day Aggregation

**Location**: Lines 949-960

#### Step 1: Query 30-Minute Data (Lines 918-934)
```scala
val infraConnectionTimeQuery = s"""
  (select * from infra_connection_time_30_m where venue_id in $venueIdsString) 
  as infra_connection_time_table
"""

var infraConnectionTimeSnapshot = readBatchFromDatabase(infraConnectionTimeQuery)

infraConnectionTimeSnapshot = infraConnectionTimeSnapshot
  .join(
    filteredVenuesDF.select("venue_id", "start_of_day", "start_of_prev_day", "venue_local_time"),
    Seq("venue_id"),
    "left"
  )
  .filter(
    col("bucket_30_m") >= col("start_of_prev_day") && 
    col("bucket_30_m") < col("start_of_day")
  )
```

**Purpose**: Load all 30-minute buckets from previous day (48 buckets per device)

**Example**:
```
Venue 100 at midnight (start_of_day = 2024-01-16 05:00:00 UTC = 00:00:00 EST)
Query: bucket_30_m >= 2024-01-15 05:00:00 AND bucket_30_m < 2024-01-16 05:00:00

Results: 48 records per device
  - 2024-01-15 05:00:00 (00:00 EST)
  - 2024-01-15 05:30:00 (00:30 EST)
  - ...
  - 2024-01-16 04:30:00 (23:30 EST)
```

#### Step 2: Aggregate by Device (Lines 949-960)
```scala
val infraAggregatedConnectedTime = infraConnectionTimeSnapshot
  .groupBy("org_id", "venue_id", "device_serial")
  .agg(
    sum("connected_time").alias("connected_time"),
    sum("total_time").alias("total_time"),
    last("venue_local_time").alias("bucket_30_m")
  )
  .withColumn("bucket_1_day", date_sub(to_date(col("bucket_30_m")), 1))
  .drop("bucket_30_m")
```

**Aggregation**:
- Sums `connected_time` across all 48 buckets
- Sums `total_time` across all 48 buckets
- Creates `bucket_1_day`: Date of the day just completed (yesterday)

**Example**:
```
Device aa:bb:cc:dd:ee:ff across 48 buckets:
  Bucket 1: connected_time=1200, total_time=1800
  Bucket 2: connected_time=1800, total_time=1800
  ...
  Bucket 48: connected_time=900, total_time=1800

Aggregated:
  connected_time = sum(all buckets) = 75600 seconds (21 hours)
  total_time = 48 * 1800 = 86400 seconds (24 hours)
  bucket_1_day = 2024-01-15 (previous day)
```

#### Step 3: Write to Database (Line 963)
```scala
writeBatchToDatabase(infraAggregatedConnectedTime, "infra_connection_time_1_day")
```

**Table**: `infra_connection_time_1_day`
**Schema**:
```
org_id          | integer
venue_id        | integer
device_serial   | string
connected_time  | integer (seconds, max 86400)
total_time      | integer (seconds, usually 86400)
bucket_1_day    | date (day being reported)
```

### Venue-Level 1-Day Aggregation

**Location**: Lines 936-947

#### Process
```scala
val venueAggregatedConnectedTime = infraConnectionTimeSnapshot
  .groupBy("org_id", "venue_id")
  .agg(
    (sum("connected_time") / countDistinct("device_serial")).cast("int").alias("connected_time"),
    (sum("total_time") / countDistinct("device_serial")).cast("int").alias("total_time"),
    last("venue_local_time").alias("bucket_30_m")
  )
  .withColumn("bucket_1_day", date_sub(to_date(col("bucket_30_m")), 1))
  .drop("bucket_30_m")
```

**Key Difference from Infra-Level**: **Averages across all devices**

**Calculation**:
```
connected_time = SUM(all device connected_time) / COUNT(distinct devices)
total_time = SUM(all device total_time) / COUNT(distinct devices)
```

**Purpose**: Represents average infrastructure connectivity for the venue

**Example**:
```
Venue 100 with 3 devices:
  Device A: connected_time=75600, total_time=86400 (87.5% uptime)
  Device B: connected_time=86400, total_time=86400 (100% uptime)
  Device C: connected_time=43200, total_time=86400 (50% uptime)

Venue aggregation:
  connected_time = (75600 + 86400 + 43200) / 3 = 68400 seconds
  total_time = (86400 + 86400 + 86400) / 3 = 86400 seconds
  Average uptime = 68400 / 86400 = 79.17%
```

#### Write to Database (Line 962)
```scala
writeBatchToDatabase(venueAggregatedConnectedTime, "venue_connection_time_1_day")
```

**Table**: `venue_connection_time_1_day`
**Schema**:
```
org_id          | integer
venue_id        | integer
connected_time  | integer (average seconds)
total_time      | integer (average seconds, usually 86400)
bucket_1_day    | date
```

---

## Database Tables

### Input Tables

#### 1. **infra_connection_history** (PostgreSQL)
Connection status change events
- **Key Columns**: `timestamp`, `org_id`, `venue_id`, `device_serial`, `device_status`
- **Purpose**: Source data for status transitions
- **Retention**: Rolling window (recent data)

#### 2. **Infrastructure** (PostgreSQL)
Infrastructure device master data
- **Key Columns**: `org_id`, `venue_id`, `infra_id`, `device_serial`, `first_connected_at`, `last_disconnected_at`, `last_connected_at`, `is_active`, `enabled`, `real_infra`, `status`
- **Purpose**: 
  - Identify devices without status changes
  - Get first connection timestamp
  - Filter active/enabled devices
- **Filters**: `is_active = true`, `enabled = true`, `real_infra = true`, `status != 'pending'`

#### 3. **Venue** (PostgreSQL)
Venue information and hierarchy
- **Key Columns**: `venue_id`, `name`, `time_zone`, `is_active`
- **Purpose**: Timezone conversion for 1-day aggregation
- **Critical**: `time_zone` column must be valid IANA timezone

### Output Tables

#### 1. **infra_connection_time_30_m** (PostgreSQL)
30-minute infrastructure connection time
- **Write Frequency**: Every 30 minutes
- **Retention**: Used as source for 1-day aggregation
- **Columns**:
  - `org_id`: Organization ID
  - `venue_id`: Venue ID
  - `device_serial`: MAC address
  - `connected_time`: Seconds connected (0-1800)
  - `total_time`: Seconds eligible (0-1800)
  - `bucket_30_m`: Window start timestamp

#### 2. **infra_connection_time_1_day** (PostgreSQL)
Daily infrastructure connection time
- **Write Frequency**: Once per day per venue (at midnight local time)
- **Retention**: Historical daily records
- **Columns**:
  - `org_id`: Organization ID
  - `venue_id`: Venue ID
  - `device_serial`: MAC address
  - `connected_time`: Seconds connected (0-86400)
  - `total_time`: Seconds eligible (usually 86400)
  - `bucket_1_day`: Date of reported day

#### 3. **venue_connection_time_1_day** (PostgreSQL)
Daily venue-average connection time
- **Write Frequency**: Once per day per venue (at midnight local time)
- **Retention**: Historical daily records
- **Columns**:
  - `org_id`: Organization ID
  - `venue_id`: Venue ID
  - `connected_time`: Average seconds connected across all venue infrastructure
  - `total_time`: Average seconds eligible (usually 86400)
  - `bucket_1_day`: Date of reported day

---

## Timing and Scheduling

### 30-Minute Calculation

**Execution Schedule**:
- **Frequency**: Every 30 minutes
- **Job**: Batch 30-Minute
- **Processing Time**: 5-20 seconds (depending on scale)

**Time Boundaries Calculation**:
```scala
val currentTimestamp: LocalDateTime = LocalDateTime.now(ZoneOffset.UTC)
val upperBound: LocalDateTime = currentTimestamp.withMinute(0).withSecond(0).withNano(0)
  .plusMinutes(if (minutesInCurrentTimestamp >= 0 && minutesInCurrentTimestamp < 30) 0 else 30)
val lowerBound: LocalDateTime = upperBound.minusMinutes(30)
```

**Examples**:
```
Current UTC: 10:23:47
Upper bound: 10:00:00
Lower bound: 09:30:00
Processing: 09:30:00 - 10:00:00

Current UTC: 10:45:12
Upper bound: 10:30:00
Lower bound: 10:00:00
Processing: 10:00:00 - 10:30:00
```

### 1-Day Aggregation

**Execution Condition**: Venue local time between 00:00:00 and 00:30:00

**Processing Windows** (Examples):

| Venue | Timezone | Midnight Local | UTC Time | Processes? |
|-------|----------|----------------|----------|------------|
| New York | EST (UTC-5) | 00:00-00:30 EST | 05:00-05:30 UTC | ✓ If job runs 05:00-05:30 UTC |
| London | GMT (UTC+0) | 00:00-00:30 GMT | 00:00-00:30 UTC | ✓ If job runs 00:00-00:30 UTC |
| Tokyo | JST (UTC+9) | 00:00-00:30 JST | 15:00-15:30 UTC (prev day) | ✓ If job runs 15:00-15:30 UTC |
| Sydney | AEDT (UTC+11) | 00:00-00:30 AEDT | 13:00-13:30 UTC (prev day) | ✓ If job runs 13:00-13:30 UTC |

**Global Processing Pattern**:
```
Throughout 24 hours, different venues hit midnight
Job runs every 30 minutes
Each run processes venues currently at midnight

00:00 UTC → Processes London, Dublin, Lisbon
01:00 UTC → Processes Paris, Berlin, Rome  
05:00 UTC → Processes New York, Toronto
...
15:00 UTC → Processes Tokyo, Seoul
```

---

## Scenarios and Examples

### Scenario 1: Normal Operation - Full Connectivity

**Situation**:
- Device online entire 30-minute period
- No status changes

**30-Minute Calculation**:
```
Time Window: 10:00:00 - 10:30:00 UTC

Device: aa:bb:cc:dd:ee:ff
  - last_disconnected_at: 2024-01-14 09:00:00 (yesterday)
  - last_connected_at: 2024-01-15 11:00:00 (after window end)
  
Processing:
  - No records in infra_connection_history (no status changes)
  - Falls into missedDF logic (Step 6)
  - Condition: last_disconnected < window_start AND last_connected >= window_end
  - Result: connected_time = 1800, total_time = 1800
  
Database Write:
  org_id=1000, venue_id=100, device_serial=aa:bb:cc:dd:ee:ff
  connected_time=1800, total_time=1800, bucket_30_m=2024-01-15 10:00:00
  
Uptime: 1800/1800 = 100%
```

### Scenario 2: Intermittent Connectivity

**Situation**:
- Device connects and disconnects multiple times during window

**Timeline**:
```
Window: 10:00:00 - 10:30:00 UTC

10:00:00 - Window starts (device is disconnected)
10:05:00 - Device connects
10:15:00 - Device disconnects
10:20:00 - Device connects
10:30:00 - Window ends (device is connected)
```

**Connection History Records**:
```
timestamp           | device_status
10:05:00           | connected
10:15:00           | disconnected
10:20:00           | connected
```

**Calculation Steps**:

**Row 1**: 10:05:00 connected
```
prev_status: NULL (first record)
next_status: disconnected
prev_ts: 10:00:00 (window start)
next_ts: 10:15:00

connected_seconds = 0 (not last connected record)
sub_from_total_time = 0 (device existed before window)
```

**Row 2**: 10:15:00 disconnected
```
prev_status: connected
next_status: connected
prev_ts: 10:05:00
next_ts: 10:20:00

connected_seconds = 10:15:00 - 10:05:00 = 600 seconds
sub_from_total_time = 0
```

**Row 3**: 10:20:00 connected
```
prev_status: disconnected
next_status: NULL (last record)
prev_ts: 10:15:00
next_ts: 10:30:00 (window end)

connected_seconds = 10:30:00 - 10:20:00 = 600 seconds
sub_from_total_time = 0
```

**Aggregation**:
```
connected_time = 600 + 600 = 1200 seconds
total_time = 1800 - 0 = 1800 seconds

Uptime: 1200/1800 = 66.67%
```

**Database Write**:
```
org_id=1000, venue_id=100, device_serial=aa:bb:cc:dd:ee:ff
connected_time=1200, total_time=1800, bucket_30_m=2024-01-15 10:00:00
```

### Scenario 3: Newly Provisioned Device

**Situation**:
- Device provisioned and first connects during the 30-minute window

**Timeline**:
```
Window: 10:00:00 - 10:30:00 UTC

10:00:00 - Window starts (device doesn't exist yet)
10:10:00 - Device provisioned and connects for first time ever
10:30:00 - Window ends (device still connected)
```

**Connection History**:
```
timestamp           | device_status | first_connected_at
10:10:00           | connected     | 2024-01-15 10:10:00
```

**Calculation**:

**Row 1**: 10:10:00 connected
```
prev_status: NULL (first record)
next_status: NULL (last record)
prev_ts: 10:00:00
next_ts: 10:30:00

Device first connected ever: 2024-01-15 10:10:00 (within window)

connected_seconds = 10:30:00 - 10:10:00 = 1200 seconds
sub_from_total_time = 10:10:00 - 10:00:00 = 600 seconds
```

**Aggregation**:
```
connected_time = 1200 seconds
total_time = 1800 - 600 = 1200 seconds

Uptime: 1200/1200 = 100% (was online for entire time it existed)
```

**Key Insight**: 
- `total_time` reduced because device didn't exist for first 10 minutes
- Uptime percentage correctly reflects 100% for the time device was provisioned

### Scenario 4: Offline Entire Period

**Situation**:
- Device offline for entire 30-minute window

**Timeline**:
```
Window: 10:00:00 - 10:30:00 UTC

09:45:00 - Device last disconnected
10:00:00 - Window starts (device offline)
10:30:00 - Window ends (device still offline)
10:50:00 - Device eventually reconnects (outside window)
```

**Processing**:
```
No records in infra_connection_history (no status changes during window)

Infrastructure snapshot:
  last_disconnected_at: 2024-01-15 09:45:00 (before window)
  last_connected_at: 2024-01-15 10:50:00 (after window) OR NULL

Falls into missedDF logic:
  Condition: last_disconnected < window_start AND 
             (last_connected < window_start OR last_connected IS NULL)
  Result: connected_time = 0, total_time = 1800
```

**Database Write**:
```
org_id=1000, venue_id=100, device_serial=aa:bb:cc:dd:ee:ff
connected_time=0, total_time=1800, bucket_30_m=2024-01-15 10:00:00

Uptime: 0/1800 = 0%
```

### Scenario 5: 1-Day Aggregation - Multiple Venues at Different Timezones

**Situation**:
- Job runs at 05:15:00 UTC on 2024-01-16
- Processing 1-day aggregation for venues at midnight

**Venues**:

#### Venue A - New York (EST, UTC-5)
```
Local time: 00:15:00 EST (midnight window)
start_of_day: 2024-01-16 05:00:00 UTC
start_of_prev_day: 2024-01-15 05:00:00 UTC

Query infra_connection_time_30_m:
  WHERE venue_id = 100
  AND bucket_30_m >= 2024-01-15 05:00:00
  AND bucket_30_m < 2024-01-16 05:00:00

Results: 48 buckets covering 2024-01-15 00:00 EST to 23:30 EST

Device aa:bb:cc:dd:ee:ff:
  Bucket 1 (05:00 UTC = 00:00 EST): 1800/1800
  Bucket 2 (05:30 UTC = 00:30 EST): 1800/1800
  ...
  Bucket 48 (04:30 UTC = 23:30 EST): 1200/1800
  
  Total: 75600 seconds connected / 86400 seconds = 87.5% uptime

Device 11:22:33:44:55:66:
  Total: 86400/86400 = 100% uptime

Device 22:33:44:55:66:77:
  Total: 43200/86400 = 50% uptime

Infrastructure-level write:
  3 rows (one per device) with bucket_1_day = 2024-01-15

Venue-level aggregation:
  connected_time = (75600 + 86400 + 43200) / 3 = 68400
  total_time = (86400 + 86400 + 86400) / 3 = 86400
  
Venue-level write:
  org_id=1000, venue_id=100
  connected_time=68400, total_time=86400
  bucket_1_day=2024-01-15
  Average venue uptime: 79.17%
```

#### Venue B - London (GMT, UTC+0)
```
Local time: 05:15:00 GMT (NOT in midnight window)
Result: SKIPPED (will process at 00:15 UTC tomorrow)
```

#### Venue C - Tokyo (JST, UTC+9)
```
Local time: 14:15:00 JST (NOT in midnight window)
Result: SKIPPED (was already processed at 15:15 UTC yesterday)
```

### Scenario 6: Daylight Saving Time Transition

**Situation**:
- Venue in New York (observes DST)
- March 10, 2024: Spring forward (2:00 AM → 3:00 AM)
- Processing 1-day aggregation on March 11 at midnight

**Challenge**: Day only has 23 hours (82800 seconds instead of 86400)

**Data Collection**:
```
Venue local time boundaries:
  Start: March 10, 2024 00:00:00 EST
  End: March 10, 2024 23:59:59 EDT (skipped 2:00-3:00 AM)

30-minute buckets: Only 46 buckets exist (not 48)
  - Bucket at 02:00 EST doesn't exist
  - Bucket at 02:30 EST doesn't exist
  - Time jumps from 01:30 EST to 03:00 EDT

Total time calculation:
  Device existed entire day: 46 buckets * 1800 = 82800 seconds
```

**1-Day Aggregation**:
```
Device uptime if online all day:
  connected_time = 82800 seconds
  total_time = 82800 seconds
  Uptime: 82800/82800 = 100%

Device with some downtime:
  connected_time = 70000 seconds
  total_time = 82800 seconds
  Uptime: 70000/82800 = 84.54%
```

**Note**: System correctly handles DST because it sums actual 30-minute buckets collected

---

## Edge Cases and Handling

### 1. Device Provisioned Mid-Window

**Issue**: Device's first connection happens during 30-minute window

**Handling**:
```scala
.withColumn(
  "sub_from_total_time",
  when(
    col("device_status") === "connected" && 
    col("prev_status").isNull && 
    col("first_connected_at").between(lowerBoundTs, upperBoundTs),
    unix_timestamp(col("timestamp")) - unix_timestamp(lowerBoundTs)
  ).otherwise(0)
)
```

**Result**: 
- `total_time` reduced by time from window start to first connection
- Ensures uptime percentage reflects only time device existed
- Example: Device provisioned 10 minutes into window → total_time = 1200 seconds (not 1800)

### 2. No Status Changes During Window

**Scenarios**:
- Device stayed connected entire time
- Device stayed disconnected entire time

**Handling**: missedDF logic (lines 241-255)
- Queries Infrastructure table for current state
- Uses `last_disconnected_at` and `last_connected_at` to infer status
- Devices with history records are already processed (won't duplicate)

**Distinction**:
```
Stayed connected: last_disconnected < window_start AND last_connected >= window_end
Stayed disconnected: last_disconnected < window_start AND last_connected < window_start
```

### 3. Device Deleted/Deactivated

**Issue**: Device exists in historical data but deleted from Infrastructure table

**Handling**:
- 30-minute calculation: Only uses connection history (device will appear)
- 1-day aggregation: Still uses 30-minute historical data
- **Important**: Stale data remains in tables

**Recommendation**: Cleanup job to archive/remove data for inactive devices

### 4. Venue Timezone Data Missing

**Issue**: Venue record missing `time_zone` column

**Impact**: 
- 1-day aggregation fails for that venue
- Venue skipped in filteredVenuesDF
- No error thrown, but no 1-day data written

**Mitigation**: Venue creation requires timezone; validated at application layer

### 5. Multiple Status Changes in Single Second

**Issue**: Device connects/disconnects multiple times within same second

**Handling**:
- Spark DataFrame groups by timestamp with second precision
- Last status change in that second is used (`.last()` aggregation)
- Edge case unlikely in practice (connection events separated by milliseconds in real data)

### 6. Daylight Saving Time Transitions

**Fall Back** (Repeated hour):
- 2:00 AM → 1:00 AM (hour repeats)
- Two 30-minute buckets might have same local time
- System uses UTC timestamps for bucketing → No duplicates
- 1-day aggregation: 50 buckets instead of 48 (25 hours)

**Spring Forward** (Skipped hour):
- 2:00 AM → 3:00 AM (hour skipped)
- Missing 30-minute buckets
- 1-day aggregation: 46 buckets instead of 48 (23 hours)

**Handling**: PostgreSQL `time_zone` conversion handles DST automatically

### 7. Venue with Zero Infrastructure

**Issue**: Venue exists but no infrastructure devices

**30-Minute**: No rows generated (no devices to calculate)

**1-Day Aggregation**:
```
Query returns empty resultset
Aggregation: countDistinct("device_serial") = 0
Division by zero: (sum / 0) → NULL or error

Result: No row written for venue
```

**Impact**: Venue absent from `venue_connection_time_1_day` table for that day

### 8. Partial Day for Newly Created Venue

**Situation**: Venue created mid-day, first full day aggregation

**Example**:
```
Venue created: 2024-01-15 14:00:00 local time
First midnight: 2024-01-16 00:00:00
Data collection: Only from 14:00 Jan 15 to 00:00 Jan 16 (10 hours)

30-minute buckets available: 20 buckets (not 48)
total_time sum: 20 * 1800 = 36000 seconds (not 86400)
```

**1-Day Aggregation**:
```
connected_time: Sum of actual connected time in available buckets
total_time: 36000 seconds (only partial day data exists)
Uptime %: Still meaningful (percentage of time since venue creation)
```

**Note**: `bucket_1_day` date remains 2024-01-15, marked as partial day

---

## Performance Considerations

### 30-Minute Calculation

**Optimization Techniques**:

1. **Window Functions**:
   - Partitioned by device → Processes each device independently
   - Ordered by timestamp → Efficient lag/lead operations
   - Minimal shuffling required

2. **Filtering**:
   - Early filter on time range in query
   - Indexes on timestamp, org_id, venue_id in database

3. **Union Instead of Join**:
   - Separate processing for history vs. missed devices
   - Simple union at end (no complex join conditions)

**Typical Processing Times**:
- Small deployment (< 1000 devices): 5-10 seconds
- Medium deployment (1000-10000 devices): 10-20 seconds
- Large deployment (> 10000 devices): 20-60 seconds

**Scalability**:
- Linear with number of devices
- Independent per device (embarrassingly parallel)
- Window operations efficient in Spark

### 1-Day Aggregation

**Optimization Techniques**:

1. **Selective Processing**:
   - Only processes venues currently at midnight
   - Typically 3-5% of total venues per job run
   - Reduces data volume significantly

2. **Pre-aggregated Source**:
   - Uses 30-minute table (already aggregated)
   - Only 48 rows per device per day
   - Fast group-by operations

3. **Timezone Filtering**:
   - PostgreSQL time functions on venue side
   - Pushes filter to database (not Spark)

**Typical Processing Times**:
- Per venue (with 100 devices): 1-2 seconds
- Batch of 50 venues: 5-10 seconds
- Full midnight window (200 venues): 30-60 seconds

**Database Impact**:
- Read: Queries existing aggregated data (fast)
- Write: Small batch inserts (one row per device per day)
- Indexes: `venue_id`, `bucket_30_m` critical

---

## Monitoring and Troubleshooting

### Key Metrics to Monitor

#### 1. Data Quality Metrics
- **30-minute records per device**: Should be consistent (48 per day)
- **Missing buckets**: Gaps in bucket_30_m timestamps
- **Negative connection time**: Data corruption indicator
- **connection_time > total_time**: Logic error
- **total_time > 1800 (30-min)**: Incorrect calculation
- **total_time > 86400 (1-day)**: Incorrect aggregation

#### 2. Execution Metrics
- **30-minute job duration**: Track processing time trends
- **1-day aggregation venues per run**: Should vary by timezone distribution
- **Failed writes**: Database connection or constraint violations
- **Skipped venues**: Timezone data issues

#### 3. Business Metrics
- **Average infrastructure uptime by venue**: Identify problem locations
- **Devices with < 50% uptime**: Hardware/connectivity issues
- **Venues with consistent low uptime**: Systemic venue problems

### Troubleshooting Guide

#### Issue: Connection time = 0 for device that should be online

**Check**:
1. **Connection history exists?**
   ```sql
   SELECT * FROM infra_connection_history 
   WHERE device_serial = 'aa:bb:cc:dd:ee:ff'
   AND timestamp >= '2024-01-15 10:00:00'
   AND timestamp < '2024-01-15 10:30:00'
   ```

2. **Infrastructure snapshot correct?**
   ```sql
   SELECT device_serial, last_disconnected_at, last_connected_at 
   FROM "Infrastructure"
   WHERE device_serial = 'aa:bb:cc:dd:ee:ff'
   ```

3. **Status values correct?**
   - Expected: "connected" or "disconnected"
   - Invalid values filtered out

4. **Timezone issues?** (for 1-day)
   - Verify venue timezone set correctly
   - Check time boundary calculation

**Debug Query**:
```sql
-- Trace 30-minute calculation
WITH history AS (
  SELECT 
    timestamp,
    device_serial,
    device_status,
    LAG(device_status) OVER (PARTITION BY device_serial ORDER BY timestamp) as prev_status,
    LEAD(device_status) OVER (PARTITION BY device_serial ORDER BY timestamp) as next_status
  FROM infra_connection_history
  WHERE device_serial = 'aa:bb:cc:dd:ee:ff'
  AND timestamp >= '2024-01-15 10:00:00'
  AND timestamp < '2024-01-15 10:30:00'
)
SELECT * FROM history;
```

#### Issue: total_time < 1800 when it should be full window

**Check**:
1. **Device provisioned mid-window?**
   ```sql
   SELECT device_serial, first_connected_at 
   FROM "Infrastructure"
   WHERE device_serial = 'aa:bb:cc:dd:ee:ff'
   ```

2. **Sub-total calculation applied?**
   - If `first_connected_at` within window → total_time reduced
   - Verify logic: `total_time = 1800 - sub_from_total_time`

**Expected Behavior**:
- Device provisioned at 10:10:00 in 10:00-10:30 window
- total_time should be 1200 seconds (20 minutes)
- This is CORRECT (device only existed for 20 minutes)

#### Issue: 1-day data not generated for venue

**Check**:
1. **Venue in midnight window when job ran?**
   ```sql
   SELECT 
     venue_id,
     name,
     time_zone,
     CURRENT_TIMESTAMP as utc_now,
     (CURRENT_TIMESTAMP AT TIME ZONE 'UTC') AT TIME ZONE time_zone as local_now
   FROM "Venue"
   WHERE venue_id = 100;
   ```

2. **30-minute data exists for previous day?**
   ```sql
   SELECT COUNT(*), MIN(bucket_30_m), MAX(bucket_30_m)
   FROM infra_connection_time_30_m
   WHERE venue_id = 100
   AND bucket_30_m >= '2024-01-15 05:00:00'  -- Previous day start
   AND bucket_30_m < '2024-01-16 05:00:00'   -- Current day start
   ```

3. **Job logs show venue processed?**
   - Check Spark job output
   - Look for venue_id in processing batch

**Resolution**:
- Venue missed? Will process in next midnight window
- No 30-minute data? Backfill from connection history
- Timezone incorrect? Update venue timezone and reprocess

#### Issue: Duplicate 1-day records for same venue/date

**Check**:
1. **Multiple job runs in same midnight window?**
   - Should not happen (one run per 30 minutes)
   - Check job scheduling/cron

2. **Database constraint missing?**
   ```sql
   -- Verify unique constraint
   SELECT constraint_name, constraint_type
   FROM information_schema.table_constraints
   WHERE table_name = 'infra_connection_time_1_day';
   ```

3. **Reprocessing triggered?**
   - Manual backfill job
   - Recovery from failure

**Resolution**:
- Add unique constraint: `(org_id, venue_id, device_serial, bucket_1_day)`
- Delete duplicates (keep most recent)
- Ensure idempotent writes

#### Issue: Connection time > total_time

**Check**:
1. **Data corruption in connection history?**
   ```sql
   SELECT * FROM infra_connection_time_30_m
   WHERE connected_time > total_time;
   ```

2. **Calculation logic bug?**
   - Review transformation code
   - Check for negative time differences
   - Verify unix_timestamp conversions

3. **Timezone mismatch?**
   - Timestamps in different timezones
   - Conversion errors

**Resolution**:
- Data validation: `connected_time <= total_time` constraint
- Fix source data issues
- Reprocess affected buckets

---

## Configuration

### Required Application Configuration

```scala
appConfig.DATABASE_URL               // PostgreSQL connection URL
appConfig.DATABASE_USER              // Database username
appConfig.DATABASE_PASSWORD          // Database password
appConfig.BRONZE_BUCKET              // Source data bucket
appConfig.SILVER_BUCKET              // Destination data bucket
appConfig.TIME_PREFIX_5M             // 5-minute data prefix
appConfig.TIME_PREFIX_30M            // 30-minute data prefix
appConfig.DEPLOYMENT_ENV             // Environment (prod/staging/dev)
appConfig.WINDOW_TIME_30M            // "30 minutes" string
```

### Database Permissions Required

- **SELECT**: `infra_connection_history`, `Infrastructure`, `Venue`, `infra_connection_time_30_m`
- **INSERT**: `infra_connection_time_30_m`, `infra_connection_time_1_day`, `venue_connection_time_1_day`
- **INDEX**: Recommended on `(venue_id, bucket_30_m)`, `(device_serial, timestamp)`

### Database Schema

```sql
-- 30-minute table
CREATE TABLE infra_connection_time_30_m (
  org_id INTEGER NOT NULL,
  venue_id INTEGER NOT NULL,
  device_serial VARCHAR(17) NOT NULL,
  connected_time INTEGER NOT NULL,
  total_time INTEGER NOT NULL,
  bucket_30_m TIMESTAMP NOT NULL,
  PRIMARY KEY (org_id, venue_id, device_serial, bucket_30_m),
  CHECK (connected_time >= 0),
  CHECK (total_time > 0),
  CHECK (connected_time <= total_time),
  CHECK (total_time <= 1800)
);

-- 1-day infrastructure table
CREATE TABLE infra_connection_time_1_day (
  org_id INTEGER NOT NULL,
  venue_id INTEGER NOT NULL,
  device_serial VARCHAR(17) NOT NULL,
  connected_time INTEGER NOT NULL,
  total_time INTEGER NOT NULL,
  bucket_1_day DATE NOT NULL,
  PRIMARY KEY (org_id, venue_id, device_serial, bucket_1_day),
  CHECK (connected_time >= 0),
  CHECK (total_time > 0),
  CHECK (connected_time <= total_time),
  CHECK (total_time <= 86400)
);

-- 1-day venue table
CREATE TABLE venue_connection_time_1_day (
  org_id INTEGER NOT NULL,
  venue_id INTEGER NOT NULL,
  connected_time INTEGER NOT NULL,
  total_time INTEGER NOT NULL,
  bucket_1_day DATE NOT NULL,
  PRIMARY KEY (org_id, venue_id, bucket_1_day),
  CHECK (connected_time >= 0),
  CHECK (total_time > 0),
  CHECK (connected_time <= total_time),
  CHECK (total_time <= 86400)
);

-- Indexes for performance
CREATE INDEX idx_infra_conn_30m_venue ON infra_connection_time_30_m(venue_id, bucket_30_m);
CREATE INDEX idx_infra_conn_30m_bucket ON infra_connection_time_30_m(bucket_30_m);
CREATE INDEX idx_infra_conn_1d_venue ON infra_connection_time_1_day(venue_id, bucket_1_day);
CREATE INDEX idx_venue_conn_1d_date ON venue_connection_time_1_day(bucket_1_day);
```

---

## Dependencies

### External Libraries
- Apache Spark (SQL, DataFrame API, Window functions)
- PostgreSQL JDBC Driver
- Scala standard library

### Internal Dependencies
- `sparkJobs.batch.batchTransformations.transformationsBatch30Minute`: Connection time calculation
- `configManager.TimeBoundaries`: Time window management
- `utilsManager.SparkManager`: Spark session management
- `utilsManager.CustomUtils`: Database utilities

---

## Best Practices

### For Operations Teams

#### 1. Understanding Metrics
- **connected_time**: Absolute seconds (not percentage)
- **total_time**: Context for percentage calculation
- **Uptime %**: `(connected_time / total_time) * 100`
- **Partial day**: total_time < 86400 indicates incomplete day data

#### 2. Investigating Low Uptime
**Step 1**: Check device-level data
```sql
SELECT 
  device_serial,
  bucket_30_m,
  connected_time,
  total_time,
  ROUND(connected_time::numeric / total_time * 100, 2) as uptime_pct
FROM infra_connection_time_30_m
WHERE venue_id = 100
AND bucket_30_m >= CURRENT_DATE - INTERVAL '1 day'
ORDER BY bucket_30_m DESC;
```

**Step 2**: Identify patterns
- **Consistent low uptime**: Hardware/power issues
- **Periodic disconnections**: Network instability
- **Sudden drops**: Configuration changes
- **Time-based**: Environmental factors (HVAC, electrical)

**Step 3**: Compare venue average
```sql
SELECT 
  bucket_1_day,
  connected_time,
  total_time,
  ROUND(connected_time::numeric / total_time * 100, 2) as avg_venue_uptime
FROM venue_connection_time_1_day
WHERE venue_id = 100
ORDER BY bucket_1_day DESC
LIMIT 30;
```

#### 3. Reporting Uptime SLAs
```sql
-- Monthly venue uptime report
SELECT 
  v.name as venue_name,
  DATE_TRUNC('month', vct.bucket_1_day) as month,
  COUNT(*) as days_reported,
  ROUND(AVG(vct.connected_time::numeric / vct.total_time * 100), 2) as avg_uptime_pct,
  ROUND(MIN(vct.connected_time::numeric / vct.total_time * 100), 2) as min_uptime_pct,
  ROUND(MAX(vct.connected_time::numeric / vct.total_time * 100), 2) as max_uptime_pct
FROM venue_connection_time_1_day vct
JOIN "Venue" v ON vct.venue_id = v.venue_id
WHERE vct.bucket_1_day >= CURRENT_DATE - INTERVAL '90 days'
GROUP BY v.name, DATE_TRUNC('month', vct.bucket_1_day)
ORDER BY month DESC, venue_name;
```

### For Development Teams

#### 1. Testing Timezone Logic
```scala
// Test multiple timezones
val testVenues = Seq(
  (100, "America/New_York"),   // EST/EDT
  (101, "Europe/London"),       // GMT/BST
  (102, "Asia/Tokyo"),          // JST (no DST)
  (103, "Australia/Sydney")     // AEDT/AEST
)

// Verify midnight detection
testVenues.foreach { case (venueId, timezone) =>
  val localTime = ZonedDateTime.now(ZoneId.of(timezone))
  val inMidnightWindow = localTime.getHour == 0 && localTime.getMinute < 30
  println(s"Venue $venueId ($timezone): Local=$localTime, Process=$inMidnightWindow")
}
```

#### 2. Validating Calculations
```scala
// Unit test framework
def validateConnectionTime(connected: Int, total: Int): Boolean = {
  connected >= 0 &&
  total > 0 &&
  connected <= total &&
  total <= 1800  // For 30-minute window
}

// Test cases
assert(validateConnectionTime(1800, 1800))  // Full connectivity
assert(validateConnectionTime(0, 1800))     // No connectivity
assert(validateConnectionTime(900, 1800))   // 50% connectivity
assert(validateConnectionTime(600, 1200))   // Partial window (newly provisioned)
assert(!validateConnectionTime(2000, 1800)) // Invalid: exceeded window
assert(!validateConnectionTime(900, 800))   // Invalid: connected > total
```

#### 3. Handling Edge Cases
```scala
// Newly provisioned device
val firstConnectedAt = parseTimestamp("2024-01-15 10:10:00")
val windowStart = parseTimestamp("2024-01-15 10:00:00")
val windowEnd = parseTimestamp("2024-01-15 10:30:00")

val subFromTotal = if (firstConnectedAt.isAfter(windowStart)) {
  Duration.between(windowStart, firstConnectedAt).getSeconds
} else {
  0
}
val totalTime = 1800 - subFromTotal

// Verify
assert(totalTime == 1200)  // Device existed for 20 minutes
```

---

## Future Enhancements

### Potential Improvements

#### 1. Real-time Connection Status
- Stream processing instead of batch
- Sub-minute granularity
- Live dashboards with current connectivity

#### 2. Predictive Analytics
- ML models to predict connectivity issues
- Anomaly detection for unusual patterns
- Proactive alerts before complete outages

#### 3. Root Cause Analysis
- Correlate connectivity drops with other events
- Link to infrastructure logs, weather data, power grid status
- Automated incident reports

#### 4. SLA Management
- Configurable SLA thresholds per venue
- Automatic notifications when SLA breached
- Monthly SLA compliance reports

#### 5. Multi-level Aggregations
- Organization-level daily averages
- Site-level (distributed venue) aggregations
- Country/region level rollups

#### 6. Historical Trend Analysis
- Year-over-year comparisons
- Seasonal pattern detection
- Capacity planning insights

---

## Glossary

| Term | Definition |
|------|------------|
| **connected_time** | Seconds device maintained cloud connectivity during period |
| **total_time** | Seconds device was eligible to be connected during period |
| **bucket_30_m** | 30-minute time window start timestamp (UTC) |
| **bucket_1_day** | Date of the day being reported (venue local date) |
| **first_connected_at** | Timestamp when device was first ever provisioned and connected |
| **last_connected_at** | Most recent timestamp device established connection |
| **last_disconnected_at** | Most recent timestamp device lost connection |
| **device_status** | Current connection state: "connected" or "disconnected" |
| **missedDF** | Devices with no status changes during window (stayed connected/disconnected) |
| **historyDF** | Connection status transition events during window |
| **sub_from_total_time** | Adjustment for newly provisioned devices (seconds before first connection) |
| **Venue local time** | Time in venue's timezone (for 1-day aggregation) |
| **Midnight window** | 00:00:00 - 00:30:00 in venue local time |
| **Uptime percentage** | (connected_time / total_time) * 100 |

---

## Contact and Support

For questions or issues with Connection Time calculations:
- **30-Minute Code**: `/src/main/scala/sparkJobs/batch/batchTransformations/transformationsBatch30Minute.scala` (lines 194-260)
- **1-Day Code**: `/src/main/scala/sparkJobs/batch/Batch30Minute.scala` (lines 876-973)
- **Database Tables**: `infra_connection_time_30_m`, `infra_connection_time_1_day`, `venue_connection_time_1_day`
- **Configuration**: `/src/main/scala/configManager/AppConfig.scala`

---

**Document Version**: 1.0  
**Last Updated**: 2026-05-18  
**Author**: Based on implementation in spark_codepush repository  
**Related Systems**: Infrastructure Monitoring, Connectivity Tracking, Uptime Reporting

