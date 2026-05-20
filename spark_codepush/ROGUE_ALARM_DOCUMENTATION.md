# Rogue Alarm Documentation

## Overview

The Rogue Alarm system is a critical security feature that detects unauthorized or disconnected wireless access points (APs) that are broadcasting SSIDs within a venue. This alarm helps identify potential security threats and maintain network integrity by detecting:

1. **Category 1**: Rogue Wireless APs - Completely unauthorized APs broadcasting SSIDs
2. **Category 2**: Disconnected APs Still Broadcasting - APs that have disconnected from the cloud but are still transmitting SSIDs

---

## Alert Information

- **Alert Code**: `venue_alr_9`
- **Alert Type**: Alarm
- **Alert Impact**: Major
- **Display Names**:
  - Category 1: "Rogue Wireless AP Detected"
  - Category 2: "AP disconnected from Cloud and still transmitting SSID"

---

## Implementation Details

### Location
- **File**: `/src/main/scala/sparkJobs/batch/BatchDeltaWriter30Minute.scala`
- **Job**: Batch 30-Minute Data Pipeline
- **Execution Frequency**: Every 30 minutes

### Key Components

#### 1. Data Sources
The alarm uses multiple data sources to detect rogue APs:

- **Infrastructure Neighbour Stats** (`infra_neighbour_stats`): Contains information about nearby APs detected by infrastructure devices
- **Infrastructure BSSID Stats** (`infra_bssid_stats`): Contains BSSID information for authorized infrastructure
- **Infrastructure BSSID Mapping** (`infra_bssid_mapping`): Database table containing current BSSID assignments for each infrastructure
- **Venue State** (`Venue`): Venue information including hierarchy and state

---

## Detection Logic

### Step 1: Build Infrastructure BSSID Reference
```scala
// Lines 641-674
```

The system creates a reference dataset of all legitimate BSSIDs by:
1. Filtering infrastructure BSSID stats for valid org_id, venue_id, and infra_id
2. Handling distributed venues (parent-child relationships)
3. Grouping by organization, venue, SSID, band, and network_id
4. Collecting all legitimate BSSIDs into arrays

### Step 2: Identify Rogue APs
```scala
// Lines 678-689
```

Rogue APs are identified by:
1. Joining neighbour stats with legitimate BSSID lists
2. Filtering for BSSIDs that are NOT in the legitimate BSSID array
3. This indicates an AP is broadcasting but not in the authorized infrastructure list

### Step 3: Categorize Rogue APs
```scala
// Lines 691-744
```

The system categorizes detected rogue APs by joining with the BSSID mapping table:

**Category 1 (Rogue Wireless AP)**:
- BSSID not found in the infrastructure BSSID mapping table
- Completely unauthorized device
- `category = 1`

**Category 2 (Disconnected AP Still Broadcasting)**:
- BSSID found in mapping table but infrastructure status = "disconnected"
- Was a legitimate AP but is now offline yet still transmitting
- `category = 2`

**Category 3 (Not Alarmed)**:
- BSSID found in mapping table with status = "connected"
- Normal authorized operation
- `category = 3` (filtered out, no alarm raised)

### Step 4: Aggregate and Prepare Alarm Data
```scala
// Lines 745-776
```

For each detected rogue AP:
1. Groups by org_id, venue_id, BSSID, and category
2. Collects up to 5 reporting infrastructure devices (ranked by strongest RSSI)
3. Creates metadata payload containing:
   - BSSID of rogue AP
   - Category (1 or 2)
   - Array of reporting devices with details:
     - SSID
     - Band (2G/5G/6G)
     - Channel
     - RSSI (signal strength)
     - Reporting infrastructure ID
     - Network ID
     - Offline infrastructure ID (if applicable)

### Step 5: Venue State Validation
```scala
// Lines 773-782
```

Alarms are only raised for venues that meet all criteria:
- Valid org_id
- Valid venue_id
- Valid venue_name
- Venue state = 4 (active/production state)

---

## Alarm Raising Process

### Function: `raiseAlarms()`
**Location**: Lines 240-340

#### Process:
1. **Check for Existing Alarm**: Queries database to see if alarm already exists for the specific venue, alert_code, BSSID, and category
2. **Insert New Alarm**: If no existing alarm found, inserts into `alerts` table with:
   - org_id
   - venue_id
   - alert_type: 'alarm'
   - alert_status: 'open'
   - alert_impact: 1 (Major)
   - alert_code: 'venue_alr_9'
   - display_name: Based on category
   - metadata_payload: JSON with BSSID, category, and reporting devices
   - affected_entities: JSON with organization and venue information
3. **Send Kafka Event**: Publishes alert to Kafka topic (`CLOUD_EVENT_QUEUE_TOPIC`) with:
   - Category: "alert"
   - Alert code
   - Status: "active"
   - Timestamp
   - Full metadata

### Metadata Payload Structure:
```json
{
  "bssid": "XX:XX:XX:XX:XX:XX",
  "category": 1 or 2,
  "reported_by": [
    {
      "ssid": "Network Name",
      "band": "2G/5G/6G",
      "channel": 6,
      "rssi_avg": -45,
      "infra_id": 12345,
      "network_id": 67890,
      "offline_infra_id": 54321 (if category 2)
    }
  ]
}
```

---

## Alarm Acknowledgement Process

### Function: `ackAlarms()`
**Location**: Lines 342-423

#### When Alarms Are Acknowledged:
Alarms are automatically acknowledged when:
1. The rogue AP is no longer detected by neighbouring infrastructure
2. The BSSID no longer appears in the neighbour scan results
3. For category 2: The infrastructure comes back online and properly registers

#### Process:
1. **Query Active Alarms**: Fetches all active rogue alarms from database
2. **Find Alarms to Acknowledge**: Identifies alarms that exist in DB but not in current detection results (left anti-join)
3. **Update Database Transaction**:
   - Updates alert status to 'acknowledge'
   - Sets is_active to false
   - Inserts record into `closed_alerts` table (using upsert)
4. **Send Kafka Event**: Publishes acknowledgement to Kafka with:
   - Category: "alert_ack"
   - Status: "inactive"
   - Timestamp of acknowledgement
   - Original alarm metadata

#### Database Transaction:
```sql
with update_rows as (
  Update alerts 
  set is_active = false, 
      alert_status = 'acknowledge', 
      updated_at = now() 
  where venue_id = ? 
    and is_active = true 
    and alert_code = 'venue_alr_9' 
    and metadata_payload->>'bssid' = ?
    and metadata_payload->>'category' = ?
  returning *
)
insert into closed_alerts
select * from update_rows
on conflict (id) do update
set is_active = excluded.is_active
returning *;
```

---

## Timing and Scheduling

### Execution Schedule:
- **Frequency**: Every 30 minutes
- **Job Start Time**: Configured via `jobStartTime` parameter
- **Time Boundaries**: 
  - Upper bound: Current time rounded to nearest 30-minute mark
  - Lower bound: 30 minutes before upper bound
  - Example: If running at 10:47, processes data from 10:00 to 10:30

### Processing Windows:
1. **Data Collection Window**: 30 minutes of historical data
2. **Detection Window**: Analyzes neighbour scans from the 30-minute window
3. **Alarm Persistence**: Alarms remain active until conditions resolve

---

## Database Tables

### Input Tables:
1. **infra_neighbour_stats** (Delta Lake)
   - Contains neighbour AP scan results
   - Columns: org_id, venue_id, infra_id, ssid, band, bssid, rssi_avg, last_channel

2. **infra_bssid_mapping** (PostgreSQL)
   - Current BSSID assignments for infrastructure
   - Columns: venue_id, infra_id, mac_address, bssids_2g, bssids_5g, bssids_6g, status

3. **Infrastructure** (PostgreSQL)
   - Infrastructure device information and status
   - Used to determine if device is active, enabled, and connected

4. **Venue** (PostgreSQL)
   - Venue information including state and hierarchy
   - Only alarms for venues with state = 4 (active)

### Output Tables:
1. **alerts** (PostgreSQL)
   - Active alarms
   - Primary table for alarm management

2. **closed_alerts** (PostgreSQL)
   - Historical record of acknowledged/closed alarms
   - Maintains audit trail

---

## Kafka Integration

### Topic:
- Configuration key: `CLOUD_EVENT_QUEUE_TOPIC`

### Message Structure (Alarm Raised):
```json
{
  "id": "",
  "message": {
    "category": "alert",
    "alert_code": "venue_alr_9",
    "data": {
      "system": {},
      "payload": {
        "payload": {
          "org": {
            "id": 12345
          },
          "venue": {
            "id": 67890,
            "name": "Venue Name"
          },
          "alarm_id": 11111,
          "status": "active",
          "metadata": {
            "bssid": "XX:XX:XX:XX:XX:XX",
            "category": 1,
            "reported_by": [...]
          }
        },
        "timestamp": 1234567890,
        "alert_type": "n3",
        "impact": "Minor",
        "display_name": "Rogue Wireless AP Detected"
      }
    }
  }
}
```

### Message Structure (Alarm Acknowledged):
```json
{
  "id": "",
  "message": {
    "category": "alert_ack",
    "alert_code": "venue_alr_9",
    "data": {
      "system": {},
      "payload": {
        "payload": {
          "org": {
            "id": 12345
          },
          "venue": {
            "id": 67890,
            "name": "Venue Name"
          },
          "alarm_id": 11111,
          "status": "inactive",
          "metadata": {
            "bssid": "XX:XX:XX:XX:XX:XX",
            "category": 1,
            "reported_by": [...]
          }
        },
        "timestamp": 1234567890,
        "alert_type": "n3",
        "impact": "Minor",
        "display_name": "Rogue Wireless AP Detected"
      }
    }
  }
}
```

---

## Scenarios and Examples

### Scenario 1: Unauthorized Rogue AP (Category 1)
**Situation**: 
- An unauthorized wireless device is broadcasting SSID "FreeWiFi" on channel 6 (2.4GHz)
- Multiple legitimate APs in the venue detect this BSSID: `AA:BB:CC:DD:EE:FF`
- This BSSID is not in any infrastructure BSSID mapping table

**Detection**:
1. Neighbour scans report BSSID `AA:BB:CC:DD:EE:FF`
2. BSSID not found in legitimate infrastructure list
3. BSSID not found in infrastructure mapping table
4. Category assigned: 1 (Rogue Wireless AP)

**Alarm Raised**:
- Display: "Rogue Wireless AP Detected"
- Metadata includes up to 5 reporting APs with strongest signal
- Alert status: Open

**Resolution**:
- AP stops broadcasting OR
- AP is removed/disabled
- Next 30-minute job cycle detects absence
- Alarm automatically acknowledged

---

### Scenario 2: Disconnected AP Still Broadcasting (Category 2)
**Situation**:
- Legitimate AP (BSSID: `11:22:33:44:55:66`) loses cloud connectivity
- AP continues broadcasting SSIDs due to local operation mode
- Infrastructure status in database shows "disconnected"

**Detection**:
1. Neighbour scans report BSSID `11:22:33:44:55:66`
2. BSSID not found in current legitimate infrastructure BSSID stats (because it's offline)
3. BSSID found in infrastructure mapping table with status = "disconnected"
4. Category assigned: 2 (Disconnected AP Still Broadcasting)

**Alarm Raised**:
- Display: "AP disconnected from Cloud and still transmitting SSID"
- Metadata includes reporting APs and offline_infra_id
- Alert status: Open

**Resolution Options**:
1. **AP Reconnects**:
   - AP comes back online
   - Registers properly with cloud
   - Next cycle detects it as legitimate (category 3)
   - Alarm auto-acknowledged

2. **AP Stops Broadcasting**:
   - Power cycled or disabled
   - No longer detected by neighbours
   - Alarm auto-acknowledged

---

### Scenario 3: Distributed Venue Hierarchy
**Situation**:
- Site venue (ID: 100) with multiple building venues (IDs: 101, 102, 103)
- Rogue AP detected in building 102
- Need to raise alarm at site level (100) for unified view

**Detection**:
1. System identifies building 102 as child of site 100
2. Rogue detection happens at building level
3. Alarm raised with venue_id = 100 (parent site)
4. Metadata preserves building-level reporting details

**Benefit**:
- Centralized alarm management at site level
- Maintains granular detection information
- Allows security team to see all site-wide threats

---

### Scenario 4: Multiple Reporting Infrastructure
**Situation**:
- Rogue AP at location central to 8 legitimate APs
- All 8 APs detect the rogue BSSID with varying signal strengths

**Detection**:
1. System collects all 8 reports
2. Ranks by RSSI (signal strength) descending
3. Selects top 5 strongest signals
4. Creates single alarm with 5 reporting devices

**Alarm Content**:
```json
{
  "reported_by": [
    {"infra_id": 201, "rssi_avg": -38, "band": "5G", "channel": 40},
    {"infra_id": 205, "rssi_avg": -42, "band": "5G", "channel": 40},
    {"infra_id": 203, "rssi_avg": -45, "band": "5G", "channel": 40},
    {"infra_id": 210, "rssi_avg": -47, "band": "5G", "channel": 40},
    {"infra_id": 207, "rssi_avg": -49, "band": "5G", "channel": 40}
  ]
}
```

**Benefit**:
- Helps pinpoint physical location of rogue AP
- Strongest signals indicate proximity
- Up to 5 reporters for triangulation

---

## Edge Cases and Handling

### 1. Venue Not in Production State
**Issue**: Venue is in setup, testing, or inactive state
**Handling**: Alarm NOT raised even if rogue detected (state != 4)
**Reason**: Prevent false positives during setup/testing phases

### 2. Missing Venue Information
**Issue**: venue_id or venue_name is null
**Handling**: Alarm NOT raised
**Reason**: Cannot properly attribute alarm without venue context

### 3. Duplicate Alarm Prevention
**Issue**: Same rogue AP detected multiple times
**Handling**: Database query checks for existing active alarm with same:
- venue_id
- alert_code
- BSSID
- category
**Action**: Skip insert if already exists

### 4. BSSID Frequency Band Matching
**Issue**: Ensure correct band association
**Handling**: Joins consider band-specific BSSID arrays:
- 2G band → checks bssids_2g array
- 5G band → checks bssids_5g array
- 6G band → checks bssids_6g array
**Reason**: Same infrastructure may use same last 3 octets across bands

### 5. Organization Type Filtering
**Issue**: Demo/test organizations
**Handling**: Infrastructure query filters: `org_type_id != 4`
**Reason**: Exclude demo/test environments from production alarming

---

## Performance Considerations

### Optimization Techniques:

1. **Window-based Processing**:
   - Uses Spark window functions for ranking
   - Reduces data transfer by limiting to top 5 reporters per BSSID

2. **Broadcast Joins**:
   - Venue hierarchy typically small enough for broadcast
   - Reduces shuffle operations

3. **Partition Pruning**:
   - Delta Lake reads filtered by dt, hr, ts partitions
   - Only reads relevant 30-minute window

4. **Array Operations**:
   - Uses array_contains for efficient BSSID lookups
   - Avoids expensive string operations

5. **Aggregation Strategy**:
   - Groups early to reduce row count
   - Collects into arrays only when necessary

---

## Monitoring and Troubleshooting

### Key Metrics to Monitor:

1. **Execution Time**:
   - Total job time
   - Rouge AP processing time (logged separately)
   - Target: < 5 minutes for rouge AP logic

2. **Alarm Counts**:
   - New alarms raised per cycle
   - Alarms acknowledged per cycle
   - Active alarm count trend

3. **Data Quality**:
   - Null venue_id count
   - Missing BSSID mapping entries
   - Neighbour scan data availability

### Troubleshooting Guide:

#### Issue: No alarms raised when rogue AP known to exist
**Check**:
1. Venue state = 4?
2. Infrastructure actively scanning neighbours?
3. Neighbour stats data in Delta Lake?
4. BSSID mapping table populated?

#### Issue: Alarms not auto-acknowledging
**Check**:
1. Rogue AP actually gone from neighbour scans?
2. Database query returning expected alarms?
3. Left anti-join logic working correctly?

#### Issue: Too many false positives (Category 2)
**Check**:
1. Infrastructure stability issues?
2. Frequent disconnections?
3. BSSID mapping update frequency?
4. Consider infrastructure health monitoring

#### Issue: Category 1 for known infrastructure
**Check**:
1. BSSID mapping table synchronization
2. Infrastructure registration process
3. Timing of AP onboarding vs alarm detection

---

## Configuration

### Required Application Configuration:

```scala
appConfig.BRONZE_BUCKET              // Source Delta Lake bucket
appConfig.TIME_PREFIX_5M             // 5-minute time prefix
appConfig.DEPLOYMENT_ENV             // Environment (dev/test/staging/prod)
appConfig.DATABASE_URL               // PostgreSQL connection URL
appConfig.DATABASE_USER              // Database username
appConfig.DATABASE_PASSWORD          // Database password
appConfig.CLOUD_EVENT_QUEUE_TOPIC    // Kafka topic for events
appConfig.WINDOW_TIME_30M            // 30-minute window definition
```

### Database Permissions Required:
- SELECT: alerts, Infrastructure, Venue, infra_bssid_mapping
- INSERT: alerts, closed_alerts
- UPDATE: alerts

---

## Dependencies

### External Libraries:
- Apache Spark (SQL, DataFrame API)
- Delta Lake (reading partitioned data)
- PostgreSQL JDBC Driver
- Kafka Client Library

### Internal Dependencies:
- `utilsManager.SparkManager`: Spark session management
- `utilsManager.CustomUtils`: Utility functions and alert mappings
- `Service.KafkaService`: Kafka message publishing

---

## Future Enhancements

### Potential Improvements:

1. **RSSI-based Proximity Alerts**:
   - Add distance estimation
   - Priority based on proximity to critical areas

2. **Historical Pattern Analysis**:
   - Track recurring rogue APs
   - Identify patterns in appearance times

3. **Machine Learning Integration**:
   - Predict likely rogue APs based on characteristics
   - Anomaly detection for unusual SSID patterns

4. **Enhanced Acknowledgement**:
   - Manual acknowledgement with reason codes
   - False positive feedback loop

5. **Severity Escalation**:
   - Upgrade from Minor to Major if persistent
   - Consider number of detections and duration

6. **Integration with Physical Security**:
   - Link to camera systems for visual verification
   - Automated ticket creation for security teams

---

## Maintenance Notes

### Regular Maintenance Tasks:

1. **Weekly**:
   - Review closed_alerts table growth
   - Archive old records if needed

2. **Monthly**:
   - Analyze false positive rate
   - Review category distribution
   - Update BSSID mappings for accuracy

3. **Quarterly**:
   - Performance tuning based on data volume
   - Review and update detection thresholds
   - Validate venue state filtering logic

### Schema Changes:
If modifying alarm schema, update:
1. Alert insertion query (line 280)
2. Metadata payload structure (line 754)
3. Kafka message format (line 300)
4. Acknowledgement query (line 351)

---

## Contact and Support

For questions or issues with the Rogue Alarm system:
- Review code in: `/src/main/scala/sparkJobs/batch/BatchDeltaWriter30Minute.scala`
- Check configuration in: `/src/main/scala/utilsManager/CustomUtils.scala`
- Monitor Kafka topic: `CLOUD_EVENT_QUEUE_TOPIC`
- Database tables: `alerts`, `closed_alerts`, `infra_bssid_mapping`

---

## Glossary

- **BSSID**: Basic Service Set Identifier - MAC address of wireless AP
- **SSID**: Service Set Identifier - Network name
- **RSSI**: Received Signal Strength Indicator - Signal quality measurement
- **Rogue AP**: Unauthorized wireless access point
- **Category 1**: Completely unauthorized rogue AP
- **Category 2**: Legitimate AP that's disconnected but still broadcasting
- **Category 3**: Normal authorized AP operation (no alarm)
- **Venue State 4**: Production/Active venue state
- **Delta Lake**: Storage layer for data lake architecture
- **Neighbour Scan**: Wireless scan performed by APs to detect nearby devices

---

**Document Version**: 1.0  
**Last Updated**: 2026-05-13  
**Author**: Based on implementation in spark_codepush repository

