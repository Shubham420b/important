# Venue Health Alarms - Flow Diagrams

## High-Level Architecture

```
┌────────────────────────────────────────────────────────────────────────┐
│                   VENUE HEALTH ALARM SYSTEM                            │
│                    (Runs Every 5 Minutes)                              │
└────────────────────────────────────────────────────────────────────────┘
                                  │
                  ┌───────────────┴───────────────┐
                  │                               │
                  ▼                               ▼
      ┌──────────────────────┐        ┌──────────────────────┐
      │  INFRASTRUCTURE      │        │   VENUE & ORG        │
      │  LEVEL ALERTS        │        │   METADATA           │
      │  (alr_1, alr_6,     │        │                      │
      │   alr_7, alr_8)     │        │                      │
      └──────────────────────┘        └──────────────────────┘
                  │                               │
                  └───────────────┬───────────────┘
                                  ▼
                  ┌────────────────────────────────┐
                  │     AGGREGATION ENGINE         │
                  │  (Count, Percentage, Rollup)   │
                  └────────────────────────────────┘
                                  │
                  ┌───────────────┴───────────────┐
                  │                               │
                  ▼                               ▼
      ┌──────────────────────┐        ┌──────────────────────┐
      │  THRESHOLD CHECK     │        │  EXISTING ALARMS     │
      │  (≥ 30%)            │        │  COMPARISON          │
      └──────────────────────┘        └──────────────────────┘
                  │                               │
                  ├───────────────┬───────────────┤
                  ▼               ▼               ▼
      ┌─────────────────┐ ┌──────────────┐ ┌──────────────┐
      │  RAISE NEW      │ │  UPDATE      │ │  ACKNOWLEDGE │
      │  ALARMS         │ │  METADATA    │ │  RESOLVED    │
      │  (≥30%)        │ │  (Exists)    │ │  (<30%)      │
      └─────────────────┘ └──────────────┘ └──────────────┘
                  │               │               │
                  └───────────────┴───────────────┘
                                  │
                  ┌───────────────┴───────────────┐
                  ▼                               ▼
      ┌─────────────────┐              ┌──────────────────┐
      │  PostgreSQL     │              │  Kafka Events    │
      │  alerts table   │              │  Published       │
      └─────────────────┘              └──────────────────┘
```

---

## Complete Detection and Aggregation Flow

```
START: 5-Minute Job Cycle
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 1: Load Infrastructure-Level Alerts                   │
│  - Query: alerts table                                     │
│  - Filter: alert_code IN ('alr_1','alr_6','alr_7','alr_8')│
│  - Filter: is_active = true                                │
│  - Filter: alert_type = 'alarm'                           │
│  - Join: Infrastructure table (verify valid infra)         │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ Result: Infrastructure Alerts DataFrame                     │
│  Columns: venue_id, infra_id, alert_code                   │
│                                                             │
│  Example Data:                                              │
│  ┌──────────┬──────────┬────────────┐                     │
│  │ venue_id │ infra_id │ alert_code │                     │
│  ├──────────┼──────────┼────────────┤                     │
│  │   100    │   1001   │   alr_1    │                     │
│  │   100    │   1002   │   alr_1    │                     │
│  │   100    │   1003   │   alr_1    │                     │
│  │   100    │   2005   │   alr_6    │                     │
│  │   200    │   3001   │   alr_1    │                     │
│  └──────────┴──────────┴────────────┘                     │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 2: Count Affected Infrastructure per Venue            │
│  - Group by: venue_id, alert_code                          │
│  - Count DISTINCT infra_id                                 │
│  - Result: alerts_infra_count                              │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ Result: Alert Counts DataFrame                              │
│  ┌──────────┬────────────┬────────────────────┐           │
│  │ venue_id │ alert_code │ alerts_infra_count │           │
│  ├──────────┼────────────┼────────────────────┤           │
│  │   100    │   alr_1    │        15          │           │
│  │   100    │   alr_6    │         8          │           │
│  │   200    │   alr_1    │        22          │           │
│  └──────────┴────────────┴────────────────────┘           │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 3: Calculate Total Infrastructure per Venue           │
│  - Get distinct venues with alerts                         │
│  - Join: Infrastructure table                              │
│  - Filter: is_real = true                                  │
│  - Filter: status != 'pending'                             │
│  - Filter: is_active = true                                │
│  - Count DISTINCT infra_id per venue                       │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ Result: Total Counts DataFrame                              │
│  ┌──────────┬──────────────────┐                          │
│  │ venue_id │ total_infra_count│                          │
│  ├──────────┼──────────────────┤                          │
│  │   100    │        50        │                          │
│  │   200    │        80        │                          │
│  └──────────┴──────────────────┘                          │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 4: Join and Calculate Percentage                      │
│  - Join: Alert counts + Total counts on venue_id           │
│  - Calculate: (alerts_infra_count / total_infra_count)*100│
│  - Round to 2 decimal places                               │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ Result: Percentage DataFrame                                │
│  ┌──────────┬────────────┬──────┬───────┬────────────┐   │
│  │ venue_id │ alert_code │alerts│ total │ percentage │   │
│  ├──────────┼────────────┼──────┼───────┼────────────┤   │
│  │   100    │   alr_1    │  15  │  50   │   30.00%   │   │
│  │   100    │   alr_6    │   8  │  50   │   16.00%   │   │
│  │   200    │   alr_1    │  22  │  80   │   27.50%   │   │
│  └──────────┴────────────┴──────┴───────┴────────────┘   │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 5: Handle Distributed Venues                          │
│  - Identify site venues (venue_type_id = 1)                │
│  - Explode children array                                  │
│  - Join with alert data                                    │
│  - Aggregate to parent site level                          │
│  - Sum alerts_infra_count and total_infra_count           │
│  - Recalculate percentage at site level                    │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ Result: After Site-Level Rollup                            │
│  ┌──────────┬────────────┬──────┬───────┬────────────┐   │
│  │parent_id │ alert_code │alerts│ total │ percentage │   │
│  ├──────────┼────────────┼──────┼───────┼────────────┤   │
│  │   100    │   alr_1    │  23  │ 100   │   23.00%   │   │
│  │   200    │   alr_1    │  22  │  80   │   27.50%   │   │
│  │   300    │   alr_6    │  18  │  60   │   30.00%   │   │
│  └──────────┴────────────┴──────┴───────┴────────────┘   │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 6: Add Venue Metadata                                 │
│  - Join: Venue table                                       │
│  - Get: org_id, venue_name                                 │
│  - Transform: alr_X → venue_alr_X                          │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 7: Filter by Threshold and Validate                   │
│  - Filter: percentage >= 30.00                             │
│  - Filter: org_id IS NOT NULL                              │
│  - Filter: venue_id IS NOT NULL                            │
│  - Filter: venue_name IS NOT NULL                          │
│  - Create: metadata_payload JSON                           │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ Result: Alarms to Raise                                     │
│  ┌───────┬────────┬─────────────────┬─────────────────┐   │
│  │org_id │venue_id│   alert_code    │   metadata      │   │
│  ├───────┼────────┼─────────────────┼─────────────────┤   │
│  │ 1000  │  100   │  venue_alr_1    │ {count:15/50}   │   │
│  │ 2000  │  300   │  venue_alr_6    │ {count:18/60}   │   │
│  └───────┴────────┴─────────────────┴─────────────────┘   │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 8: Process Each Alarm                                 │
│  - For each row in "Alarms to Raise"                       │
│  - Check if alarm already exists                           │
│  - If NOT exists: INSERT new alarm                         │
│  - If exists: UPDATE metadata_payload                      │
│  - Publish Kafka event                                     │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 9: Identify Alarms to Acknowledge                     │
│  - Load active venue alarms from DB                        │
│  - Left anti-join with current detections                  │
│  - Add: venues with percentage < 30%                       │
│  - Result: Alarms to acknowledge                           │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 10: Acknowledge Alarms                                │
│  - For each alarm to acknowledge                           │
│  - Update: is_active = false, status = 'acknowledge'       │
│  - Move to closed_alerts table                             │
│  - Publish Kafka acknowledgement event                     │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
      END
```

---

## Threshold Decision Tree

```
                  Infrastructure-Level Alerts Detected
                              │
                              ▼
                  ┌────────────────────────┐
                  │ Count Affected Infra   │
                  │ per Venue per Type     │
                  └────────────────────────┘
                              │
                              ▼
                  ┌────────────────────────┐
                  │ Calculate Total Infra  │
                  │ per Venue              │
                  └────────────────────────┘
                              │
                              ▼
                  ┌────────────────────────┐
                  │ Calculate Percentage   │
                  │ (affected / total)     │
                  └────────────────────────┘
                              │
                ┌─────────────┴─────────────┐
                │                           │
         Percentage < 30%            Percentage ≥ 30%
                │                           │
                ▼                           ▼
      ┌──────────────────┐       ┌──────────────────┐
      │  Check if Alarm  │       │  Check if Alarm  │
      │  Already Exists  │       │  Already Exists  │
      └──────────────────┘       └──────────────────┘
                │                           │
        ┌───────┴───────┐         ┌─────────┴─────────┐
        │               │         │                   │
     Exists        No Alarm    Exists             New Alarm
        │               │         │                   │
        ▼               ▼         ▼                   ▼
┌──────────────┐ ┌──────────┐ ┌──────────┐  ┌──────────────┐
│ ACKNOWLEDGE  │ │   SKIP   │ │  UPDATE  │  │  RAISE NEW   │
│   ALARM      │ │(No action)│ │ METADATA │  │    ALARM     │
└──────────────┘ └──────────┘ └──────────┘  └──────────────┘
        │                           │                   │
        ▼                           ▼                   ▼
┌──────────────┐         ┌──────────────────┐  ┌──────────────┐
│ Publish ACK  │         │ Update counts in │  │ Insert to DB │
│ Kafka Event  │         │ metadata_payload │  │ Publish Event│
└──────────────┘         └──────────────────┘  └──────────────┘
```

---

## Alarm Lifecycle State Diagram

```
                    ┌──────────────────────────┐
                    │ INFRASTRUCTURE ALERTS    │
                    │ Accumulating (alr_X)     │
                    └──────────────────────────┘
                              │
                              ▼
                    ┌──────────────────────────┐
                    │ Count reaches threshold  │
                    │ (≥30% of venue infra)   │
                    └──────────────────────────┘
                              │
                              ▼
                    ┌──────────────────────────┐
                    │ Check for existing alarm │
                    └──────────────────────────┘
                              │
                ┌─────────────┴─────────────┐
                │                           │
         No Existing Alarm          Alarm Already Exists
                │                           │
                ▼                           ▼
    ┌────────────────────────┐   ┌──────────────────────┐
    │  INSERT NEW ALARM      │   │  UPDATE METADATA     │
    │  status = 'open'       │   │  (New counts)        │
    │  is_active = true      │   │                      │
    └────────────────────────┘   └──────────────────────┘
                │                           │
                ▼                           │
    ┌────────────────────────┐             │
    │  Publish Kafka Event   │             │
    │  category: 'alert'     │             │
    └────────────────────────┘             │
                │                           │
                └───────────┬───────────────┘
                            ▼
                ┌────────────────────────────┐
                │   ALARM ACTIVE             │
                │   (Monitoring every 5 min) │
                └────────────────────────────┘
                            │
            ┌───────────────┴───────────────┐
            │                               │
     Still ≥30% (Next Cycle)         Drops <30% (Next Cycle)
            │                               │
            ▼                               ▼
  ┌──────────────────────┐       ┌──────────────────────┐
  │  REMAIN ACTIVE       │       │  UPDATE ALARM        │
  │  Metadata Updated    │       │  status='acknowledge'│
  │  (New counts)        │       │  is_active = false   │
  └──────────────────────┘       └──────────────────────┘
            │                               │
            │                               ▼
            │                    ┌──────────────────────┐
            │                    │  Move to             │
            │                    │  closed_alerts       │
            │                    └──────────────────────┘
            │                               │
            │                               ▼
            │                    ┌──────────────────────┐
            │                    │  Publish Kafka Event │
            │                    │  category:'alert_ack'│
            │                    └──────────────────────┘
            │                               │
            │                               ▼
            │                    ┌──────────────────────┐
            │                    │  ALARM CLOSED        │
            │                    │  (Audit trail)       │
            │                    └──────────────────────┘
            │
            └─► Loop back to next 5-min cycle
```

---

## Distributed Venue Aggregation Flow

```
                    Infrastructure Alerts Detected
                              │
                              ▼
              ┌────────────────────────────────────┐
              │ Count per Venue (Children venues)  │
              └────────────────────────────────────┘
                              │
                              ▼
        Building 101: 15 alerts / 30 total = 50%
        Building 102:  5 alerts / 20 total = 25%
        Building 103: 10 alerts / 50 total = 20%
                              │
                              ▼
              ┌────────────────────────────────────┐
              │ Identify Site Venues               │
              │ (venue_type_id = 1)                │
              └────────────────────────────────────┘
                              │
                              ▼
              ┌────────────────────────────────────┐
              │ Explode children array             │
              │ Match with alert data              │
              └────────────────────────────────────┘
                              │
                              ▼
        Site 100 → Children: [101, 102, 103]
                              │
                              ▼
              ┌────────────────────────────────────┐
              │ Join children with alert data      │
              │ Building 101 → alerts: 15, total:30│
              │ Building 102 → alerts:  5, total:20│
              │ Building 103 → alerts: 10, total:50│
              └────────────────────────────────────┘
                              │
                              ▼
              ┌────────────────────────────────────┐
              │ Aggregate to Parent (Site 100)     │
              │ parent_venue_id = 100              │
              │ When child in [101,102,103]        │
              └────────────────────────────────────┘
                              │
                              ▼
              ┌────────────────────────────────────┐
              │ Sum counts at site level           │
              │ alerts: 15 + 5 + 10 = 30          │
              │ total:  30 + 20 + 50 = 100        │
              └────────────────────────────────────┘
                              │
                              ▼
              ┌────────────────────────────────────┐
              │ Calculate site-level percentage    │
              │ 30 / 100 = 30.00%                 │
              └────────────────────────────────────┘
                              │
                              ▼
              ┌────────────────────────────────────┐
              │ Threshold Check                    │
              │ 30.00% ≥ 30% → YES                │
              └────────────────────────────────────┘
                              │
                              ▼
              ┌────────────────────────────────────┐
              │ RAISE ALARM                        │
              │ venue_id = 100 (Site level)        │
              │ metadata: {alerts:30, total:100}   │
              └────────────────────────────────────┘


Comparison: Individual vs. Aggregated
════════════════════════════════════════

Individual Building Thresholds:
────────────────────────────────
Building 101: 50% ≥ 30% ✓ WOULD ALARM (if individual)
Building 102: 25% < 30% ✗ No alarm
Building 103: 20% < 30% ✗ No alarm

Site-Level Aggregated:
────────────────────────
Site 100: 30% ≥ 30% ✓ ALARM RAISED

Benefit: Single alarm at site level
         Shows overall campus health
         Prevents 3 separate building alarms
```

---

## Data Flow Diagram

```
┌─────────────────────────────────────────────────────────────────────┐
│                        INPUT SOURCES                                │
└─────────────────────────────────────────────────────────────────────┘
            │
    ┌───────┴───────┐
    │               │
    ▼               ▼
┌──────────┐  ┌──────────────┐
│PostgreSQL│  │  PostgreSQL  │
│ alerts   │  │Infrastructure│
│  table   │  │    table     │
└──────────┘  └──────────────┘
    │               │
    │       ┌───────┴───────┐
    │       │               │
    ▼       ▼               ▼
┌─────────────┐  ┌──────────────┐
│Infrastructure│  │PostgreSQL    │
│Level Alerts  │  │Venue & Org   │
│(alr_X)       │  │tables        │
└─────────────┘  └──────────────┘
         │               │
         └───────┬───────┘
                 │
                 ▼
┌─────────────────────────────────────────────────────────────────────┐
│                      SPARK PROCESSING                               │
│                                                                     │
│  ┌──────────────┐      ┌──────────────┐      ┌──────────────┐    │
│  │ Count        │ ───► │ Calculate    │ ───► │ Threshold    │    │
│  │ & Aggregate  │      │ Percentage   │      │ Check        │    │
│  └──────────────┘      └──────────────┘      └──────────────┘    │
│                                                                     │
│  ┌──────────────┐      ┌──────────────┐      ┌──────────────┐    │
│  │ Distributed  │ ───► │ Add Venue    │ ───► │ Filter &     │    │
│  │ Venue Rollup │      │ Metadata     │      │ Validate     │    │
│  └──────────────┘      └──────────────┘      └──────────────┘    │
└─────────────────────────────────────────────────────────────────────┘
                 │
         ┌───────┴───────┐
         │               │
         ▼               ▼
┌──────────────┐  ┌──────────────┐
│ Alarms to    │  │ Alarms to    │
│ Raise/Update │  │ Acknowledge  │
└──────────────┘  └──────────────┘
         │               │
         ▼               ▼
┌──────────────┐  ┌──────────────┐
│raiseAlarms() │  │ ackAlarms()  │
└──────────────┘  └──────────────┘
         │               │
         └───────┬───────┘
                 │
┌─────────────────┴─────────────────────────────────────────────┐
│                      OUTPUT DESTINATIONS                      │
└───────────────────────────────────────────────────────────────┘
         │
    ┌────┴────┐
    │         │
    ▼         ▼
┌──────────┐  ┌──────────────┐
│PostgreSQL│  │    Kafka     │
│  Tables  │  │   Events     │
└──────────┘  └──────────────┘
    │               │
┌───┴───┐       ┌───┴────┐
│alerts │       │ alert  │
│closed │       │alert_ack│
│_alerts│       └────────┘
└───────┘
```

---

## Timing Diagram - 5 Minute Cycles

```
Time:    10:00     10:05     10:10     10:15     10:20     10:25
         │         │         │         │         │         │
Cycle 1: ├─────────┤
         │Process  │
         │15/50=30%│
         │Raise    │
         │Alarm    │
         └─────────┘
                   │
Cycle 2:           ├─────────┤
                   │Process  │
                   │18/50=36%│
                   │Update   │
                   │Metadata │
                   └─────────┘
                             │
Cycle 3:                     ├─────────┤
                             │Process  │
                             │22/50=44%│
                             │Update   │
                             │Metadata │
                             └─────────┘
                                       │
Cycle 4:                               ├─────────┤
                                       │Process  │
                                       │20/50=40%│
                                       │Update   │
                                       │Metadata │
                                       └─────────┘
                                                 │
Cycle 5:                                         ├─────────┤
                                                 │Process  │
                                                 │12/50=24%│
                                                 │ACK      │
                                                 │Alarm    │
                                                 └─────────┘


Example with Infrastructure Recovery:
═════════════════════════════════════════════════════

10:00 - Infrastructure issues begin
        15 devices affected
10:05 - Cycle 1: 15/50 (30%) → Alarm RAISED
        Kafka: alert event published

10:10 - More devices affected
        18 devices now affected  
10:15 - Cycle 2: 18/50 (36%) → Metadata UPDATED
        Alarm stays active

10:20 - Issue worsening
        22 devices affected
10:25 - Cycle 3: 22/50 (44%) → Metadata UPDATED
        Alarm stays active (Critical!)

10:30 - Recovery begins
        20 devices affected
10:35 - Cycle 4: 20/50 (40%) → Metadata UPDATED
        Still active but improving

10:40 - Recovery continues
        12 devices affected
10:45 - Cycle 5: 12/50 (24%) → Alarm ACKNOWLEDGED
        Kafka: alert_ack event published
        Moved to closed_alerts table

Maximum Detection Latency: 5 minutes
Metadata Update Frequency: Every 5 minutes
Auto-Acknowledgement Latency: 5 minutes after resolution
```

---

## Percentage Calculation Examples

```
Example 1: Exactly at Threshold
═══════════════════════════════════
Affected Infrastructure: 15
Total Infrastructure:    50
Percentage: 15/50 = 30.00%
Threshold: 30%
Result: ALARM RAISED ✓ (≥ 30%)


Example 2: Just Below Threshold
═══════════════════════════════════
Affected Infrastructure: 14
Total Infrastructure:    50
Percentage: 14/50 = 28.00%
Threshold: 30%
Result: NO ALARM ✗ (< 30%)


Example 3: Well Above Threshold
═══════════════════════════════════
Affected Infrastructure: 40
Total Infrastructure:    50
Percentage: 40/50 = 80.00%
Threshold: 30%
Result: ALARM RAISED ✓ (>> 30%)
Impact: CRITICAL - majority affected!


Example 4: Small Venue
═══════════════════════════════════
Affected Infrastructure: 3
Total Infrastructure:    10
Percentage: 3/10 = 30.00%
Threshold: 30%
Result: ALARM RAISED ✓ (= 30%)
Note: Even small venues trigger at 30%


Example 5: Large Venue
═══════════════════════════════════
Affected Infrastructure: 120
Total Infrastructure:    400
Percentage: 120/400 = 30.00%
Threshold: 30%
Result: ALARM RAISED ✓ (= 30%)
Impact: 120 devices! (absolute count high)


Example 6: Infrastructure Added During Alarm
═══════════════════════════════════════════════
Time 10:00:
  Affected: 15, Total: 50
  Percentage: 30% → ALARM RAISED

Time 10:05 (5 new devices deployed):
  Affected: 15, Total: 55
  Percentage: 27.27% → ALARM ACKNOWLEDGED
  (Same devices affected, but total increased)


Example 7: Distributed Venue
═══════════════════════════════════
Building A: 10/30 = 33.33%
Building B: 5/30 = 16.67%
Building C: 15/40 = 37.50%
────────────────────────────────
Site Total: (10+5+15)/(30+30+40)
          = 30/100 = 30.00%
Result: ALARM RAISED at site level ✓
```

---

## Metadata Update Flow

```
Alarm Already Exists → Update Metadata
              │
              ▼
┌─────────────────────────────────────┐
│ Check in Database:                  │
│ SELECT * FROM alerts                │
│ WHERE venue_id = ?                  │
│   AND alert_code = ?                │
│   AND is_active = true              │
└─────────────────────────────────────┘
              │
              ▼
        ┌─────────┐
        │ Found   │
        └─────────┘
              │
              ▼
┌─────────────────────────────────────┐
│ Prepare New Metadata:               │
│ {                                   │
│   "alerts_infra_count": 18,        │
│   "total_infra_count": 50          │
│ }                                   │
└─────────────────────────────────────┘
              │
              ▼
┌─────────────────────────────────────┐
│ Execute UPDATE Query:               │
│ UPDATE alerts                       │
│ SET metadata_payload = ?::jsonb     │
│ WHERE venue_id = ?                  │
│   AND is_active = true              │
│   AND alert_code = ?                │
└─────────────────────────────────────┘
              │
              ▼
┌─────────────────────────────────────┐
│ Result: Metadata Updated            │
│ Old: {alerts: 15, total: 50}       │
│ New: {alerts: 18, total: 50}       │
│ Shows: Situation worsening          │
└─────────────────────────────────────┘


Timeline Example:
═════════════════

10:00 → Alarm Raised
        metadata: {"alerts_infra_count": 15, "total_infra_count": 50}
        Percentage: 30%

10:05 → Metadata Updated
        metadata: {"alerts_infra_count": 18, "total_infra_count": 50}
        Percentage: 36%
        Trend: WORSENING ↑

10:10 → Metadata Updated
        metadata: {"alerts_infra_count": 22, "total_infra_count": 50}
        Percentage: 44%
        Trend: STILL WORSENING ↑↑

10:15 → Metadata Updated
        metadata: {"alerts_infra_count": 20, "total_infra_count": 50}
        Percentage: 40%
        Trend: IMPROVING ↓ (but still above threshold)

10:20 → Alarm Acknowledged
        metadata: {"alerts_infra_count": 12, "total_infra_count": 50}
        Percentage: 24%
        Trend: RESOLVED ↓↓
```

---

## Multi-Alarm Type Scenario

```
Venue 100 Has Multiple Issues
══════════════════════════════

Infrastructure Status:
┌──────────┬─────────────────────────────────┐
│ infra_id │ Active Alerts                   │
├──────────┼─────────────────────────────────┤
│   1001   │ alr_1 (connectivity)            │
│   1002   │ alr_1 (connectivity)            │
│   1003   │ alr_1 (connectivity)            │
│   ...    │ ...                             │
│   1015   │ alr_1 (connectivity)            │ 15 devices
│   2001   │ alr_6 (AAA)                     │
│   2002   │ alr_6 (AAA)                     │
│   ...    │ ...                             │
│   2010   │ alr_6 (AAA)                     │ 10 devices
│   3001   │ alr_8 (DNS)                     │
│   3002   │ alr_8 (DNS)                     │
│   ...    │ ...                             │
│   3005   │ alr_8 (DNS)                     │  5 devices
└──────────┴─────────────────────────────────┘

Total Infrastructure: 50 devices

Percentage Calculations:
════════════════════════
alr_1: 15/50 = 30.00% → venue_alr_1 RAISED ✓
alr_6: 10/50 = 20.00% → venue_alr_6 NOT raised ✗
alr_8:  5/50 = 10.00% → venue_alr_8 NOT raised ✗

Result in Database:
═══════════════════
┌─────────┬───────────────┬─────────┬────────────────────┐
│venue_id │  alert_code   │ status  │     metadata       │
├─────────┼───────────────┼─────────┼────────────────────┤
│  100    │ venue_alr_1   │  open   │ {alerts:15,tot:50} │
└─────────┴───────────────┴─────────┴────────────────────┘

Only ONE alarm raised (connectivity)
Other issues present but below threshold
Each alarm type independent


Later: AAA Issue Worsens
════════════════════════════
alr_1: 15/50 = 30.00% → venue_alr_1 active
alr_6: 16/50 = 32.00% → venue_alr_6 NOW RAISED ✓
alr_8:  5/50 = 10.00% → venue_alr_8 still not raised

Result in Database:
═══════════════════
┌─────────┬───────────────┬─────────┬────────────────────┐
│venue_id │  alert_code   │ status  │     metadata       │
├─────────┼───────────────┼─────────┼────────────────────┤
│  100    │ venue_alr_1   │  open   │ {alerts:15,tot:50} │
│  100    │ venue_alr_6   │  open   │ {alerts:16,tot:50} │
└─────────┴───────────────┴─────────┴────────────────────┘

Multiple alarms for same venue possible
Each tracks different issue type
Independent lifecycle for each
```

---

## Acknowledgement Decision Flow

```
Every 5-Minute Cycle
         │
         ▼
┌─────────────────────────────────────┐
│ Load Active Venue Alarms from DB   │
│ WHERE alert_code IN                 │
│   ('venue_alr_1', 'venue_alr_6',   │
│    'venue_alr_7', 'venue_alr_8')   │
│ AND is_active = true                │
└─────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────┐
│ Active Alarms:                      │
│ ┌────────┬──────────────┐          │
│ │venue_id│  alert_code  │          │
│ ├────────┼──────────────┤          │
│ │  100   │ venue_alr_1  │          │
│ │  200   │ venue_alr_6  │          │
│ │  300   │ venue_alr_1  │          │
│ └────────┴──────────────┘          │
└─────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────┐
│ Current Detection Results:          │
│ (Alarms that should be raised)      │
│ ┌────────┬──────────────┐          │
│ │venue_id│  alert_code  │          │
│ ├────────┼──────────────┤          │
│ │  100   │ venue_alr_1  │ (30%)   │
│ │  400   │ venue_alr_8  │ (35%)   │
│ └────────┴──────────────┘          │
└─────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────┐
│ Left Anti-Join:                     │
│ Active Alarms NOT IN Current        │
└─────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────┐
│ Result: Alarms No Longer Detected   │
│ ┌────────┬──────────────┐          │
│ │venue_id│  alert_code  │          │
│ ├────────┼──────────────┤          │
│ │  200   │ venue_alr_6  │ (gone)  │
│ │  300   │ venue_alr_1  │ (gone)  │
│ └────────┴──────────────┘          │
└─────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────┐
│ Additionally: Percentage < 30%      │
│ (From current calculations)         │
│ ┌────────┬──────────────┬─────────┐│
│ │venue_id│  alert_code  │percentage││
│ ├────────┼──────────────┼─────────┤│
│ │  500   │ venue_alr_1  │  28%    ││
│ │  600   │ venue_alr_7  │  25%    ││
│ └────────┴──────────────┴─────────┘│
└─────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────┐
│ Union Both Sets:                    │
│ Alarms to Acknowledge               │
│ ┌────────┬──────────────┐          │
│ │venue_id│  alert_code  │          │
│ ├────────┼──────────────┤          │
│ │  200   │ venue_alr_6  │          │
│ │  300   │ venue_alr_1  │          │
│ │  500   │ venue_alr_1  │          │
│ │  600   │ venue_alr_7  │          │
│ └────────┴──────────────┘          │
└─────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────┐
│ For Each Alarm:                     │
│ - Update is_active = false          │
│ - Set status = 'acknowledge'        │
│ - Move to closed_alerts             │
│ - Publish Kafka ACK event           │
└─────────────────────────────────────┘
```

---

## Infrastructure Count Changes Impact

```
Scenario: Infrastructure Deployed During Active Alarm
══════════════════════════════════════════════════════

Initial State:
──────────────
Time: 10:00
Infrastructure: 50 devices total
Affected: 15 devices
Percentage: 15/50 = 30.00%
Action: ALARM RAISED ✓


5 New Devices Deployed:
────────────────────────
Time: 10:05
Infrastructure: 55 devices total (50 + 5 new)
Affected: 15 devices (same devices, no new issues)
Percentage: 15/55 = 27.27%
Action: ALARM ACKNOWLEDGED ✓ (below 30%)


Flow Diagram:
─────────────

10:00 State
┌─────────────────────────────┐
│ 50 Infrastructure Devices   │
│ ████████████████████████████ │ 50
│                             │
│ Affected: 15 (Red)          │
│ ███████                     │ 15
│                             │
│ Percentage: 30.00%          │
│ → ALARM RAISED              │
└─────────────────────────────┘
         │
         ▼
10:05 State (5 New Deployed)
┌─────────────────────────────┐
│ 55 Infrastructure Devices   │
│ ███████████████████████████ │ 55
│ (5 new devices added)       │
│                             │
│ Affected: 15 (Red)          │
│ ███████                     │ 15
│ (same devices, no change)   │
│                             │
│ Percentage: 27.27%          │
│ → ALARM ACKNOWLEDGED        │
└─────────────────────────────┘


Opposite Scenario: Infrastructure Removed
══════════════════════════════════════════

Initial State:
──────────────
Time: 10:00
Infrastructure: 50 devices total
Affected: 12 devices
Percentage: 12/50 = 24.00%
Action: NO ALARM (below 30%)


5 Devices Decommissioned:
──────────────────────────
Time: 10:05
Infrastructure: 45 devices total (50 - 5 removed)
Affected: 12 devices (same devices still affected)
Percentage: 12/45 = 26.67%
Action: STILL NO ALARM (below 30%)


But if 2 more affected:
─────────────────────────
Time: 10:10
Infrastructure: 45 devices total
Affected: 14 devices (12 + 2 new)
Percentage: 14/45 = 31.11%
Action: ALARM RAISED ✓ (above 30%)

Note: Smaller total makes threshold easier to reach
```

---

## Error Handling and Edge Cases

```
┌─────────────────────────────────────────────────────────────┐
│                     EDGE CASE HANDLING                      │
└─────────────────────────────────────────────────────────────┘


Case 1: Zero Infrastructure in Venue
═════════════════════════════════════
Input: Venue 100 has alerts but total_infra_count = 0
       (All infrastructure inactive or deleted)

Flow:
┌────────────────────┐
│ Count Alerts: 5    │
└────────────────────┘
         │
         ▼
┌────────────────────┐
│ Count Total: 0     │
└────────────────────┘
         │
         ▼
┌────────────────────┐
│ Calculate: 5/0     │
│ Division by Zero!  │
└────────────────────┘
         │
         ▼
┌────────────────────┐
│ Join Fails or      │
│ Returns NULL       │
│ → Filtered Out     │
└────────────────────┘

Result: NO ALARM RAISED (safeguard)


Case 2: Null Venue Information
═══════════════════════════════
Input: Venue data has NULL org_id or venue_name

Flow:
┌────────────────────┐
│ Calculate: 35%     │
│ venue_id: 100      │
│ org_id: NULL       │
│ venue_name: NULL   │
└────────────────────┘
         │
         ▼
┌────────────────────┐
│ Validation Filter  │
│ org_id IS NOT NULL │
│ venue_name NOT NULL│
└────────────────────┘
         │
         ▼
┌────────────────────┐
│ Row FILTERED OUT   │
│ NO ALARM RAISED    │
└────────────────────┘

Result: Data quality safeguard prevents bad data


Case 3: Pending Infrastructure
═══════════════════════════════
Input: 20 devices total, 10 with status='pending'

Flow:
┌────────────────────┐
│ Total Devices: 20  │
└────────────────────┘
         │
         ▼
┌────────────────────┐
│ Filter:            │
│ status != 'pending'│
│ is_real = true     │
└────────────────────┘
         │
         ▼
┌────────────────────┐
│ Eligible: 10       │
│ (20 - 10 pending)  │
└────────────────────┘
         │
         ▼
┌────────────────────┐
│ Affected: 6        │
│ Percentage: 60%    │
│ ALARM RAISED       │
└────────────────────┘

Result: Only production infrastructure counted


Case 4: Oscillating Threshold
══════════════════════════════
Input: Infrastructure flapping around 30%

Timeline:
10:00 → 31% → RAISE ALARM
10:05 → 29% → ACKNOWLEDGE
10:10 → 31% → RAISE ALARM (again!)
10:15 → 28% → ACKNOWLEDGE
10:20 → 32% → RAISE ALARM (again!)

Flow Diagram:
       RAISE          ACK          RAISE         ACK
         │             │            │            │
         ▼             ▼            ▼            ▼
31% ─────●─────29% ───●────31% ────●────28% ───●──── 32%
       (alarm)    (closed)    (alarm)   (closed)  (alarm)
         ↑             ↑            ↑            ↑
      10:00         10:05        10:10        10:15

Result: Correct behavior (follows threshold)
        Indicates unstable infrastructure
        Operations should investigate flapping root cause


Case 5: All Infrastructure Affected
════════════════════════════════════
Input: 50 devices, all 50 have alerts

Flow:
┌────────────────────┐
│ Affected: 50       │
│ Total: 50          │
│ Percentage: 100%   │
└────────────────────┘
         │
         ▼
┌────────────────────┐
│ Threshold: 100%>=30│
│ ALARM RAISED ✓     │
└────────────────────┘
         │
         ▼
┌────────────────────┐
│ Metadata:          │
│ {alerts:50,tot:50} │
│ Shows full impact  │
└────────────────────┘

Result: CRITICAL situation
        All venue infrastructure down
        Immediate escalation needed
```

---

## Complete Example: venue_alr_1 Lifecycle

```
Infrastructure Connectivity Loss at Venue "Main Campus"
════════════════════════════════════════════════════════

Initial State:
──────────────
Venue: Main Campus (ID: 100, Org: 1000)
Total Infrastructure: 50 devices
All devices connected and healthy


10:00 - Network Issue Begins
═════════════════════════════
Building A loses upstream connectivity
15 devices lose cloud connection
Infrastructure-level alr_1 alerts raised for 15 devices

Infrastructure Table:
┌──────────┬─────────────────────────┐
│ infra_id │ Status                  │
├──────────┼─────────────────────────┤
│   1001   │ disconnected (alr_1)    │
│   1002   │ disconnected (alr_1)    │
│   ...    │ ...                     │
│   1015   │ disconnected (alr_1)    │
│   1016   │ connected               │
│   ...    │ ...                     │
│   1050   │ connected               │
└──────────┴─────────────────────────┘


10:05 - First Aggregation Cycle
════════════════════════════════

Step 1: Count infrastructure alerts
        15 devices with alr_1

Step 2: Get total infrastructure
        50 devices (real, non-pending)

Step 3: Calculate percentage
        15/50 = 30.00%

Step 4: Threshold check
        30.00% >= 30% ✓

Step 5: Check existing alarm
        Query: No existing venue_alr_1 for venue 100

Step 6: INSERT NEW ALARM
        ┌─────────────────────────────────────┐
        │ alert_id: 5001                      │
        │ org_id: 1000                        │
        │ venue_id: 100                       │
        │ alert_code: venue_alr_1             │
        │ status: open                        │
        │ is_active: true                     │
        │ metadata: {alerts:15, total:50}     │
        │ impact: Major (1)                   │
        │ display_name: "Cloud has lost..."   │
        └─────────────────────────────────────┘

Step 7: Publish Kafka Event
        Category: alert
        Status: active
        Alarm ID: 5001


10:10 - Issue Worsens
═════════════════════
More devices in Building A affected
18 devices now disconnected

10:15 - Second Aggregation Cycle
════════════════════════════════

Step 1: Count alerts: 18
Step 2: Total infra: 50
Step 3: Percentage: 36.00%
Step 4: Check existing: Found alarm 5001
Step 5: UPDATE METADATA
        metadata: {alerts:18, total:50}
        (Old: 15/50, New: 18/50)
        Trend: WORSENING ↑


10:20 - Issue Spreads
═════════════════════
Building B also affected
22 devices total now disconnected

10:25 - Third Aggregation Cycle
═══════════════════════════════

Step 1: Count alerts: 22
Step 2: Total infra: 50
Step 3: Percentage: 44.00%
Step 4: UPDATE METADATA
        metadata: {alerts:22, total:50}
        Trend: STILL WORSENING ↑↑


10:30 - Network Team Investigates
══════════════════════════════════
Root cause identified: Core switch failure
Failover to backup switch initiated


10:35 - Recovery Begins
═══════════════════════
Building B devices reconnecting
20 devices still disconnected

10:40 - Fourth Aggregation Cycle
════════════════════════════════

Step 1: Count alerts: 20
Step 2: Total infra: 50
Step 3: Percentage: 40.00%
Step 4: UPDATE METADATA
        metadata: {alerts:20, total:50}
        Trend: IMPROVING ↓ (but still active)


10:45 - Recovery Continues
══════════════════════════
Most devices reconnected
12 devices still offline

10:50 - Fifth Aggregation Cycle
═══════════════════════════════

Step 1: Count alerts: 12
Step 2: Total infra: 50
Step 3: Percentage: 24.00%
Step 4: Threshold check: 24% < 30% ✓
Step 5: ACKNOWLEDGE ALARM
        Update is_active = false
        Set status = 'acknowledge'
        Move to closed_alerts
Step 6: Publish Kafka ACK Event
        Category: alert_ack
        Status: inactive
        Alarm ID: 5001


Summary:
════════
Duration: 45 minutes (10:05 - 10:50)
Metadata updates: 3 times (showing trend)
Peak impact: 44% (22/50 devices)
Auto-resolved: When < 30%

Database Trail:
───────────────
alerts table: alarm_id 5001 (moved to closed_alerts)
closed_alerts: alarm_id 5001 (permanent record)

Kafka Events:
─────────────
1. alert (10:05) - Initial raise
2. alert_ack (10:50) - Acknowledgement

Operations Value:
─────────────────
✓ Single aggregated view (not 22 separate alerts)
✓ Metadata showed worsening then improving trend
✓ Auto-acknowledged when resolved
✓ Permanent audit trail maintained
```

---

## Time Boundaries and Timezone Handling

```
┌─────────────────────────────────────────────────────────────┐
│     TIME BOUNDARIES CALCULATION (UTC - NO TIMEZONE)         │
└─────────────────────────────────────────────────────────────┘

Current UTC Time: 10:23:47
         │
         ▼
┌──────────────────────────────────────┐
│ Round Down to Nearest 5 Minutes      │
│ Formula: (minute / 5) * 5            │
│ Result: (23 / 5) * 5 = 20            │
└──────────────────────────────────────┘
         │
         ▼
┌──────────────────────────────────────┐
│ Upper Bound: 10:20:00 UTC            │
│ (Rounded current time)               │
└──────────────────────────────────────┘
         │
         ▼
┌──────────────────────────────────────┐
│ Lower Bound: 10:15:00 UTC            │
│ (Upper bound - 5 minutes)            │
└──────────────────────────────────────┘
         │
         ▼
┌──────────────────────────────────────┐
│ Processing Window:                   │
│ 10:15:00 to 10:20:00 (UTC)          │
└──────────────────────────────────────┘


IMPORTANT: Venue Health Alarms Do NOT Use Timezone Conversions
═══════════════════════════════════════════════════════════════

✓ All processing is done in UTC time
✓ Alarms raised/acknowledged based on UTC time
✓ No venue-specific timezone adjustments applied
✓ All queries and timestamps: UTC based

This is DIFFERENT from Reboot Alarms (alr_14/venue_alr_14) which DO use venue timezone


Example: Multiple Venues in Different Timezones
════════════════════════════════════════════════════════════

Venue A (New York, UTC-5):     Local time: 05:23:47
Venue B (London, UTC+0):       Local time: 10:23:47
Venue C (Tokyo, UTC+9):        Local time: 19:23:47

All three venues checked at: 10:20:00 UTC (same moment)
No local timezone conversion applied
All venues evaluated with same UTC time window
All alarms raised/acknowledged using UTC timestamps


Comparison with Reboot Alarms (for clarity):
═════════════════════════════════════════════

┌─────────────────────────┬────────────────┬─────────────────┐
│ Alarm Type              │ Uses Timezone? │ Timezone Source │
├─────────────────────────┼────────────────┼─────────────────┤
│ venue_alr_1             │      NO        │      N/A        │
│ venue_alr_6             │      NO        │      N/A        │
│ venue_alr_7             │      NO        │      N/A        │
│ venue_alr_8             │      NO        │      N/A        │
│ alr_14 (Infra Reboot)   │      YES       │ Venue.time_zone │
│ venue_alr_14 (Reboot)   │      YES       │ Venue.time_zone │
└─────────────────────────┴────────────────┴─────────────────┘


Why Venue Health Alarms Don't Use Timezone:
════════════════════════════════════════════

1. Real-time monitoring: Issues need immediate detection
2. Infrastructure alerts (alr_X) are raised in UTC
3. Aggregation logic processes current snapshot
4. No time-based thresholds (only percentage-based)
5. 24/7 monitoring without time-of-day dependencies


Contrast: Reboot Alarms Use Timezone Because:
══════════════════════════════════════════════

1. Count reboots over "1 day" period (midnight to midnight)
2. Venue-specific "day" definition needed
3. Query uses: AT TIME ZONE 'UTC' AT TIME ZONE time_zone
4. Business hours alignment for acknowledgment logic
5. Different threshold windows (daily vs. 2-hourly)


Code Reference:
═══════════════

Venue Health Alarms Time Calculation (lines 97-136):
─────────────────────────────────────────────────────
val currentTimestamp: LocalDateTime = LocalDateTime.now(ZoneOffset.UTC)
val upperBound: LocalDateTime = {
  val minute = (minutesInCurrentTimestamp / 5) * 5
  currentTimestamp.withMinute(minute).withSecond(0).withNano(0)
}
val lowerBound: LocalDateTime = upperBound.minusMinutes(5)

→ Pure UTC, no timezone conversion


Reboot Alarms Time Calculation (lines 242-273):
────────────────────────────────────────────────
Query:
SELECT
  (ts AT TIME ZONE 'UTC') AT TIME ZONE time_zone AS local_time,
  ('$upperBoundTimestamp' AT TIME ZONE 'UTC') AT TIME ZONE time_zone AS upper_bound_local,
  ...
FROM reboots_5_m
WHERE local_time >= lower_bound_local
  AND local_time < upper_bound_local

→ Converts to venue's local timezone
```

---

**Document Version**: 1.1  
**Last Updated**: 2026-05-13 (Added timezone clarification)
**Author**: Based on implementation in spark_codepush repository  
**Related**: VENUE_HEALTH_ALARMS_DOCUMENTATION.md

