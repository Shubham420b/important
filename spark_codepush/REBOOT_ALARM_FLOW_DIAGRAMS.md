# Reboot Alarm System - Flow Diagrams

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

## High-Level Architecture

```
┌────────────────────────────────────────────────────────────────────────┐
│                    REBOOT ALARM SYSTEM                                 │
│                    (Runs Every 5 Minutes)                              │
└────────────────────────────────────────────────────────────────────────┘
                                   │
                   ┌───────────────┴───────────────┐
                   │                               │
                   ▼                               ▼
       ┌──────────────────────┐        ┌──────────────────────┐
       │  REBOOT DATA         │        │  VENUE TIMEZONE      │
       │  (reboots_5_m)       │        │  DATA                │
       │                      │        │                      │
       └──────────────────────┘        └──────────────────────┘
                   │                               │
                   └───────────────┬───────────────┘
                                   ▼
                   ┌────────────────────────────────┐
                   │  TIMEZONE CONVERSION ENGINE    │
                   │  (UTC → Venue Local Time)      │
                   └────────────────────────────────┘
                                   │
                   ┌───────────────┴───────────────┐
                   │                               │
                   ▼                               ▼
       ┌──────────────────────┐        ┌──────────────────────┐
       │  INFRASTRUCTURE      │        │  VENUE LEVEL         │
       │  LEVEL (alr_14)      │        │  (venue_alr_14)      │
       │  Daily Window        │        │  2-Hour Window       │
       │  > 3 reboots/day     │        │  > 10 reboots/2h     │
       └──────────────────────┘        └──────────────────────┘
                   │                               │
                   ├───────────────┬───────────────┤
                   ▼               ▼               ▼
       ┌─────────────────┐ ┌──────────────┐ ┌──────────────┐
       │  RAISE ALARM    │ │  UPDATE      │ │  ACKNOWLEDGE │
       │  (Immediately)  │ │  METADATA    │ │  ALARM       │
       │                 │ │  (Midnight/  │ │  (Midnight/  │
       │                 │ │   Even Hour) │ │   Even Hour) │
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

## Complete Detection Flow (Infrastructure-Level alr_14)

```
START: 5-Minute Job Cycle
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 1: Get Current UTC Time                               │
│  - Job execution: e.g., 2024-01-15 05:00:00 UTC           │
│  - Round to 5-minute boundary                              │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 2: Load Venue Timezone Data                          │
│  - Query: SELECT venue_id, name, time_zone, state         │
│           FROM "Venue" WHERE is_active = true              │
│                                                             │
│  Example Result:                                            │
│  ┌──────────┬──────────────┬────────────────┬───────┐    │
│  │ venue_id │     name     │   time_zone    │ state │    │
│  ├──────────┼──────────────┼────────────────┼───────┤    │
│  │   100    │ NY Office    │America/New_York│   4   │    │
│  │   200    │ London HQ    │Europe/London   │   4   │    │
│  └──────────┴──────────────┴────────────────┴───────┘    │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 3: Build Timezone-Aware Query                        │
│  - Convert UTC timestamps to venue local time              │
│  - Calculate lower_bound_local (midnight in venue TZ)      │
│  - Calculate upper_bound_local (current time in venue TZ)  │
│                                                             │
│  SQL Fragment:                                              │
│  (ts AT TIME ZONE 'UTC') AT TIME ZONE time_zone AS local_time│
│  date_trunc('day', ('2024-01-15 05:00:00'::timestamp      │
│              without time zone at time zone 'UTC')         │
│              at time zone time_zone) AS lower_bound_local  │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 4: Query Reboot Counts from Database                 │
│  - Source: reboots_5_m table                               │
│  - Filter: local_time >= lower_bound_local                 │
│           AND local_time < upper_bound_local               │
│                                                             │
│  Example for NY Office (UTC time 05:00 = NY midnight):    │
│  Lower bound: 2024-01-15 00:00:00 EST                     │
│  Upper bound: 2024-01-15 00:00:00 EST (just started day)  │
│  Reboots in window: Previous day's data checked           │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ Result: Reboot Counts DataFrame                            │
│  ┌────────┬──────────┬──────────┬───────────────┬────────┐│
│  │ org_id │ venue_id │ infra_id │ device_serial │ reboots││
│  ├────────┼──────────┼──────────┼───────────────┼────────┤│
│  │  1000  │   100    │  12345   │ aa:bb:cc:dd   │   5    ││
│  │  1000  │   100    │  12346   │ aa:bb:cc:ee   │   2    ││
│  │  2000  │   200    │  23456   │ bb:cc:dd:ee   │   4    ││
│  └────────┴──────────┴──────────┴───────────────┴────────┘│
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 5: Calculate Unexpected Reboots                      │
│  - Formula: total_reboots                                  │
│            - factory_reboots                               │
│            - admin_reboots                                 │
│            - upgrade_reboots                               │
│            - transfer_reboots                              │
│            - certupdate_reboots                           │
│            - fixedconfig_reboots                          │
│                                                             │
│  Example:                                                   │
│  Infra 12345: 7 total - 1 admin - 1 upgrade = 5 unexpected│
│  Infra 12346: 2 total - 0 excluded = 2 unexpected         │
│  Infra 23456: 5 total - 1 factory = 4 unexpected          │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 6: Aggregate by Infrastructure Device                │
│  - Group by: org_id, venue_id, infra_id, device_serial    │
│  - Sum: total unexpected reboots                           │
│  - Collect: infra_name, infra_category                     │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 7: Calculate Acknowledgement Metadata                │
│  - ack_time = lower_bound_local + 1 day (next midnight)   │
│  - duration = "7 days"                                      │
│  - Create metadata JSON payload                            │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 8: Join with Venue State                             │
│  - Get venue state for validation                          │
│  - Get venue name for display                              │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 9: Filter Above Threshold                            │
│  - Filter: total_reboots > 3                               │
│  - Filter: venue state = 4 (active)                        │
│                                                             │
│  Result: Alarms to Raise                                    │
│  ┌────────┬──────────┬──────────┬────────────────────┐    │
│  │org_id  │ venue_id │ infra_id │ unexpected_reboots │    │
│  ├────────┼──────────┼──────────┼────────────────────┤    │
│  │  1000  │   100    │  12345   │         5          │    │
│  │  2000  │   200    │  23456   │         4          │    │
│  └────────┴──────────┴──────────┴────────────────────┘    │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 10: Process Each Alarm (raiseRebootAlarm)             │
│  - Called for ALL devices above threshold                  │
│  - For each row in "Alarms to Raise"                       │
│  - Check if alarm already exists in database               │
│  ┌─────────────────────────────────────────────────────┐  │
│  │ Case 1: Alarm does NOT exist                       │  │
│  │   → INSERT new alarm IMMEDIATELY (no timing check) │  │
│  │   → Publish Kafka event                            │  │
│  └─────────────────────────────────────────────────────┘  │
│  ┌─────────────────────────────────────────────────────┐  │
│  │ Case 2: Alarm ALREADY exists                       │  │
│  │   → Check timing (shouldExecute):                  │  │
│  │     • Infra: Is it midnight (00:00:00)?           │  │
│  │     • Venue: Is it even hour (00:00, 02:00, ...)?│  │
│  │   → If YES: UPDATE metadata (refresh counts)      │  │
│  │   → If NO: Skip (prevents update spam)            │  │
│  └─────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 11: Filter Alarms for Acknowledgement                │
│  *** TIMING CHECK HAPPENS HERE (in DataFrame filter) ***  │
│  - Filter: total_reboots <= 1 (below threshold)            │
│  - Filter: upper_bound_local == midnight (infra)           │
│            OR even hour boundary (venue)                   │
│  - This WHERE clause filters data BEFORE calling function  │
│                                                             │
│  Spark code:                                                │
│    .where(col("total_reboots") <= 1 &&                     │
│           date_format(col("upper_bound_local"),            │
│                      "HH:mm:ss") === "00:00:00")           │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 12: Acknowledge Alarms (ackRebootAlarm)              │
│  - Called ONLY for devices that passed timing filter      │
│  - For each alarm to acknowledge:                          │
│    • Check if past (ack_time + duration)                   │
│    • Update: is_active = false, status = 'acknowledge'     │
│    • Move to closed_alerts table                           │
│    • Publish Kafka acknowledgement event                   │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
      END
```

---

## Timezone Conversion Flow

```
                UTC Timestamp from Job Execution
                              │
                              ▼
                ┌──────────────────────────┐
                │ Current UTC Time         │
                │ 2024-01-15 05:00:00 UTC  │
                └──────────────────────────┘
                              │
                              ▼
        ┌──────────────────────────────────────────┐
        │ Query with Timezone Conversion           │
        │                                          │
        │ (ts AT TIME ZONE 'UTC')                 │
        │   AT TIME ZONE time_zone                │
        └──────────────────────────────────────────┘
                              │
                ┌─────────────┴─────────────┐
                │                           │
                ▼                           ▼
    ┌────────────────────┐      ┌────────────────────┐
    │ Venue A            │      │ Venue B            │
    │ America/New_York   │      │ Europe/London      │
    │ UTC-5              │      │ UTC+0              │
    └────────────────────┘      └────────────────────┘
                │                           │
                ▼                           ▼
    ┌────────────────────┐      ┌────────────────────┐
    │ Local Time:        │      │ Local Time:        │
    │ 2024-01-15         │      │ 2024-01-15         │
    │ 00:00:00 EST       │      │ 05:00:00 GMT       │
    │ (Midnight!)        │      │ (Morning)          │
    └────────────────────┘      └────────────────────┘
                │                           │
                ▼                           ▼
    ┌────────────────────┐      ┌────────────────────┐
    │ Lower Bound:       │      │ Lower Bound:       │
    │ date_trunc('day',  │      │ date_trunc('day',  │
    │   local_time)      │      │   local_time)      │
    │ = 2024-01-15       │      │ = 2024-01-15       │
    │   00:00:00 EST     │      │   00:00:00 GMT     │
    └────────────────────┘      └────────────────────┘
                │                           │
                ▼                           ▼
    ┌────────────────────┐      ┌────────────────────┐
    │ Upper Bound:       │      │ Upper Bound:       │
    │ Current local time │      │ Current local time │
    │ = 2024-01-15       │      │ = 2024-01-15       │
    │   00:00:00 EST     │      │   05:00:00 GMT     │
    └────────────────────┘      └────────────────────┘
                │                           │
                ▼                           ▼
    ┌────────────────────┐      ┌────────────────────┐
    │ Window Duration:   │      │ Window Duration:   │
    │ Just started       │      │ 5 hours into day   │
    │ (0 seconds)        │      │ (from 00:00-05:00) │
    │                    │      │                    │
    │ Checks PREVIOUS    │      │ Counts CURRENT     │
    │ day's reboots      │      │ day's reboots      │
    └────────────────────┘      └────────────────────┘


Key Insight:
═══════════════════════════════════════════════════════════
Same UTC moment (05:00 UTC) means different things:
- NY: Midnight (check yesterday's full day)
- London: 5am (still counting today's reboots)
```

---

## Threshold Decision Tree (Infrastructure-Level)

```
                Infrastructure Reboot Data Loaded
                              │
                              ▼
                ┌──────────────────────────┐
                │ Convert UTC to Venue     │
                │ Local Timezone           │
                └──────────────────────────┘
                              │
                              ▼
                ┌──────────────────────────┐
                │ Calculate Daily Window   │
                │ (day start to current)   │
                └──────────────────────────┘
                              │
                              ▼
                ┌──────────────────────────┐
                │ Sum Unexpected Reboots   │
                │ (exclude legitimate)     │
                └──────────────────────────┘
                              │
                ┌─────────────┴─────────────┐
                │                           │
         Reboots <= 3                  Reboots > 3
                │                           │
                ▼                           ▼
    ┌────────────────────┐      ┌────────────────────┐
    │  Below Threshold   │      │  Above Threshold   │
    │  No Alarm          │      │  Check More        │
    └────────────────────┘      └────────────────────┘
                                            │
                                            ▼
                                ┌────────────────────┐
                                │ Is venue state = 4?│
                                │ (Active)           │
                                └────────────────────┘
                                            │
                            ┌───────────────┴───────────────┐
                            │                               │
                    state != 4                          state = 4
                            │                               │
                            ▼                               ▼
                ┌────────────────────┐          ┌────────────────────┐
                │  SKIP              │          │ Check Existing     │
                │  (Test venue)      │          │ Alarm              │
                └────────────────────┘          └────────────────────┘
                                                            │
                                        ┌───────────────────┴───────────┐
                                        │                               │
                                No Existing Alarm                Alarm Exists
                                        │                               │
                                        ▼                               ▼
                            ┌────────────────────┐        ┌─────────────────────┐
                            │  INSERT NEW ALARM  │        │  Check Timing      │
                            │  IMMEDIATELY       │        │  (shouldExecute)   │
                            │  status = 'open'   │        └────────────────────┘
                            │  is_active = true  │                    │
                            │                    │        ┌───────────┴──────────┐
                            │  ✓ No timing check!│        │                      │
                            └────────────────────┘   Midnight/         NOT correct
                                        │           Even Hour               time
                                        ▼                │                   │
                            ┌────────────────────┐      ▼                   ▼
                            │  Publish Kafka     │ ┌────────────┐  ┌──────────────┐
                            │  (category: alert) │ │  UPDATE    │  │  SKIP        │
                            └────────────────────┘ │  METADATA  │  │  (prevents   │
                                        │          │  Refresh   │  │   spam)      │
                                        │          │  counts    │  └──────────────┘
                                        │          └────────────┘        │
                                        │                │               │
                                        └────────────────┴───────────────┘
                                                         ▼
                                            ┌────────────────────────┐
                                            │   ALARM ACTIVE         │
                                            │   (Monitor ongoing)    │
                                            └────────────────────────┘
```

---

## Alarm Lifecycle State Diagram (Infrastructure-Level)

```
                    ┌──────────────────────────┐
                    │ Infrastructure Device    │
                    │ Reboots Accumulating     │
                    └──────────────────────────┘
                              │
                              ▼
                    ┌──────────────────────────┐
                    │ Daily Count Reaches > 3  │
                    │ (Unexpected reboots)     │
                    │ e.g., at 2:30 PM         │
                    └──────────────────────────┘
                              │
                              ▼
                    ┌──────────────────────────┐
                    │ Next 5-Minute Job Cycle  │
                    │ e.g., 2:35 PM            │
                    │ Detects threshold breach │
                    └──────────────────────────┘
                              │
                              ▼
                    ┌──────────────────────────┐
                    │ Check if Alarm Exists    │
                    │ in Database              │
                    └──────────────────────────┘
                              │
                ┌─────────────┴─────────────┐
                │                           │
         No Existing Alarm          Alarm Already Exists
                │                           │
                ▼                           ▼
    ┌────────────────────────┐   ┌──────────────────────┐
    │  INSERT NEW ALARM      │   │  Check Timing        │
    │  *** IMMEDIATELY ***   │   │  (shouldExecute)     │
    │  alert_code: alr_14    │   │                      │
    │  status: open          │   │  If midnight:        │
    │  is_active: true       │   │    UPDATE metadata   │
    │  impact: Critical (2)  │   │  Else:               │
    │  ack_time: tomorrow    │   │    Skip (no spam)    │
    │    midnight + 7 days   │   └──────────────────────┘
    │  duration: 7 days      │              │
    │  raised_at: 2:35 PM ✓  │              │
    └────────────────────────┘              │
                │                           │
                ▼                           │
    ┌────────────────────────┐             │
    │  Publish Kafka Event   │             │
    │  category: 'alert'     │             │
    │  status: 'active'      │             │
    └────────────────────────┘             │
                │                           │
                └───────────┬───────────────┘
                            ▼
                ┌────────────────────────────┐
                │   ALARM ACTIVE             │
                │   (Monitor ongoing)        │
                │   Updates at midnight only │
                └────────────────────────────┘
                            │
            ┌───────────────┴───────────────┐
            │                               │
     Still > 3 Reboots             Drops to <= 1 Reboot
     (Next Midnight)                (Next Midnight)
            │                               │
            ▼                               ▼
┌──────────────────────┐       ┌──────────────────────────┐
│  REMAIN ACTIVE       │       │  Check Ack Window        │
│  Update metadata     │       │  ack_time + duration     │
│  Impact: Critical    │       └──────────────────────────┘
└──────────────────────┘                   │
            │                   ┌───────────┴──────────┐
            │                   │                      │
            │             Not Past Window        Past Window
            │                   │                      │
            │                   ▼                      ▼
            │       ┌──────────────────┐   ┌──────────────────┐
            │       │  DOWNGRADE       │   │  ACKNOWLEDGE     │
            │       │  Impact: Minor   │   │  status: ack     │
            │       │  Still active    │   │  is_active: false│
            │       └──────────────────┘   └──────────────────┘
            │                   │                      │
            │                   │                      ▼
            │                   │          ┌──────────────────┐
            │                   │          │  Move to         │
            │                   │          │  closed_alerts   │
            │                   │          └──────────────────┘
            │                   │                      │
            │                   │                      ▼
            │                   │          ┌──────────────────┐
            │                   │          │  Publish Kafka   │
            │                   │          │  category:       │
            │                   │          │  'alert_ack'     │
            │                   │          └──────────────────┘
            │                   │                      │
            │                   │                      ▼
            │                   │          ┌──────────────────┐
            │                   │          │  ALARM CLOSED    │
            │                   │          │  (Historical)    │
            │                   │          └──────────────────┘
            │                   │
            └───────────────────┴─► Loop back to next midnight check
```

---

## Venue-Level Flow (venue_alr_14) - 2-Hour Windows

```
START: 5-Minute Job Cycle
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 1: Calculate 2-Hour Window Boundaries                │
│  - Current UTC: 2024-01-15 07:00:00                       │
│  - Convert to venue timezone                               │
│                                                             │
│  For venue in EST (UTC-5):                                 │
│  - Local time: 2024-01-15 02:00:00 EST                    │
│  - Lower bound: 2024-01-15 00:00:00 EST                   │
│  - Upper bound: 2024-01-15 02:00:00 EST                   │
│  - Window: 2 hours (00:00-02:00)                          │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 2: Query Reboots in 2-Hour Window                    │
│  - Source: reboots_5_m table                               │
│  - Filter by venue timezone boundaries                     │
│  - Result: All reboots in current 2-hour period            │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 3: Aggregate to Site Level                           │
│  - Group by: org_id, site_id (parent venue)                │
│  - Sum: ALL infrastructure reboots in venue                │
│  - Calculate: Total unexpected reboots                     │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ Example Result:                                             │
│  ┌────────┬──────────┬────────────────────┬─────────────┐ │
│  │org_id  │ site_id  │ total_reboots      │ upper_bound │ │
│  ├────────┼──────────┼────────────────────┼─────────────┤ │
│  │  1000  │   100    │        15          │ 02:00:00    │ │
│  │  2000  │   200    │         8          │ 02:00:00    │ │
│  └────────┴──────────┴────────────────────┴─────────────┘ │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 4: Calculate Acknowledgement Metadata                │
│  - ack_time = lower_bound_local + 2 hours                  │
│  - duration = "24 hours"                                    │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 5: Filter Above Threshold                            │
│  - Filter: total_reboots > 10                              │
│  - Filter: venue state = 4 (active)                        │
│                                                             │
│  Result: Site 100 with 15 reboots → ALARM CANDIDATE       │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 6: Check Execution Timing                            │
│  - Is upper_bound_local at even hour? (00:00, 02:00, ...) │
│  - Is it exactly on the hour? (minute = 0, second = 0)    │
│  - If NO → SKIP alarm operations                           │
│  - If YES → PROCEED with alarm operations                  │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 7: Process Venue-Level Alarm                         │
│  - Check if alarm exists for venue                         │
│  - If NOT exists: INSERT new alarm                         │
│  - If exists: UPDATE metadata                              │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 8: Acknowledge if Resolved                           │
│  - Check: total_reboots <= 1                               │
│  - Check: At even hour boundary                            │
│  - Check: Past ack_time + 24 hours                         │
│  - Action: Acknowledge and close alarm                     │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
      END
```

---

## 2-Hour Window Diagram (Venue-Level)

```
Venue in EST Timezone
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

24-Hour Day Divided into 2-Hour Windows:
┌────────┬────────┬────────┬────────┬────────┬────────┬────────┬────────┬────────┬────────┬────────┬────────┐
│00:00-  │02:00-  │04:00-  │06:00-  │08:00-  │10:00-  │12:00-  │14:00-  │16:00-  │18:00-  │20:00-  │22:00-  │
│02:00   │04:00   │06:00   │08:00   │10:00   │12:00   │14:00   │16:00   │18:00   │20:00   │22:00   │24:00   │
└────────┴────────┴────────┴────────┴────────┴────────┴────────┴────────┴────────┴────────┴────────┴────────┘
   W1       W2       W3       W4       W5       W6       W7       W8       W9      W10      W11      W12

Alarm Check Times (Even Hour Boundaries):
↓        ↓        ↓        ↓        ↓        ↓        ↓        ↓        ↓        ↓        ↓        ↓
02:00    04:00    06:00    08:00    10:00    12:00    14:00    16:00    18:00    20:00    22:00    00:00


Example Scenario:
═════════════════

Window 1 (00:00-02:00 EST):
  - 12 reboots detected
  - Check at 02:00 EST: 12 > 10 → ALARM RAISED ✓
  - ack_time = 04:00 EST (end of next window)
  - duration = 24 hours

Window 2 (02:00-04:00 EST):
  - 8 reboots detected
  - Check at 04:00 EST: 8 ≤ 10 → No new alarm
  - Existing alarm remains active (not past ack_time + 24h)

Window 3 (04:00-06:00 EST):
  - 3 reboots detected
  - Check at 06:00 EST: 3 ≤ 10 → No new alarm
  - Existing alarm remains active

... (continue throughout day)

Next Day, Window 1 (00:00-02:00 EST):
  - 1 reboot detected
  - Check at 02:00 EST: 1 ≤ 1 ✓
  - Current: Next day 02:00 EST
  - Ack deadline: Previous day 04:00 EST + 24h = Today 04:00 EST
  - Not yet past ack deadline (02:00 < 04:00)
  - Downgrade to Minor, remain active

Window 2 (02:00-04:00 EST):
  - 0 reboots detected
  - Check at 04:00 EST: 0 ≤ 1 ✓
  - Current: Today 04:00 EST
  - Ack deadline: Today 04:00 EST ✓ (exactly at deadline)
  - Action: ACKNOWLEDGE ALARM ✓


UTC vs. Local Time Mapping:
═══════════════════════════════════════════════════════

EST (UTC-5):
00:00 EST = 05:00 UTC
02:00 EST = 07:00 UTC
04:00 EST = 09:00 UTC
...

Job runs every 5 minutes in UTC:
05:00 UTC → Check if 00:00 EST (yes) → Process
05:05 UTC → Check if 00:05 EST (no) → Skip
05:10 UTC → Check if 00:10 EST (no) → Skip
...
07:00 UTC → Check if 02:00 EST (yes) → Process ✓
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
│ reboots  │  │  Venue       │
│ _5_m     │  │  (timezone)  │
└──────────┘  └──────────────┘
    │               │
    └───────┬───────┘
            │
            ▼
┌─────────────────────────────────────────────────────────────────────┐
│                      TIMEZONE CONVERSION                            │
│                                                                     │
│  ┌──────────────┐      ┌──────────────┐      ┌──────────────┐    │
│  │ UTC to Local │ ───► │ Calculate    │ ───► │ Window       │    │
│  │ Time         │      │ Windows      │      │ Filtering    │    │
│  └──────────────┘      └──────────────┘      └──────────────┘    │
└─────────────────────────────────────────────────────────────────────┘
            │
            ▼
┌─────────────────────────────────────────────────────────────────────┐
│                      SPARK PROCESSING                               │
│                                                                     │
│  ┌──────────────┐      ┌──────────────┐      ┌──────────────┐    │
│  │ Group &      │ ───► │ Calculate    │ ───► │ Exclude      │    │
│  │ Aggregate    │      │ Unexpected   │      │ Legitimate   │    │
│  │              │      │ Reboots      │      │ Reboots      │    │
│  └──────────────┘      └──────────────┘      └──────────────┘    │
│                                                                     │
│  ┌──────────────┐      ┌──────────────┐      ┌──────────────┐    │
│  │ Threshold    │ ───► │ Timing       │ ───► │ Venue State  │    │
│  │ Check        │      │ Check        │      │ Validation   │    │
│  │ (> 3 or >10) │      │ (Midnight/   │      │ (state = 4)  │    │
│  │              │      │  Even Hour)  │      │              │    │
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
│raiseReboot   │  │ackReboot     │
│Alarm()       │  │Alarm()       │
└──────────────┘  └──────────────┘
    │               │
    └───────┬───────┘
            │
┌─────────────────┴─────────────────────────────────────────────┐
│                      OUTPUT DESTINATIONS                      │
└───────────────────────────────────────────────────────────────┘
            │
    ┌───────┴───────┐
    │               │
    ▼               ▼
┌──────────┐  ┌──────────────┐
│PostgreSQL│  │    Kafka     │
│  Tables  │  │   Events     │
└──────────┘  └──────────────┘
    │               │
┌───┴───┐       ┌───┴────┐
│alerts │       │alert_ack│
│closed │       └────────┘
│_alerts│
└───────┘
```

---

## Timing Execution Flow

```
5-Minute Job Execution Pattern
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

Infrastructure-Level (Midnight Check):
════════════════════════════════════════

UTC Time:  04:55  05:00  05:05  05:10  05:15  05:20  05:25  05:30  05:35
           │     │     │     │     │     │     │     │     │
EST Local: 23:55  00:00  00:05  00:10  00:15  00:20  00:25  00:30  00:35
           │     │     │     │     │     │     │     │     │
Check?     NO    YES✓  NO    NO    NO    NO    NO    NO    NO
           │     │     │     │     │     │     │     │     │
Action:    Skip  Process  Skip  Skip  Skip  Skip  Skip  Skip  Skip
                 Alarms


Venue-Level (Even Hour Check):
════════════════════════════════

UTC Time:  06:55  07:00  07:05  07:10  08:55  09:00  09:05  09:10
           │     │     │     │     │     │     │     │
EST Local: 01:55  02:00  02:05  02:10  03:55  04:00  04:05  04:10
           │     │     │     │     │     │     │     │
Check?     NO    YES✓  NO    NO    NO    YES✓  NO    NO
           │     │     │     │     │     │     │     │
Action:    Skip  Process  Skip  Skip  Skip  Process  Skip  Skip
                 Alarms                     Alarms


Combined View for Multiple Venues:
═══════════════════════════════════════════════════════════════

UTC Time: 05:00:00 (Single moment)
│
├─ Venue A (EST, UTC-5)
│  Local: 00:00:00 (midnight)
│  Infra Check: YES ✓
│  Venue Check: YES ✓ (even hour)
│
├─ Venue B (GMT, UTC+0)
│  Local: 05:00:00 (5am)
│  Infra Check: NO (not midnight)
│  Venue Check: NO (odd hour)
│
├─ Venue C (JST, UTC+9)
│  Local: 14:00:00 (2pm)
│  Infra Check: NO (not midnight)
│  Venue Check: YES ✓ (even hour)
│
└─ Venue D (AEDT, UTC+11)
   Local: 16:00:00 (4pm)
   Infra Check: NO (not midnight)
   Venue Check: YES ✓ (even hour)


shouldExecute Logic:
════════════════════════════════════════════════════════

For Infrastructure Level:
┌─────────────────────────────────────────┐
│ if (upperBoundLocalDT.toLocalTime       │
│     .equals(java.time.LocalTime.MIDNIGHT))│
│   → Execute ✓                           │
│ else                                    │
│   → Skip                                │
└─────────────────────────────────────────┘

For Venue Level:
┌─────────────────────────────────────────┐
│ if (upperBoundLocalDT.getMinute == 0 && │
│     upperBoundLocalDT.getSecond == 0 && │
│     upperBoundLocalDT.getHour % 2 == 0) │
│   → Execute ✓                           │
│ else                                    │
│   → Skip                                │
└─────────────────────────────────────────┘
```

---

## Acknowledgement Decision Flow

```
Every 5-Minute Cycle (at appropriate timing)
         │
         ▼
┌─────────────────────────────────────────┐
│ Load Active Reboot Alarms from DB      │
│ WHERE alert_code IN                     │
│   ('alr_14', 'venue_alr_14')           │
│ AND is_active = true                    │
└─────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│ Active Alarms:                          │
│ ┌────────┬──────────┬──────────────┐   │
│ │infra_id│  venue_id│  alert_code  │   │
│ ├────────┼──────────┼──────────────┤   │
│ │  12345 │   100    │   alr_14     │   │
│ │  12346 │   100    │   alr_14     │   │
│ │  NULL  │   200    │ venue_alr_14 │   │
│ └────────┴──────────┴──────────────┘   │
└─────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│ Current Reboot Counts:                  │
│ (From recent detection)                 │
│ ┌────────┬──────────┬──────────────┐   │
│ │infra_id│  venue_id│ total_reboots│   │
│ ├────────┼──────────┼──────────────┤   │
│ │  12345 │   100    │      1       │   │
│ │  12346 │   100    │      5       │   │
│ │  NULL  │   200    │      2       │   │
│ └────────┴──────────┴──────────────┘   │
└─────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│ Decision Logic for Each Alarm:         │
│                                         │
│ Infra 12345 (alr_14):                  │
│   - Reboots: 1 ≤ 1 ✓                   │
│   - Timing: Midnight ✓                 │
│   - Ack window check...                │
│                                         │
│ Infra 12346 (alr_14):                  │
│   - Reboots: 5 > 3 ✗                   │
│   - Still problematic                  │
│   - Keep alarm active                  │
│                                         │
│ Venue 200 (venue_alr_14):              │
│   - Reboots: 2 ≤ 1 ✓                   │
│   - Timing: Even hour ✓                │
│   - Ack window check...                │
└─────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│ For Infra 12345:                        │
│ Check Ack Window                        │
│                                         │
│ ack_time = 2024-01-16 00:00:00        │
│ duration = 7 days                       │
│ deadline = 2024-01-23 00:00:00         │
│ current = 2024-01-24 00:00:00          │
│                                         │
│ current >= deadline? YES ✓              │
└─────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│ ACKNOWLEDGE ALARM 12345                 │
│                                         │
│ Step 1: Update severity to Minor       │
│ Step 2: BEGIN TRANSACTION               │
│ Step 3: Update is_active = false       │
│         alert_status = 'acknowledge'    │
│ Step 4: DELETE from alerts RETURNING * │
│ Step 5: INSERT into closed_alerts      │
│ Step 6: COMMIT TRANSACTION              │
│ Step 7: Publish Kafka ACK event        │
└─────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│ For Venue 200:                          │
│ Check Ack Window                        │
│                                         │
│ ack_time = 2024-01-15 02:00:00        │
│ duration = 24 hours                     │
│ deadline = 2024-01-16 02:00:00         │
│ current = 2024-01-16 04:00:00          │
│                                         │
│ current >= deadline? YES ✓              │
└─────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│ ACKNOWLEDGE ALARM for Venue 200        │
│ (Same transaction process as above)    │
└─────────────────────────────────────────┘
```

---

## Severity Transition Flow

```
Alarm Lifecycle with Severity Changes
══════════════════════════════════════════════════════════

Day 1 - Alarm Raised:
┌────────────────────────────────────────┐
│ Reboots: 5                             │
│ Status: open                           │
│ is_active: true                        │
│ Impact: Critical (2)                   │
│ ack_time: Day 2 00:00                  │
│ duration: 7 days                       │
└────────────────────────────────────────┘
         │
         ▼
Day 2 - Still Problematic:
┌────────────────────────────────────────┐
│ Reboots: 4                             │
│ Status: open                           │
│ is_active: true                        │
│ Impact: Critical (2)                   │
│ Metadata: Updated                      │
└────────────────────────────────────────┘
         │
         ▼
Day 3 - Improves (at ack_time):
┌────────────────────────────────────────┐
│ Reboots: 1                             │
│ Status: open                           │
│ is_active: true                        │
│ Impact: Minor (0) ← DOWNGRADED         │
│ Reason: Reboots ≤ 1 at ack_time       │
└────────────────────────────────────────┘
         │
         ▼
Day 4-8 - Remains Stable:
┌────────────────────────────────────────┐
│ Reboots: 0-1                           │
│ Status: open                           │
│ is_active: true                        │
│ Impact: Minor (0)                      │
│ Note: Still active, monitoring         │
└────────────────────────────────────────┘
         │
         ▼
Day 9 - Acknowledgement Window Passes:
┌────────────────────────────────────────┐
│ Reboots: 0                             │
│ Status: acknowledge ← CHANGED          │
│ is_active: false ← CHANGED             │
│ Impact: Minor (0)                      │
│ Moved to: closed_alerts table          │
└────────────────────────────────────────┘


Severity Update Query:
═════════════════════════════════════════

Update Severity to Minor (before acknowledgement):
───────────────────────────────────────────────────
UPDATE alerts 
SET alert_impact = 0 
WHERE infra_id = ? 
  AND is_active = true 
  AND alert_code = 'alr_14' 
  AND ((metadata_payload->>'ack_time')::timestamp 
       < 'current_time')


Visual Representation:
═════════════════════════════════════════

Impact Level Over Time:

Critical (2) │ ███████████████
             │                 
Major (1)    │                 
             │                 
Minor (0)    │                 ████████████████████
             └─────────────────────────────────────────
             Day1  Day2  Day3  Day4  ...  Day9

             ↑           ↑                 ↑
             Raised    Downgraded    Acknowledged
```

---

## Complete Example: Infrastructure Alarm Lifecycle

```
Device: AP-Floor1-01 (infra_id: 12345)
Venue: NY Office (venue_id: 100, timezone: America/New_York)
══════════════════════════════════════════════════════════════════════

Day 1 - January 15, 2024
─────────────────────────────────────────

Timeline (EST):
00:00 - Day starts (reset counter)
02:30 - Power glitch → Reboot #1
05:15 - Power glitch → Reboot #2
09:45 - Power glitch → Reboot #3
14:20 - Power glitch → Reboot #4
18:00 - Power restored (stable after this)

Reboot Types:
  Total: 4
  - Admin: 0
  - Upgrade: 0
  - Factory: 0
  - Other (unexpected): 4

Job Execution Throughout Day (every 5 minutes):
00:05 EST (05:05 UTC) → Count: 0, NOT midnight → Skip
00:10 EST (05:10 UTC) → Count: 0, NOT midnight → Skip
...
02:35 EST (07:35 UTC) → Count: 1, NOT midnight → Skip
...
14:25 EST (19:25 UTC) → Count: 4, NOT midnight → Skip
...
23:55 EST (04:55 UTC) → Count: 4, NOT midnight → Skip


Day 2 - January 16, 2024 (Next Day)
─────────────────────────────────────────

00:00 EST (05:00 UTC) - MIDNIGHT CHECK:
┌─────────────────────────────────────────┐
│ Query Execution:                        │
│                                         │
│ SELECT ... FROM reboots_5_m            │
│ WHERE local_time >= 2024-01-15 00:00  │
│   AND local_time < 2024-01-16 00:00   │
│                                         │
│ Result: 4 unexpected reboots yesterday │
│                                         │
│ Threshold Check:                        │
│   4 > 3 ✓                              │
│   venue state = 4 ✓                    │
│   Timing: midnight ✓                   │
└─────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│ INSERT NEW ALARM                        │
│                                         │
│ alert_code: alr_14                      │
│ infra_id: 12345                         │
│ venue_id: 100                           │
│ status: open                            │
│ is_active: true                         │
│ alert_impact: 2 (Critical)              │
│ metadata:                               │
│   {                                     │
│     "infra_id": 12345,                  │
│     "infra_name": "AP-Floor1-01",       │
│     "infra_category": "access_point",   │
│     "ack_time": "2024-01-17T00:00:00", │
│     "duration": "7 days"                │
│   }                                     │
└─────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│ Kafka Event Published (omitted in code)│
│ category: alert                         │
│ status: active                          │
└─────────────────────────────────────────┘


Day 2 - Rest of day (Jan 16):
─────────────────────────────────────────
00:05-23:55 EST → Job runs every 5 min
                  Alarm exists, NOT midnight → Skip updates
                  Counting today's reboots

Today's reboots: 0 (power fixed!)


Day 3 - January 17, 2024
─────────────────────────────────────────

00:00 EST (05:00 UTC) - MIDNIGHT CHECK:
┌─────────────────────────────────────────┐
│ Query Yesterday's Reboots:              │
│   Result: 0 unexpected reboots          │
│                                         │
│ Threshold Check:                        │
│   0 ≤ 1 ✓ (below threshold)            │
│                                         │
│ Alarm Exists: YES (raised Day 1 14:25) │
│                                         │
│ Ack Window Check:                       │
│   ack_time: 2024-01-16 00:00:00        │
│   duration: 7 days                      │
│   deadline: 2024-01-23 00:00:00        │
│   current: 2024-01-17 00:00:00         │
│   current < deadline → NOT YET          │
└─────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│ ACTION: DOWNGRADE SEVERITY              │
│                                         │
│ UPDATE alerts                           │
│ SET alert_impact = 0 (Minor)            │
│ WHERE infra_id = 12345                  │
│   AND alert_code = 'alr_14'            │
│   AND is_active = true                  │
│   AND ack_time <= current_time          │
│                                         │
│ Alarm remains ACTIVE but downgraded     │
└─────────────────────────────────────────┘


Days 4-8 (Jan 18-22):
─────────────────────────────────────────
Each day at midnight:
  - Reboots: 0-1
  - Alarm: Remains active (Minor severity)
  - Waiting for ack window to pass


Day 9 - January 24, 2024
─────────────────────────────────────────

00:00 EST (05:00 UTC) - MIDNIGHT CHECK:
┌─────────────────────────────────────────┐
│ Query Yesterday's Reboots:              │
│   Result: 0 unexpected reboots          │
│                                         │
│ Threshold: 0 ≤ 1 ✓                     │
│                                         │
│ Ack Window Check:                       │
│   deadline: 2024-01-24 00:00:00        │
│   current: 2024-01-24 00:00:00         │
│   current >= deadline ✓ YES!            │
└─────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│ ACTION: ACKNOWLEDGE ALARM               │
│                                         │
│ BEGIN TRANSACTION;                      │
│                                         │
│ UPDATE alerts                           │
│ SET is_active = false,                  │
│     alert_status = 'acknowledge',       │
│     updated_at = now()                  │
│ WHERE infra_id = 12345                  │
│   AND alert_code = 'alr_14'            │
│   AND is_active = true                  │
│   AND (ack_time + duration) <= now()    │
│ RETURNING *;                            │
│                                         │
│ DELETE FROM alerts                      │
│ WHERE id = <alarm_id>                   │
│ RETURNING *;                            │
│                                         │
│ INSERT INTO closed_alerts               │
│ SELECT * FROM deleted_row;              │
│                                         │
│ COMMIT;                                 │
└─────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│ Kafka Acknowledgement Event Published  │
│                                         │
│ {                                       │
│   "category": "alert_ack",              │
│   "alert_code": "alr_14",               │
│   "status": "inactive",                 │
│   "alarm_id": <id>,                     │
│   "metadata": {                         │
│     "infra_id": 12345,                  │
│     "infra_name": "AP-Floor1-01",       │
│     ...                                 │
│   }                                     │
│ }                                       │
└─────────────────────────────────────────┘


Summary:
════════════════════════════════════════
Duration: 9 days (Jan 15 - Jan 24)
Raised: Day 2 at midnight
Downgraded: Day 3 at midnight (to Minor)
Acknowledged: Day 9 at midnight
Stable period: 7 days after ack_time
Final status: Closed, in closed_alerts table
```

---

## Edge Case: Daylight Saving Time Transition

```
Spring Forward: March 10, 2024 (EST → EDT)
══════════════════════════════════════════════════════════

Normal Day (March 9):
─────────────────────
00:00 EST ────► 24:00 EST (24-hour day)
   │                 │
   └─────────────────┘
   Full 24-hour window


DST Transition Day (March 10):
───────────────────────────────
00:00 EST ────► 01:59:59 EST
                     ↓
               03:00:00 EDT ────► 23:59:59 EDT
   │                                    │
   └────────────────────────────────────┘
   Only 23-hour window (2:00-2:59 skipped)


Impact on Reboot Counting:
───────────────────────────────

Reboot at 01:30 EST → Counted ✓
Reboot at 03:30 EDT → Counted ✓
(No reboots can occur at 02:XX because that hour doesn't exist)

Window: 00:00 EST to 23:59 EDT
Duration: 23 hours (instead of 24)

Threshold: Still > 3 reboots
Impact: Minimal (shorter window)


PostgreSQL Timezone Handling:
───────────────────────────────

The database automatically handles DST:

SELECT (ts AT TIME ZONE 'UTC') 
       AT TIME ZONE 'America/New_York' AS local_time
FROM reboots_5_m

Result:
2024-03-10 01:00:00 EST
2024-03-10 01:30:00 EST
2024-03-10 03:00:00 EDT ← Jumped forward
2024-03-10 03:30:00 EDT

No manual adjustment needed!


Fall Back: November 3, 2024 (EDT → EST):
═════════════════════════════════════════

01:00:00 EDT ────► 01:59:59 EDT
                     ↓
               01:00:00 EST ────► 01:59:59 EST
               (Repeats 1:00-1:59)

25-hour day (1:00-1:59 happens twice)

Reboot at 01:30 EDT → Counted
Reboot at 01:30 EST → Also counted (different timestamp)

Window: 00:00 EDT to 23:59 EST
Duration: 25 hours

Impact: Longer counting window
        Potentially more reboots counted
        But still same threshold (> 3)
```

---

**Document Version**: 1.0  
**Last Updated**: 2026-05-13  
**Author**: Based on implementation in spark_codepush repository  
**Related**: REBOOT_ALARM_DOCUMENTATION.md


