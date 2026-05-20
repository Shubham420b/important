# Rogue Alarm System - Flow Diagrams

## High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         ROGUE ALARM SYSTEM                              │
│                    (Runs Every 30 Minutes)                              │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                    ┌───────────────┴───────────────┐
                    │                               │
                    ▼                               ▼
        ┌────────────────────┐          ┌────────────────────┐
        │   DATA COLLECTION  │          │   DATA COLLECTION  │
        │     (Delta Lake)   │          │   (PostgreSQL)     │
        └────────────────────┘          └────────────────────┘
                    │                               │
                    ├───────────────┬───────────────┤
                    ▼               ▼               ▼
        ┌─────────────────┐ ┌─────────────┐ ┌──────────────┐
        │ Neighbour Stats │ │ BSSID Stats │ │ BSSID Mapping│
        │  (Scans from    │ │(Legitimate  │ │(Current      │
        │   APs)          │ │ BSSIDs)     │ │ Assignments) │
        └─────────────────┘ └─────────────┘ └──────────────┘
                    │               │               │
                    └───────────────┴───────────────┘
                                    │
                                    ▼
                    ┌────────────────────────────────┐
                    │      DETECTION LOGIC           │
                    │  (Compare & Categorize)        │
                    └────────────────────────────────┘
                                    │
                    ┌───────────────┴───────────────┐
                    ▼                               ▼
        ┌────────────────────┐          ┌────────────────────┐
        │  RAISE NEW ALARMS  │          │  ACKNOWLEDGE OLD   │
        │                    │          │      ALARMS        │
        └────────────────────┘          └────────────────────┘
                    │                               │
                    ├───────────────┬───────────────┤
                    ▼               ▼               ▼
        ┌─────────────────┐ ┌──────────────┐ ┌──────────────┐
        │ PostgreSQL      │ │ Closed_Alerts│ │ Kafka Events │
        │ alerts table    │ │ table        │ │ Published    │
        └─────────────────┘ └──────────────┘ └──────────────┘
```

---

## Detection Flow

```
START: 30-Minute Job Execution
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 1: Load Infrastructure BSSID Stats                    │
│  - Read from Delta Lake (30-min window)                    │
│  - Filter: org_id, venue_id NOT NULL                       │
│  - Handle distributed venue hierarchy                      │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 2: Aggregate Legitimate BSSIDs                        │
│  - Group by: org_id, venue_id, ssid, band, network_id     │
│  - Collect all legitimate BSSIDs into array               │
│  - Result: Reference list of known good BSSIDs            │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 3: Load Neighbour Scan Results                        │
│  - Read infra_neighbour_stats (Delta Lake)                 │
│  - Contains BSSIDs detected by scanning APs                │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 4: Identify Rogue BSSIDs                              │
│  - Left join: Neighbour scans + Legitimate BSSIDs         │
│  - Filter: BSSID NOT IN legitimate array                   │
│  - Result: Potential rogue BSSIDs                          │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 5: Load Infrastructure BSSID Mapping                  │
│  - Read from PostgreSQL database                           │
│  - Contains current BSSID assignments                      │
│  - Includes infrastructure status                          │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 6: Categorize Rogue BSSIDs                            │
│                                                             │
│  Join rogue BSSIDs with mapping table                      │
│                                                             │
│  If BSSID NOT in mapping → Category 1 (Rogue)             │
│  If BSSID in mapping + status='disconnected' → Category 2  │
│  If BSSID in mapping + status='connected' → Category 3     │
│                         (Normal, skip)                      │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 7: Rank and Aggregate                                 │
│  - Rank reporters by RSSI (strongest signal first)         │
│  - Take top 5 reporters per BSSID                          │
│  - Group by: org_id, venue_id, bssid, category            │
│  - Collect reporter details into array                     │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 8: Venue Validation                                   │
│  - Join with Venue table                                   │
│  - Filter: venue state = 4 (Active)                        │
│  - Filter: org_id, venue_id, venue_name NOT NULL          │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 9: Raise Alarms                                       │
│  - For each detected rogue:                                │
│    • Check if alarm already exists                         │
│    • If not, insert into alerts table                      │
│    • Publish Kafka event                                   │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│ STEP 10: Acknowledge Resolved Alarms                       │
│  - Load active venue_alr_9 alarms from DB                  │
│  - Left anti-join with current detections                  │
│  - For each alarm no longer detected:                      │
│    • Update status to 'acknowledge'                        │
│    • Move to closed_alerts table                           │
│    • Publish Kafka acknowledgement event                   │
└─────────────────────────────────────────────────────────────┘
         │
         ▼
      END
```

---

## Category Decision Tree

```
                    Neighbour Scan Detects BSSID
                              │
                              ▼
                    ┌──────────────────────┐
                    │ Is BSSID in          │
                    │ Legitimate BSSID     │───Yes───► Category 3
                    │ Stats Array?         │          (Normal, No Alarm)
                    └──────────────────────┘
                              │
                              No
                              ▼
                    ┌──────────────────────┐
                    │ Potential Rogue      │
                    │ BSSID Identified     │
                    └──────────────────────┘
                              │
                              ▼
                    ┌──────────────────────┐
                    │ Check BSSID in       │
                    │ Infrastructure       │
                    │ Mapping Table        │
                    └──────────────────────┘
                              │
                ┌─────────────┴─────────────┐
                │                           │
            Not Found                   Found
                │                           │
                ▼                           ▼
        ┌───────────────┐         ┌──────────────────┐
        │  Category 1   │         │ Check Infra      │
        │  Rogue AP     │         │ Status           │
        └───────────────┘         └──────────────────┘
                │                           │
                │                 ┌─────────┴─────────┐
                │                 │                   │
                │           disconnected          connected
                │                 │                   │
                │                 ▼                   ▼
                │         ┌───────────────┐   ┌──────────────┐
                │         │  Category 2   │   │  Category 3  │
                │         │  Offline AP   │   │  Normal      │
                │         └───────────────┘   │  (Skip)      │
                │                 │           └──────────────┘
                │                 │
                └─────────────────┴─────────────┐
                                                │
                                                ▼
                                    ┌────────────────────┐
                                    │   RAISE ALARM      │
                                    │  venue_alr_9       │
                                    └────────────────────┘
```

---

## Alarm Lifecycle State Diagram

```
                    ┌──────────────────────┐
                    │  ROGUE AP DETECTED   │
                    │  (Not in legit list) │
                    └──────────────────────┘
                              │
                              ▼
                    ┌──────────────────────┐
                    │  Check if alarm      │
                    │  already exists      │
                    └──────────────────────┘
                              │
                ┌─────────────┴─────────────┐
                │                           │
           Exists                     Does Not Exist
                │                           │
                ▼                           ▼
        ┌───────────────┐         ┌──────────────────┐
        │  Skip         │         │  INSERT ALARM    │
        │  (No Action)  │         │  status='open'   │
        └───────────────┘         │  is_active=true  │
                                  └──────────────────┘
                                          │
                                          ▼
                                  ┌──────────────────┐
                                  │  Publish Kafka   │
                                  │  Alert Event     │
                                  │  category:'alert'│
                                  └──────────────────┘
                                          │
                                          ▼
                            ┌──────────────────────────┐
                            │   ALARM ACTIVE           │
                            │   (Monitoring for 30min) │
                            └──────────────────────────┘
                                          │
                                          │
                        ┌─────────────────┴─────────────────┐
                        │                                   │
            Still Detected (Next Cycle)         Not Detected (Next Cycle)
                        │                                   │
                        ▼                                   ▼
            ┌──────────────────────┐         ┌──────────────────────────┐
            │  REMAIN ACTIVE       │         │  UPDATE ALARM            │
            │  (No Change)         │         │  status='acknowledge'    │
            └──────────────────────┘         │  is_active=false         │
                        │                    └──────────────────────────┘
                        │                                   │
                        │                                   ▼
                        │                    ┌──────────────────────────┐
                        │                    │  INSERT to closed_alerts │
                        │                    └──────────────────────────┘
                        │                                   │
                        │                                   ▼
                        │                    ┌──────────────────────────┐
                        │                    │  Publish Kafka ACK Event │
                        │                    │  category:'alert_ack'    │
                        │                    └──────────────────────────┘
                        │                                   │
                        │                                   ▼
                        │                    ┌──────────────────────────┐
                        │                    │  ALARM CLOSED            │
                        │                    │  (Historical Record)     │
                        │                    └──────────────────────────┘
                        │
                        └─► Loop back to next 30-min cycle
```

---

## Data Flow Diagram

```
┌─────────────────────────────────────────────────────────────────────┐
│                        INPUT SOURCES                                │
└─────────────────────────────────────────────────────────────────────┘

    ┌──────────────────┐         ┌──────────────────┐
    │  Delta Lake      │         │  PostgreSQL      │
    │  (Bronze Bucket) │         │  Database        │
    └──────────────────┘         └──────────────────┘
            │                            │
    ┌───────┴───────┐          ┌─────────┴─────────┐
    │               │          │                   │
    ▼               ▼          ▼                   ▼
┌─────────┐  ┌──────────┐  ┌──────────┐  ┌──────────────┐
│Neighbour│  │  BSSID   │  │ BSSID    │  │Infrastructure│
│ Stats   │  │  Stats   │  │ Mapping  │  │ & Venue      │
│(30-min) │  │(30-min)  │  │(Current) │  │ Tables       │
└─────────┘  └──────────┘  └──────────┘  └──────────────┘
     │            │              │              │
     └────────────┴──────────────┴──────────────┘
                      │
                      ▼
┌─────────────────────────────────────────────────────────────────────┐
│                      SPARK PROCESSING                               │
│                                                                     │
│  ┌──────────────┐      ┌──────────────┐      ┌──────────────┐    │
│  │ Join & Filter│ ───► │ Categorize   │ ───► │ Aggregate    │    │
│  │ Operations   │      │ Rogue APs    │      │ & Rank       │    │
│  └──────────────┘      └──────────────┘      └──────────────┘    │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
                      │
            ┌─────────┴─────────┐
            │                   │
            ▼                   ▼
    ┌──────────────┐    ┌──────────────┐
    │  New Rogue   │    │  Resolved    │
    │  Detections  │    │  Rogues      │
    └──────────────┘    └──────────────┘
            │                   │
            ▼                   ▼
    ┌──────────────┐    ┌──────────────┐
    │ raiseAlarms()│    │ ackAlarms()  │
    └──────────────┘    └──────────────┘
            │                   │
            └─────────┬─────────┘
                      │
┌─────────────────────┴─────────────────────────────────────────────┐
│                      OUTPUT DESTINATIONS                          │
└───────────────────────────────────────────────────────────────────┘
            │
    ┌───────┴───────┐
    │               │
    ▼               ▼
┌──────────┐  ┌──────────────┐
│PostgreSQL│  │    Kafka     │
│ Tables   │  │   Events     │
└──────────┘  └──────────────┘
    │               │
┌───┴───┐       ┌───┴────┐
│alerts │       │ alert  │
│closed │       │alert_ack│
│_alerts│       └────────┘
└───────┘
```

---

## Distributed Venue Hierarchy Example

```
Organization: Acme Corp (org_id: 1000)
│
├─ Site Venue: Main Campus (venue_id: 100, type: 1 - Site)
   │
   ├─ Building A (venue_id: 101, parent: 100)
   │  ├─ Floor 1 (venue_id: 102, parent: 101)
   │  │  ├─ AP-001 ✓ (detects rogue)
   │  │  └─ AP-002 ✓ (detects rogue)
   │  │
   │  └─ Floor 2 (venue_id: 103, parent: 101)
   │     └─ AP-003 ✓
   │
   └─ Building B (venue_id: 104, parent: 100)
      └─ AP-004 ✓


Rogue AP Detection Flow:
========================
1. AP-001 in venue 102 detects rogue BSSID XX:XX:XX:XX:XX:XX
2. AP-002 in venue 102 also detects same BSSID

Processing:
3. System identifies venue 102 is child of 101, which is child of 100
4. Rolls up to parent site venue_id: 100
5. Creates alarm with:
   - venue_id: 100 (Main Campus - Site level)
   - reported_by: [
       {infra_id: AP-001, venue: 102},
       {infra_id: AP-002, venue: 102}
     ]

Result:
✓ Single alarm at site level (venue 100)
✓ Shows which building/floor detected it (102)
✓ Allows site-wide security monitoring
```

---

## RSSI-based Reporter Selection

```
Rogue AP Location: XX:XX:XX:XX:XX:XX

Detected by 8 APs with different signal strengths:
┌─────────┬──────────┬──────────────┐
│ AP ID   │   RSSI   │   Distance   │
├─────────┼──────────┼──────────────┤
│ AP-201  │   -38    │   Closest    │ ◄─── Selected (Rank 1)
│ AP-205  │   -42    │   Very Close │ ◄─── Selected (Rank 2)
│ AP-203  │   -45    │   Close      │ ◄─── Selected (Rank 3)
│ AP-210  │   -47    │   Near       │ ◄─── Selected (Rank 4)
│ AP-207  │   -49    │   Medium     │ ◄─── Selected (Rank 5)
│ AP-208  │   -52    │   Far        │ ◄─── Not included
│ AP-215  │   -58    │   Very Far   │ ◄─── Not included
│ AP-220  │   -65    │   Furthest   │ ◄─── Not included
└─────────┴──────────┴──────────────┘

Window Function: ROW_NUMBER() OVER (PARTITION BY bssid ORDER BY rssi_avg DESC)
Filter: row_num <= 5

Benefits:
• Top 5 provide good location triangulation
• Strongest signals = most reliable detection
• Limits data payload size
• Helps narrow down physical location
```

---

## Timing Diagram

```
Time:    00:00        00:30        01:00        01:30        02:00
         │            │            │            │            │
Cycle 1: ├────────────┤
         │ Collect    │
         │ 00:00-00:30│
         │ Process    │
         │ Detect     │
         │ Alarm      │
         └────────────┘
                      │
Cycle 2:              ├────────────┤
                      │ Collect    │
                      │ 00:30-01:00│
                      │ Process    │
                      │ Still there│
                      │ Keep alarm │
                      └────────────┘
                                   │
Cycle 3:                           ├────────────┤
                                   │ Collect    │
                                   │ 01:00-01:30│
                                   │ Process    │
                                   │ Not detected│
                                   │ ACK alarm  │
                                   └────────────┘


Example with Rogue AP:
═════════════════════════════════════════════════════

00:15 - Rogue AP starts broadcasting
00:30 - Cycle 1 processes, DETECTS, raises alarm
01:00 - Cycle 2 processes, STILL DETECTED, alarm remains
01:15 - Rogue AP powered off
01:30 - Cycle 3 processes, NOT DETECTED, acknowledges alarm

Maximum Detection Latency: 30 minutes
Auto-Acknowledgement Latency: 30 minutes after resolution
```

---

## Error Handling Flow

```
                    Start Alarm Processing
                            │
                            ▼
                ┌────────────────────────┐
                │  Try: Process Rogue    │
                │  Detection Logic       │
                └────────────────────────┘
                            │
                    ┌───────┴───────┐
                    │               │
                Success         Exception
                    │               │
                    ▼               ▼
        ┌────────────────┐  ┌──────────────────┐
        │ raiseAlarms()  │  │ Log Error        │
        └────────────────┘  │ Continue Job     │
                    │       │ (Non-blocking)   │
                    │       └──────────────────┘
                    ▼
        ┌────────────────────────┐
        │ For each alarm:        │
        │   Check if exists in DB│
        └────────────────────────┘
                    │
            ┌───────┴───────┐
            │               │
        Exists         New Alarm
            │               │
            ▼               ▼
    ┌─────────────┐  ┌──────────────┐
    │ Skip        │  │ Try: Insert  │
    │ (Log info)  │  └──────────────┘
    └─────────────┘         │
                    ┌───────┴───────┐
                    │               │
                Success        Failure
                    │               │
                    ▼               ▼
        ┌────────────────┐  ┌──────────────┐
        │ Publish Kafka  │  │ Rollback     │
        │ (Try-Catch)    │  │ Log Error    │
        └────────────────┘  │ Continue Next│
                            └──────────────┘
                            
        Continue with next alarm...
```

---

## Database Transaction Flow (Acknowledgement)

```
ackAlarms() Called
        │
        ▼
┌───────────────────────────────────────┐
│ BEGIN TRANSACTION                     │
│ (setAutoCommit = false)               │
└───────────────────────────────────────┘
        │
        ▼
┌───────────────────────────────────────┐
│ Step 1: UPDATE alerts table           │
│  - Set is_active = false              │
│  - Set alert_status = 'acknowledge'   │
│  - Update updated_at                  │
│  RETURNING *                          │
└───────────────────────────────────────┘
        │
        ▼
┌───────────────────────────────────────┐
│ Collect updated alarm IDs             │
│ (Store in memory)                     │
└───────────────────────────────────────┘
        │
        ▼
┌───────────────────────────────────────┐
│ Step 2: For each updated ID           │
│  DELETE from alerts                   │
│  RETURNING *                          │
└───────────────────────────────────────┘
        │
        ▼
┌───────────────────────────────────────┐
│ Step 3: INSERT into closed_alerts     │
│  (from DELETE results)                │
│  ON CONFLICT do update                │
└───────────────────────────────────────┘
        │
    ┌───┴────┐
    │        │
Success    Failure
    │        │
    ▼        ▼
┌────────┐ ┌──────────┐
│ COMMIT │ │ ROLLBACK │
└────────┘ └──────────┘
    │
    ▼
┌───────────────────────────────────────┐
│ Publish Kafka Acknowledgement Events  │
└───────────────────────────────────────┘
```

---

## Band-Specific BSSID Matching

```
Infrastructure Device: AP-001
================================
MAC Address: AA:BB:CC:DD:EE:FF

BSSID Assignments:
┌──────────┬────────────────────────┐
│  Band    │       BSSID            │
├──────────┼────────────────────────┤
│  2G      │  AA:BB:CC:DD:EE:00     │
│  5G      │  AA:BB:CC:DD:EE:01     │
│  6G      │  AA:BB:CC:DD:EE:02     │
└──────────┴────────────────────────┘

Stored in infra_bssid_mapping:
- bssids_2g: ["AA:BB:CC:DD:EE:00"]
- bssids_5g: ["AA:BB:CC:DD:EE:01"]  
- bssids_6g: ["AA:BB:CC:DD:EE:02"]


Detection Logic:
================
Neighbour detects: AA:BB:CC:DD:EE:00 on 2G band

Check:
  IF band = '2G' AND 
     BSSID in bssids_2g array AND
     status = 'connected'
  THEN → Category 3 (Normal)
  
  IF band = '2G' AND 
     BSSID in bssids_2g array AND
     status = 'disconnected'
  THEN → Category 2 (Offline)
  
  IF band = '2G' AND 
     BSSID NOT in bssids_2g array
  THEN → Category 1 (Rogue)


Why Band-Specific?
==================
• Same MAC base, different last octet per band
• Must match band to correct BSSID array
• Prevents false positives from band mismatches
• Ensures accurate categorization
```

---

## End-to-End Example: Complete Flow

```
T=00:00 - Rogue AP Powers On
════════════════════════════════
    • BSSID: XX:XX:XX:XX:XX:XX
    • SSID: "EvilTwin"
    • Band: 5G, Channel: 40
    • Location: Near Building 102

T=00:05 - APs Start Detecting
════════════════════════════════
    AP-001 (venue 102): Scans → Detects XX:XX:XX:XX:XX:XX (RSSI: -38)
    AP-002 (venue 102): Scans → Detects XX:XX:XX:XX:XX:XX (RSSI: -42)
    AP-005 (venue 103): Scans → Detects XX:XX:XX:XX:XX:XX (RSSI: -55)

T=00:30 - Batch Job Cycle 1 Runs
════════════════════════════════
    Step 1: Load neighbour stats (00:00-00:30)
            → Finds 3 detections of XX:XX:XX:XX:XX:XX
    
    Step 2: Load legitimate BSSIDs
            → XX:XX:XX:XX:XX:XX NOT in list
    
    Step 3: Check infrastructure mapping
            → XX:XX:XX:XX:XX:XX NOT found
            → Category = 1 (Rogue)
    
    Step 4: Rank reporters by RSSI
            → AP-001 (rank 1)
            → AP-002 (rank 2)
            → AP-005 (rank 3)
    
    Step 5: Check venue state
            → Venue 102 is child of site 100
            → Site 100 has state = 4 ✓
    
    Step 6: Check for existing alarm
            → Query: venue=100, code='venue_alr_9', bssid=XX:XX:XX:XX:XX:XX
            → NOT FOUND
    
    Step 7: Insert alarm
            INSERT INTO alerts (
              venue_id: 100,
              alert_code: 'venue_alr_9',
              category: 1,
              metadata: {
                bssid: "XX:XX:XX:XX:XX:XX",
                reported_by: [AP-001, AP-002, AP-005]
              }
            )
            → alarm_id: 5001
    
    Step 8: Publish Kafka event
            Topic: CLOUD_EVENT_QUEUE_TOPIC
            Category: "alert"
            Status: "active"

T=01:00 - Batch Job Cycle 2 Runs
════════════════════════════════
    Step 1-5: Same detection
    Step 6: Check for existing alarm
            → FOUND (alarm_id: 5001)
            → SKIP (no action)
    
    Result: Alarm remains active

T=01:15 - Security Team Locates & Removes Rogue AP
════════════════════════════════
    • AP powered off
    • No longer broadcasting

T=01:30 - Batch Job Cycle 3 Runs
════════════════════════════════
    Step 1: Load neighbour stats (01:00-01:30)
            → XX:XX:XX:XX:XX:XX NOT detected
    
    Step 2: Load active alarms
            → alarm_id 5001 is active
    
    Step 3: Left anti-join
            → alarm 5001 NOT in current detections
            → Add to acknowledgement list
    
    Step 4: Begin transaction
            UPDATE alerts 
            SET is_active=false, status='acknowledge'
            WHERE alarm_id=5001
            
            DELETE FROM alerts WHERE alarm_id=5001
            RETURNING *
            
            INSERT INTO closed_alerts 
            SELECT * FROM deleted rows
    
    Step 5: Commit transaction
    
    Step 6: Publish Kafka acknowledgement
            Topic: CLOUD_EVENT_QUEUE_TOPIC
            Category: "alert_ack"
            Status: "inactive"
            alarm_id: 5001

T=01:31 - Complete
════════════════════════════════
    ✓ Alarm detected within 30 minutes
    ✓ Alarm active while threat present
    ✓ Auto-acknowledged within 30 minutes of removal
    ✓ Full audit trail in closed_alerts table
    ✓ Kafka events published for both raise and ack
```

---

This completes the flow diagram documentation!

