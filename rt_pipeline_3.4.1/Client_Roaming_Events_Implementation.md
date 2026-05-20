# Client Roaming Events Implementation

## Overview

This document details the implementation of client roaming events in the RT Pipeline system, specifically focusing on how roaming is handled in non-CGW (Controller) environments versus CGW environments.

## Architecture Overview

### Environment Detection

The system determines its operating mode using the `CGW_MODE` environment variable:

```python
is_cgw_enabled = True if os.environ.get("CGW_MODE") is not None and os.environ.get("CGW_MODE").lower() == 'true' else False
```
---

## Roaming Detection Logic

### 1. Core Roaming Detection Algorithm

The roaming detection logic operates on two main scenarios:

#### Scenario 1: Same Device Serial - Different Network Parameters

```python
if db_device_serial == event_details.get("device_serial"):
    if db_userdevice_status.lower() == "connected" and event_details.get("event_type").lower() == "client.join":
        if (event_details.get("client_type") != "wired") and ((db_ssid.lower() != event_details.get("ssid").lower()) or (db_band.lower() != event_details.get("band").lower())):
            logger.debug(f"Roaming logic for device: {db_device_serial}")
            event_details["event_type"] = "client.roaming.pipeline"
            event_details["userdevice_status"] = "connected"
```

**Conditions for Roaming:**
- Client is already connected (`db_userdevice_status == "connected"`)
- New event is `client.join`
- Client type is **wireless** (not wired)
- **SSID has changed** OR **band has changed**

#### Scenario 2: Different Device Serial - Client Migration

```python
else:  # Different device serial
    if (db_userdevice_status.lower() == "connected" and event_details.get("event_type").lower() == "client.join" and event_details.get("client_type") != "wired"):
        logger.debug("Roaming logic for new device")
        event_details["event_type"] = "client.roaming.pipeline"
        event_details["userdevice_status"] = "connected"
```

**Conditions for Inter-Device Roaming:**
- Client was connected to a different device
- New event is `client.join` on different device
- Client type is **wireless**

### 2. Explicit Migration Event Handling

```python
if event_type == "client.migrate":
    source_payload = payload.get("source_payload")
    event_details["event_type"] = "client.roaming.pipeline"
    event_details["userdevice_status"] = "connected"
```

**Purpose:** Handles explicit migration events and converts them to standardized roaming events.

---

## Roaming Event Payload Structure

### Enhanced Payload Data

When roaming is detected, the system creates a comprehensive payload capturing the transition:

```python
event_details["payload"] = json.dumps({
    "source": "realtime",  # or "realtime_migrate"
    "new_infra_id": event_details.get("infra_id"),
    "old_infra_id": db_infra_id,
    "old_band": db_band,
    "new_band": event_details.get("band"),
    "old_channel": db_channel,
    "new_channel": event_details.get("channel"),
    "old_signal": db_rssi,
    "new_signal": event_details.get("rssi"),
    "old_ssid": db_ssid,
    "new_ssid": event_details.get("ssid"),
    "old_aaa_server": db_aaa_server,
    "new_aaa_server": event_details.get("aaa_server"),
    "old_aaa_port": db_aaa_port,
    "new_aaa_port": event_details.get("aaa_port"),
    "old_aaa_rtt": db_aaa_rtt,
    "new_aaa_rtt": event_details.get("aaa_rtt"),
    "old_aaa_username": db_aaa_username,
    "new_aaa_username": event_details.get("aaa_username"),
    "old_aaa_replymsg": db_aaa_replymsg,
    "new_aaa_replymsg": event_details.get("aaa_replymsg"),
    "old_vlan_id": db_vlan_id,
    "new_vlan_id": new_vlan_id,
})
```

### Data Categories Captured

| Category | Old Values | New Values |
|----------|------------|------------|
| **Infrastructure** | old_infra_id | new_infra_id |
| **Radio Parameters** | old_band, old_channel, old_signal | new_band, new_channel, new_signal |
| **Network** | old_ssid, old_vlan_id | new_ssid, new_vlan_id |
| **AAA/Authentication** | old_aaa_server, old_aaa_port, old_aaa_rtt, old_aaa_username, old_aaa_replymsg | new_aaa_server, new_aaa_port, new_aaa_rtt, new_aaa_username, new_aaa_replymsg |

---

## IP Address Tracking

### Client IP Mapping Process

```python
def process_client_ip_mapping(self, event_description: str, event_details: dict, inner_payload: dict, event_metadata_json: dict) -> None:
    # 1. Get client identity (AAA username > MAC address)
    identity = self._get_client_identity(aaa_username, client_mac)
    
    # 2. Get current and previous IPv4 addresses
    current_ipv4 = self._extract_client_ip(inner_payload)
    previous_ipv4s = self._get_last_client_ipv4(identity, org_id)
    
    # 3. Detect IP changes and generate events
    if current_ipv4 not in previous_ipv4s:
        event_type = "pipeline.client.ip_change"
        # Generate webhook for IP change
```

**Features:**
- **Identity Priority**: AAA username takes precedence over MAC address
- **Change Detection**: Compares current IP with historical IPs
- **Notification**: Generates webhooks for IP address changes

---

## Error Handling and Edge Cases

### 1. Duplicate Event Detection

```python
elif (db_userdevice_status.lower() == "disconnected" and event_details.get("event_type").lower() == "client.leave"):
    logger.debug(f"Getting duplicate leave event for device: {db_device_serial}")
    is_event_valid = False
```

### 2. Band-Specific Leave Events

```python
elif (db_userdevice_status.lower() == "connected" and event_details.get("event_type").lower() == "client.leave" and event_details.get("band") is not None and db_band.lower() != event_details.get("band").lower() and event_details.get("client_type") != "wired"):
    logger.debug(f"Getting client leave event for other band for device: {db_device_serial}")
    is_event_valid = False
```

### 3. Missing Data Population

For `client.leave` events, the system populates missing data from historical records:

```python
def populate_client_leave_data(self, inner_payload: dict, payload: dict, infra_metadata: dict) -> None:
    ue_last_recorded_stats = self._get_client_last_recorded_stats(inner_payload.get("client"), infra_metadata.get("org_id"))
    
    if ue_last_recorded_stats:
        if not inner_payload.get("ssid"):
            inner_payload["ssid"] = ue_last_recorded_stats.get("ssid")
        if not payload.get("band"):
            inner_payload["band"] = ue_last_recorded_stats.get("band")
        if not inner_payload.get("channel"):
            inner_payload["channel"] = ue_last_recorded_stats.get("channel")
```

---

## Conclusion

The client roaming events implementation in non-CGW environments provides comprehensive client mobility tracking with intelligent roaming detection, real-time state management, and detailed event logging. The system effectively distinguishes between different types of client movements and provides rich contextual data for network analysis and troubleshooting.

The key innovation is the automatic detection of roaming scenarios based on network parameter changes (SSID, band) and device migrations, converting simple join events into enriched roaming events with full transition context.