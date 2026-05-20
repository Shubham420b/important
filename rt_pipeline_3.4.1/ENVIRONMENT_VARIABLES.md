# Environment Variables Configuration

This document lists all the environment variables used in the RT Pipeline.

## Firmware Upgrade Reboot Detection

These variables control the firmware upgrade reboot detection feature, which correlates firmware update success events with device reboot events to accurately identify firmware upgrade-related reboots.

### FIRMWARE_UPGRADE_REBOOT_WINDOW
- **Description**: Maximum time window (in seconds) between firmware update success event and reboot detection to correlate them
- **Type**: Integer
- **Default**: `600` (10 minutes)
- **Example**: `FIRMWARE_UPGRADE_REBOOT_WINDOW=600`
- **Usage**: When a reboot is detected, the system checks if a firmware update success event occurred within this time window. If yes, the reboot is attributed to the firmware upgrade.

### FIRMWARE_UPGRADE_REDIS_TTL
- **Description**: Redis Time-To-Live (in seconds) for firmware upgrade tracking keys
- **Type**: Integer
- **Default**: `600` (10 minutes)
- **Example**: `FIRMWARE_UPGRADE_REDIS_TTL=600`
- **Usage**: Controls how long firmware upgrade pending events are stored in Redis before automatic cleanup. Should be equal to or greater than `FIRMWARE_UPGRADE_REBOOT_WINDOW`.

### FIRMWARE_UPGRADE_REBOOT_REASON
- **Description**: The reboot reason to use when a firmware upgrade is detected
- **Type**: String
- **Default**: `user-initiated`
- **Example**: `FIRMWARE_UPGRADE_REBOOT_REASON=user-initiated`
- **Options**: 
  - `user-initiated` - Indicates the upgrade was user-triggered
  - `firmware-upgrade` - Explicitly states it's a firmware upgrade
  - Any custom string value
- **Usage**: This value is set as the reboot reason in the database and events when a reboot is correlated with a firmware update.

## Setting Environment Variables

### Docker/Container Environments
Add to your `docker-compose.yml` or Kubernetes deployment:
```yaml
environment:
  - FIRMWARE_UPGRADE_REBOOT_WINDOW=600
  - FIRMWARE_UPGRADE_REDIS_TTL=600
  - FIRMWARE_UPGRADE_REBOOT_REASON=user-initiated
```

### Local Development
Export in your shell or add to `.env` file:
```bash
export FIRMWARE_UPGRADE_REBOOT_WINDOW=600
export FIRMWARE_UPGRADE_REDIS_TTL=600
export FIRMWARE_UPGRADE_REBOOT_REASON=user-initiated
```

### Systemd Service
Add to your service file:
```ini
[Service]
Environment="FIRMWARE_UPGRADE_REBOOT_WINDOW=600"
Environment="FIRMWARE_UPGRADE_REDIS_TTL=600"
Environment="FIRMWARE_UPGRADE_REBOOT_REASON=user-initiated"
```

## Tuning Recommendations

### For Slow Networks or Large Firmware Files
If devices take longer to download and apply firmware updates:
```bash
FIRMWARE_UPGRADE_REBOOT_WINDOW=900  # 15 minutes
FIRMWARE_UPGRADE_REDIS_TTL=900
```

### For Fast Networks or Small Firmware Files
If devices typically upgrade and reboot quickly:
```bash
FIRMWARE_UPGRADE_REBOOT_WINDOW=300  # 5 minutes
FIRMWARE_UPGRADE_REDIS_TTL=300
```

### For Stricter Correlation
To reduce false positives (only very close events are correlated):
```bash
FIRMWARE_UPGRADE_REBOOT_WINDOW=180  # 3 minutes
FIRMWARE_UPGRADE_REDIS_TTL=180
```

## Monitoring

Monitor the following log messages to verify correct operation:

### Successful Firmware Upgrade Caching
```
Cached firmware upgrade event | Device: <serial> | From: <old_version> | To: <new_version> | TTL: 600s
```

### Successful Reboot Correlation
```
Reboot correlated with firmware upgrade | Device: <serial> | Time delta: 45.23s | From: <old_version> | To: <new_version> | Reboot reason set to: user-initiated
```

### No Correlation Found
```
No firmware upgrade correlation found. Fetching reboot reason from Redis/DB
```

### Event Outside Time Window
```
Firmware upgrade event found but outside time window | Device: <serial> | Time delta: 750.00s | Max window: 600s
```
