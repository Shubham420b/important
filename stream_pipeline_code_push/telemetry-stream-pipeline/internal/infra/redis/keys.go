package redis

import "fmt"

// Centralized key schema. These functions are the only place where
// production Redis key strings are constructed.
//
// Keys are intentionally lowercase MAC strings without separators so
// callers don't have to remember to normalize.

// InfraMetadataKey returns the hash key holding stable infrastructure
// metadata (org_id, venue_id, infra_id, infra_category, etc.). The
// key is the bare device_serial.
func InfraMetadataKey(deviceSerial string) string {
	return deviceSerial
}

// InfraStatsKey returns the hash key holding mutable per-device state
// (infra_status, dhcp_vsi_object, public_ip, reboot_reason, ...).
// Format: "<device_serial>_stats".
func InfraStatsKey(deviceSerial string) string {
	return deviceSerial + "_stats"
}

// WebhookQueueKey returns the counter key the webhook dispatcher uses
// for per-MSP queue depth. Format: "webhook_event_queue_<msp_id>".
func WebhookQueueKey(mspID int64) string {
	return fmt.Sprintf("webhook_event_queue_%d", mspID)
}

// IdentityKey returns the HASH key the auth service writes for a
// UUID-format identity_id. The notification flow's identity-hydration
// reads `email` and `user_name`.
func IdentityKey(identityID string) string {
	return "identity:" + identityID
}

// APIKeyKey returns the HASH key for a numeric (non-UUID) identity.
// Only `user_name` is read; email is forced nil.
func APIKeyKey(identityID string) string {
	return "api_key:" + identityID
}

// VenueKey returns the HASH key holding cached venue metadata —
// fields venue_id, venue_name, state. Populated externally on
// first-touch and by us on cache fill.
func VenueKey(venueID int64) string {
	return fmt.Sprintf("venue_%d", venueID)
}

// DNSUnreachableKey returns the per-device SET of currently-failing
// DNS hosts. Members are the host strings. Note this differs from
// the simple-alarm sets (CPU_alarms etc.) which are keyed globally
// by alarm code with `<infra_id>` members.
func DNSUnreachableKey(deviceSerial string) string {
	return deviceSerial + "_dns_unreachable"
}

// FirmwareUpgradePendingKey returns the HASH key for tracking firmware
// upgrade state. Format: "firmware_upgrade_pending:<device_serial>".
// Fields: timestamp, event_type ("success" | "failure"), reboot_consumed (bool).
func FirmwareUpgradePendingKey(deviceSerial string) string {
	return "firmware_upgrade_pending:" + deviceSerial
}
