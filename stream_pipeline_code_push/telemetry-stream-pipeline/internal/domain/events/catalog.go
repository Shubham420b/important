// Package events owns the notification + topology event-processing
// pipeline. The catalog file holds the static event metadata —
// display names, description templates, impact, push-notification
// opt-in.
//
// IMPORTANT: every Lookup* function returns a *copy* of the catalog
// entry so per-message field assignments don't leak across messages
// via shared map references.
package events

import (
	"strings"
)

// Impact is the alert/event severity label. Used in webhooks and
// the impact column on the events table. Values are TitleCase
// strings — keep verbatim because downstream consumers parse them
// as-is.
type Impact string

const (
	ImpactMinor    Impact = "Minor"
	ImpactMajor    Impact = "Major"
	ImpactCritical Impact = "Critical"
)

// EventMeta is the per-event-type metadata stored in
// ap_events_json / cloud_events_json. The optional `*1` fields are
// populated only for events that have a venue-event variant
// (description1 / display_name1 form a fallback chain handled by
// the description renderer).
type EventMeta struct {
	DisplayName  string
	DisplayName1 string // venue-event display name (optional)
	Impact       Impact
	Description  string
	Description1 string // venue-event description (optional)

	// Push notification opt-in — populated for cloud_events_json
	// entries; zero-value for ap_events_json entries (ap events do
	// not push). The websocket/push delivery encoder reads these
	// fields directly for template substitution.
	EnablePushNotification     bool
	PushNotificationTitle      string
	PushNotificationDescr      string
}

// apEventsJSON enumerates AP-side events emitted on
// device_event_queue / infra_realtime / topology topics. None of
// these have push-notification opt-in.
var apEventsJSON = map[string]EventMeta{
	"unit.configuration_change": {
		DisplayName: "Configuration Updated",
		Impact:      ImpactMinor,
		Description: "An updated configuration was applied to the <>",
	},
	"unit.firmware_change": {
		DisplayName: "Firmware Update",
		Impact:      ImpactMajor,
		Description: "A firmware update was successful",
	},
	"client.join": {
		DisplayName: "Client Connected",
		Impact:      ImpactMinor,
		Description: "Client successfully connected",
	},
	"client.leave": {
		DisplayName: "Client Disconnected",
		Impact:      ImpactMinor,
		Description: "Client successfully disconnected",
	},
	"client.migrate": {
		DisplayName: "Client Migrated",
		Impact:      ImpactMinor,
		Description: "Client successfully migrated",
	},
	"client.key-mismatch": {
		DisplayName: "Client Key Mismatch",
		Impact:      ImpactCritical,
		Description: "Client authentication failed",
	},
	"health.memory": {
		DisplayName: "Memory Exhasuted", // typo preserved verbatim — consumers depend on it
		Impact:      ImpactCritical,
		Description: "<> high memory utilization",
	},
	"wired.carrier-up": {
		DisplayName: "Port Status Change",
		Impact:      ImpactMinor,
		Description: "Link on Port <name> on <infra_name> changed from Down to Up (<speed> Mbps/<duplex>)",
	},
	"wired.carrier-down": {
		DisplayName: "Port Status Change",
		Impact:      ImpactMajor,
		Description: "Link on Port <name> on <infra_name> changed from Up (<speed> Mbps/<duplex>) to Down",
	},
	"client.hostapd-radius": {
		DisplayName: "AAA Failure",
		Impact:      ImpactCritical,
		Description: "Failure received in AAA",
	},
	"stp.loop-detected": {
		DisplayName: "STP Loop Detected",
		Impact:      ImpactCritical,
		Description: "STP has detected a network loop on interface <port>",
	},
	"stp.loop-cleared": {
		DisplayName: "STP Loop Cleared",
		Impact:      ImpactMajor,
		Description: "STP has resolved the previously detected loop on interface <port>",
	},
	"stp.state-change": {
		DisplayName: "STP Port State Change Detected",
		Impact:      ImpactMinor,
		Description: "STP state changed from <old_state> to <new_state> on interface <port>",
	},
	"rstp.loop-detected": {
		DisplayName: "RSTP Loop Detected",
		Impact:      ImpactCritical,
		Description: "RSTP has detected a network loop on interface <port>",
	},
	"rstp.loop-cleared": {
		DisplayName: "RSTP Loop Cleared",
		Impact:      ImpactMajor,
		Description: "RSTP has resolved the previously detected loop on interface <port>",
	},
	"rstp.state-change": {
		DisplayName: "RSTP Port State Change Detected",
		Impact:      ImpactMinor,
		Description: "RSTP state changed from <old_state> to <new_state> on interface <port>",
	},
	"wifi.channel-switch": {
		DisplayName: "Channel Switch",
		Impact:      ImpactMinor,
		Description: "Channel changed from <old_channel> to <new_channel> on <band>",
	},
	"wifi.dfs-cac-started": {
		DisplayName: "DFS CAC Started",
		Impact:      ImpactMinor,
		Description: "DFS CAC started on channel <channel> (time: <cac_time>s) on <band>",
	},
	"wifi.dfs-cac-completed": {
		DisplayName: "DFS CAC Completed",
		Impact:      ImpactMinor,
		Description: "DFS CAC completed on channel <channel> on <band>",
	},
	"wifi.radar-detected": {
		DisplayName: "Radar Detected",
		Impact:      ImpactMajor,
		Description: "Radar detected on channels <channels>",
	},
}

// cloudEventsJSON enumerates cloud-side events from the
// cloud_event_queue topic. Several entries have venue-event variants
// (display_name1 / description1) and a subset opt into push
// notifications.
var cloudEventsJSON = map[string]EventMeta{
	"shasta.ap_blink": {
		DisplayName: "AP LED Blink",
		Impact:      ImpactMinor,
		Description: "LED blink operation initiated on <infra_name> by <user_name> (<email>)",
	},
	"shasta.configuration_success": {
		DisplayName: "Configuration Updated",
		Impact:      ImpactMinor,
		Description: "A new configuration was pushed to the <infra_category_name> (<infra_name>) after setting up the <operation>",
	},
	"shasta.factory_reset": {
		DisplayName: "Factory Reset",
		Impact:      ImpactCritical,
		Description: "The factory reset operation initiated on <infra_name> by <user_name> (<email>)",
	},
	"shasta.firmware_change": {
		DisplayName:  "Firmware Update",
		DisplayName1: "Firmware Update Started",
		Impact:       ImpactMajor,
		Description:  "A firmware update from <previous_version> to <current_version> has been started",
		Description1: "A firmware update from <previous_version> to <current_version> has been started",
	},
	"shasta.ap_reboot": {
		DisplayName: "Device Reboot Initiated",
		Impact:      ImpactCritical,
		Description: "The reboot operation initiated on <infra_name> by <user_name> (<email>)",
	},
	"shasta.wifi_scan": {
		DisplayName: "Wi-Fi Scan",
		Impact:      ImpactMinor,
		Description: "The Wi-Fi Scan operation initiated by <user_name> (<email>)",
	},
	"shasta.rtty": {
		DisplayName: "RTTY",
		Impact:      ImpactMinor,
		Description: "A Remote TTY (RTTY) connection to the <infra_category_name> (<infra_name>) initiated by <user_name> (<email>)",
	},
	"shasta.firmware_update_success": {
		DisplayName:  "Firmware Update Success",
		DisplayName1: "Firmware Update Finished",
		Impact:       ImpactMinor,
		Description:  "A firmware update from <previous_version> to <current_version> was successful",
		Description1: "A firmware update from <previous_version> to <current_version> has finished",
	},
	"shasta.firmware_update_failure": {
		DisplayName:            "Firmware Update Failure",
		DisplayName1:           "Firmware Update Finished",
		Impact:                 ImpactCritical,
		Description:            "A firmware update from <previous_version> to <current_version> has failed",
		Description1:           "A firmware update from <previous_version> to <current_version> has finished",
		EnablePushNotification: true,
		PushNotificationTitle:  "Upgrade Failure",
		PushNotificationDescr:  "<org_name>,<venue_name>,<infra_type>:<infra_name> -Failed firmware upgrade",
	},
	"shasta.configuration_mismatch_success": {
		DisplayName: "Configuration Fixed",
		Impact:      ImpactMinor,
		Description: "An updated configuration that failed to apply previously was now successfully applied to the <infra_category_name> (<infra_name>)",
	},
	"shasta.configuration_fail": {
		DisplayName:            "Configuration Failed",
		Impact:                 ImpactCritical,
		Description:            "An updated configuration failed to apply to the <infra_category_name> (<infra_name>). An automatic retry will occur. If this persists, please open a support ticket",
		EnablePushNotification: true,
		PushNotificationTitle:  "Configuration Failure",
		PushNotificationDescr:  "<org_name>,<venue_name>,<infra_type>:<infra_name> - Failed applying configuration",
	},
	"shasta.configuration_pending": {
		DisplayName: "Configuration Pending",
		Impact:      ImpactMinor,
		Description: "A new configuration is ready for <infra_category_name> (<infra_name>) when it comes online after setting up the <operation>",
	},
	"shasta.venue_configuration": {
		DisplayName: "Configuration Updated",
		Impact:      ImpactMinor,
		Description: "A new configuration was pushed to the Venue (<venue_name>) after setting up the <operation>",
	},
	"shasta.configuration_retry_success": {
		DisplayName: "Configuration Fixed",
		Impact:      ImpactMinor,
		Description: "An updated configuration that failed to apply previously was now successfully applied to the <infra_category_name> (<infra_name>)",
	},
	"shasta.location_place": {
		DisplayName: "Pin Placed on Floor-Plan",
		Impact:      ImpactMinor,
		Description: "A placement pin was added by <user_name> (<email>) for the <infra_category_name> (<infra_name>) to <floor_plan_name>",
	},
	"shasta.ap_image_upload": {
		DisplayName: "Installation Photo Added",
		Impact:      ImpactMinor,
		Description: "An installation photo of the <infra_category_name> (<infra_name>) was added by <user_name> (<email>)",
	},
	"shasta.initialize": {
		DisplayName: "Infrastructure Initialized",
		Impact:      ImpactMinor,
		Description: "The <infra_category_name> (<infra_name>) has connected to the cloud for the first time by <user_name>",
	},
	"shasta.validation": {
		DisplayName: "Validation Test Performed",
		Impact:      ImpactMinor,
		Description: "The AP (<infra_name>) was validated by <user_name> (<email>): <upload_speed> Mbps upload, <download_speed> Mbps download, <latency> ms latency, <rssi> dBm rssi, <channel> channel, <band> band",
	},
	"shasta.client.banned": {
		DisplayName: "Client Banned",
		Impact:      ImpactMajor,
		Description: "Client banned successfully",
	},
	"shasta.client.unbanned": {
		DisplayName: "Client Unbanned",
		Impact:      ImpactMajor,
		Description: "Client unbanned successfully",
	},
	"shasta.text_place": {
		DisplayName: "Pin Placed on Floor-Plan",
		Impact:      ImpactMinor,
		Description: "A text based placement was added by <user_name> (<email>) for the <infra_category_name> (<infra_name>) to <floor_plan_name>, room: <room>, location: <location>",
	},
	"shasta.location_place_update": {
		DisplayName: "Pin Placed on Floor-Plan",
		Impact:      ImpactMinor,
		Description: "A placement pin was updated by <user_name> (<email>) for the <infra_category_name> (<infra_name>) to <floor_plan_name>",
	},
	"shasta.text_place_update": {
		DisplayName: "Pin Placed on Floor-Plan",
		Impact:      ImpactMinor,
		Description: "A text based placement was updated by <user_name> (<email>) for the <infra_category_name> (<infra_name>) to <floor_plan_name>, room: <room>, location: <location>",
	},
	// venue-level event — no Description field, only Description1.
	"shasta.firmware_update_offline": {
		DisplayName:  "Firmware Update Delayed",
		DisplayName1: "Firmware Update Finished",
		Impact:       ImpactMajor,
		Description1: "A firmware update from <previous_version> to <current_version> has finished",
	},
	"shasta.infra_disable": {
		DisplayName: "Infrastructure Disabled",
		Impact:      ImpactMajor,
		// This description is not used on the pipeline side; kept
		// as a placeholder so the field is non-empty.
		Description: "Infrastructure got disabled",
	},
	"shasta.ping": {
		DisplayName: "ping",
		Impact:      ImpactMinor,
		Description: "Ping operation initiated by <user_name> (<email>)",
	},
	"shasta.trace_route": {
		DisplayName: "traceroute",
		Impact:      ImpactMinor,
		Description: "Trace route operation initiated by <user_name> (<email>)",
	},
	"shasta.dns_lookup": {
		DisplayName: "dnslookup",
		Impact:      ImpactMinor,
		Description: "DNS lookup operation initiated by <user_name> (<email>)",
	},
	"shasta.firmware_schedule_created": {
		DisplayName: "New Firmware Update Schedule Created",
		Impact:      ImpactMinor,
		Description: "A firmware update schedule has been created",
	},
	"shasta.firmware_schedule_started": {
		DisplayName: "Firmware Update Schedule Started",
		Impact:      ImpactMinor,
		Description: "A firmware update schedule has started execution",
	},
	"shasta.firmware_schedule_finished": {
		DisplayName: "Firmware Update Schedule Finished",
		Impact:      ImpactMinor,
		Description: "A firmware update schedule has finished execution",
	},
	// venue-level event — no Description, only Description1.
	"shasta.firmware_schedule_canceled": {
		DisplayName:  "Firmware Update Canceled",
		DisplayName1: "Firmware Update Finished",
		Impact:       ImpactMinor,
		Description1: "A firmware update from <previous_version> to <current_version> has finished",
	},

	// Pipeline-raised events. These originate inside the telemetry
	// pipeline itself (connection-flow status alerts, state-flow
	// reboot detection, events-flow IP change) and land on
	// cloud_event_queue alongside the externally-produced shasta.*
	// events.
	"pipeline.ap.up": {
		DisplayName: "AP Connected",
		Impact:      ImpactMinor,
		Description: "The AP has established a connection to the Cloud",
	},
	"pipeline.ap.down": {
		DisplayName: "AP Disconnected",
		Impact:      ImpactCritical,
		Description: "The AP has lost connection to the Cloud",
	},
	"pipeline.switch.up": {
		DisplayName: "Switch Connected",
		Impact:      ImpactMinor,
		Description: "The Switch has established a connection to the Cloud",
	},
	"pipeline.switch.down": {
		DisplayName: "Switch Disconnected",
		Impact:      ImpactCritical,
		Description: "The Switch has lost connection to the Cloud",
	},
	"pipeline.unit.boot-up": {
		DisplayName: "Device Reboot Detected",
		Impact:      ImpactCritical,
		Description: "A user initiated the reboot operation",
	},
	"pipeline.client.ip_change": {
		DisplayName: "Client IP Change",
		Impact:      ImpactMinor,
		Description: "The Client IP address has changed from <old_ipaddress> to <new_ipaddress>",
	},
}

// cloudEventsMapping translates the numeric type code shipped in
// cloud_event_queue messages to the canonical "shasta.*" event name.
// Two non-numeric entries (N1, N2) exist for ticket / firmware
// notifications. The "nofitication" typo in N1's value is preserved
// verbatim — consumers depend on it.
var cloudEventsMapping = map[string]string{
	"1":  "shasta.ap_blink",
	"2":  "shasta.configuration_success",
	"3":  "shasta.factory_reset",
	"4":  "shasta.firmware_change",
	"5":  "shasta.ap_reboot",
	"6":  "shasta.wifi_scan",
	"7":  "shasta.rtty",
	"8":  "shasta.firmware_update_success",
	"9":  "shasta.firmware_update_failure",
	"10": "shasta.configuration_mismatch_success",
	"11": "shasta.configuration_fail",
	"12": "shasta.venue_configuration",
	"13": "shasta.configuration_retry_success",
	"14": "shasta.location_place",
	"15": "shasta.ap_image_upload",
	"16": "shasta.initialize",
	"17": "shasta.validation",
	"18": "shasta.client.banned",
	"19": "shasta.client.unbanned",
	"20": "shasta.text_place",
	"21": "shasta.location_place_update",
	"22": "shasta.text_place_update",
	"23": "shasta.firmware_update_offline",
	"24": "shasta.infra_disable",
	"25": "shasta.ping",
	"26": "shasta.trace_route",
	"27": "shasta.dns_lookup",
	"28": "shasta.firmware_schedule_created",
	"29": "shasta.firmware_schedule_started",
	"30": "shasta.firmware_schedule_finished",
	"31": "shasta.firmware_schedule_canceled",
	"32": "shasta.configuration_pending",
	"N1": "shasta.nofitication.tickets",     // typo preserved verbatim — consumers depend on it
	"N2": "shasta.notification.firmware",

	// Pipeline-raised events flow through cloud_event_queue with the
	// literal type string as their code. Identity passthroughs keep
	// the dispatcher's CloudEventName(code) lookup happy.
	"pipeline.ap.up":            "pipeline.ap.up",
	"pipeline.ap.down":          "pipeline.ap.down",
	"pipeline.switch.up":        "pipeline.switch.up",
	"pipeline.switch.down":      "pipeline.switch.down",
	"pipeline.unit.boot-up":     "pipeline.unit.boot-up",
	"pipeline.client.ip_change": "pipeline.client.ip_change",
}

// alertsMappingJSON maps the alert type prefix (n0/n1/n2) to the
// alert_type column value written into the alerts table.
var alertsMappingJSON = map[string]string{
	"n0": "alarm",
	"n1": "ticket",
	"n2": "notification",
}

// rebootReasonMap is used by the pipeline.unit.boot-up webhook
// generator to translate the device-reported reason string to a UI
// display label. The "shasta-wd" prefix gets extra-detail
// concatenation in the consumer.
var rebootReasonMap = map[string]string{
	"factory":       "Factory Reset",
	"reboot":        "Reboot",
	"upgrade":       "Upgrade",
	"transfer":      "Cloud Transfer",
	"certupdate":    "Certificate Update",
	"fixedconfig":   "Configuration Update",
	"shasta-wd":     "Software Recovery",
	"upgradefailed": "Upgrade Failed",
	"crashlog":      "Crash Recovery",
	"recovery":      "Unknown",
	"socket":        "Unknown",
	"coldboot":      "Cold Boot",
	"bdfupdate":     "Country Code Change",
}

// gwLogsEventTypes is used by the notification flow's GW-logs branch
// — the presence of an entry says "this is a GW log message; route
// to device_logs". The integer value is written to the log_type
// column.
var gwLogsEventTypes = map[string]int{
	"log":       0,
	"crashlog":  1,
	"rebootlog": 2,
}

// LookupAPEvent returns a copy of the AP-side event metadata for the
// given event_type. The second return value is false when the event
// is unsupported; callers should treat the zero value as "no metadata".
//
// Returning a copy is intentional — callers may mutate the metadata
// per-message (e.g. injecting source/topic/event_type fields), and
// the copy keeps those mutations from leaking into the catalog.
func LookupAPEvent(eventType string) (EventMeta, bool) {
	v, ok := apEventsJSON[eventType]
	return v, ok
}

// LookupCloudEvent — same contract for cloud_events_json.
func LookupCloudEvent(eventType string) (EventMeta, bool) {
	v, ok := cloudEventsJSON[eventType]
	return v, ok
}

// CloudEventName resolves the numeric/string code carried in
// cloud_event_queue payloads to the canonical event name. Returns ""
// when the code is not in the mapping; callers treat that as an
// unsupported event.
func CloudEventName(code string) string {
	return cloudEventsMapping[code]
}

// AlertTypeName translates "n0"/"n1"/"n2" → "alarm"/"ticket"/"notification".
func AlertTypeName(prefix string) string {
	return alertsMappingJSON[prefix]
}

// RebootReason returns the display label for a device-reported reason
// string. On miss the input is returned unchanged. The
// "shasta-wd-<extra>" prefix matching is the caller's responsibility.
func RebootReason(raw string) string {
	if v, ok := rebootReasonMap[raw]; ok {
		return v
	}
	// Prefix match: any reason that *starts* with "shasta-wd"
	// resolves to "Software Recovery", with the suffix appended for
	// detail. We surface the base label here; detail concatenation
	// is the webhook builder's job.
	if strings.HasPrefix(raw, "shasta-wd") {
		return rebootReasonMap["shasta-wd"]
	}
	return raw
}

// IsGWLog reports whether eventType is one of the GW-log variants
// that route to the device_logs table instead of the events timeline.
func IsGWLog(eventType string) (logType int, ok bool) {
	v, ok := gwLogsEventTypes[strings.ToLower(eventType)]
	return v, ok
}
