// Package catalog holds the alert + alert-type catalogs at a leaf
// position in the dependency graph. Both domain/alerts and
// domain/events read from here; nobody imports either of those
// from this package. This breaks the cycle that would otherwise
// arise when alerts.NotificationService needs the alert catalog
// (which originally lived in domain/events).
package catalog

// AlertMeta is the per-alert-code metadata stored in alert_code_json.
// Used for description rendering by the alerts service, by websocket
// push notification templating, and by the webhook builder.
//
// The shape is similar to EventMeta but the field set differs —
// alerts have only `description` (and sometimes `description1` for
// the alr_13 high/low temperature split), no `display_name` here
// (that lives in the alerts.alerts.go Catalog).
type AlertMeta struct {
	Description            string
	Description1           string // alr_13 low-temperature variant; absent on most codes
	EnablePushNotification bool
	PushNotificationTitle  string
	PushNotificationDescr  string
}

// alertCodeJSON enumerates every alert code with its metadata. Keys
// are the alert codes — both the per-infra ones (alr_*) and the
// per-venue aggregates (venue_alr_*).
var alertCodeJSON = map[string]AlertMeta{
	"alr_1": {
		Description: "The <infra_category_name> has lost connection to the Cloud",
	},
	"alr_2": {
		Description:            "The CPU usage of the <infra_category_name> has exceeded 75%. High CPU usage can cause performance degradation and potentially lead to service interruptions",
		EnablePushNotification: true,
		PushNotificationTitle:  "<infra_type> - High CPU",
		PushNotificationDescr:  "<org_name>,<venue_name>,<infra_type>:<infra_name> - CPU usage above 75%",
	},
	"alr_3": {
		Description:            "The memory usage of the <infra_category_name> has exceeded 75%. High memory usage can cause performance degradation and potentially lead to becoming unresponsive",
		EnablePushNotification: true,
		PushNotificationTitle:  "<infra_type> - High Memory",
		PushNotificationDescr:  "<org_name>,<venue_name>,<infra_type>:<infra_name> - Memory usage above 75%",
	},
	"alr_4": {
		Description:            "The AP uplink port speed is <port_speed> Mbps.  This can cause unexpected performance limitations",
		EnablePushNotification: true,
		PushNotificationTitle:  "Uplink nonoptimal",
		PushNotificationDescr:  "<org_name>,<venue_name>,<infra_type>:<infra_name> - Negotiated speed below 1 Gbps",
	},
	"alr_5": {
		Description: "Due to a configuration change, there are more than 8 networks associated to this AP which is above the supported limit. Networks <networks> were not configured to this AP",
	},
	"alr_6": {
		Description:            "One or more clients failed to connect within the past minute due to the AAA server <aaa_server>:<aaa_port> not responding",
		EnablePushNotification: true,
		PushNotificationTitle:  "AAA Unreachable",
		PushNotificationDescr:  "<org_name>,<venue_name>,<infra_type>:<infra_name> - can't reach AAA server <aaa_server>",
	},
	"alr_7": {
		Description:            "The average response time of the AAA server <aaa_server>:<aaa_port> is <aaa_rtt_avg> ms, above the 250 ms threshold, over the past minute",
		EnablePushNotification: true,
		PushNotificationTitle:  "AAA Slow Response",
		PushNotificationDescr:  "<org_name>,<venue_name>,<infra_type>:<infra_name> - slow response from AAA server <aaa_server> (avg <aaa_rtt_avg> ms)",
	},
	"alr_8": {
		Description:            "The DNS server <ip_address> is unreachable",
		EnablePushNotification: true,
		PushNotificationTitle:  "DNS Unreachable",
		PushNotificationDescr:  "<org_name>,<venue_name>,<infra_type>:<infra_name> - can't reach DNS server <ip_address>",
	},
	"venue_alr_1": {
		Description:            "<alerts_infra_count> out of <total_infra_count> infrastructure have lost connection to the Cloud",
		EnablePushNotification: true,
		PushNotificationTitle:  "Cloud Connection Drop",
		PushNotificationDescr:  "<org_name>,<venue_name> - More than 30% of venue infrastructures lost cloud management connection",
	},
	"venue_alr_6": {
		Description: "<alerts_infra_count> out of <total_infra_count> infrastructure have AAA server not responding",
	},
	"venue_alr_7": {
		Description: "<alerts_infra_count> out of <total_infra_count> infrastructure have AAA server slow response",
	},
	"venue_alr_8": {
		Description: "<alerts_infra_count> out of <total_infra_count> infrastructure have DNS server unreachable",
	},
	// venue_alr_9 has TWO templates picked by the alerts service
	// based on infra_category. The catalog stores the default; the
	// second branch is hand-rolled in the alerts handler.
	"venue_alr_9": {
		Description: "AP <infra_name> on band <band> with RSSI <rssi_avg> dBm",
	},
	"venue_alr_14": {
		Description: "More than 10 reboots reported by infrastructure within site venue",
	},
	"alr_14": {
		Description: "More than 3 reboots reported by infrastructure",
	},
	"alr_12": {
		Description: "The temperature of <infra_category_name> has exceeded the throttling threshold",
	},
	"alr_13": {
		Description:  "The temperature of <infra_category_name> has exceeded the danger threshold",
		Description1: "The temperature of <infra_category_name> has fallen below the minimum threshold",
	},
	"alr_15": {
		Description: "Due to a configuration change, multiple networks with IEEE 802.1X authentication enabled are associated to this AP. IEEE 802.1X settings are applied only from the earliest created network <networks> to this AP",
	},
	"alr_17": {
		Description:  "Device model mismatch detected. The reported device model does not match the configured model. Please update the device model/SKU type in the system configuration",
		Description1: "The device model is not supported or recognized by the system. Device model change is not available for unsupported models. Please contact support for assistance",
	},
	"alr_16": {
		Description: "The <infra_category_name> clock is not synced with the NTP server",
	},
}

// alertCodeMapping translates the alert code to its semantic name
// (used in some webhook payloads and for diagnostics).
var alertCodeMapping = map[string]string{
	"alr_1":  "infra_status",
	"alr_2":  "infra_cpu",
	"alr_3":  "infra_memory",
	"alr_4":  "infra_uplink_speed",
	"alr_5":  "infra_networks",
	"alr_6":  "infra_aaa_no_response",
	"alr_7":  "infra_aaa_rtt_avg",
	"alr_8":  "infra_dns_unreachable",
	"alr_10": "notifications",
	"alr_11": "tickets",
	"alr_12": "temperature_throttling",
	"alr_13": "temperature_danger",
	"alr_14": "reboot_alarm",
	"alr_15": "infra_networks_8021x",
	"alr_17": "device_model_mismatch",
	"alr_16": "infra_timestamp_drift",
}

// alertsMappingJSON translates "n0"/"n1"/"n2" prefixes to the
// alert_type column value.
var alertsMappingJSON = map[string]string{
	"n0": "alarm",
	"n1": "ticket",
	"n2": "notification",
}

// AlertTypeName returns the alert_type column value for an
// inbound prefix. Empty string on miss.
func AlertTypeName(prefix string) string {
	return alertsMappingJSON[prefix]
}

// LookupAlertCode returns a copy of the alert metadata for code.
// Returns the zero value + false on miss; callers should treat that
// as an unrecognized code.
//
// Returning a copy is intentional — the alerts service downstream
// may do per-alert template substitution, and we don't want
// substitutions leaking back into the package-level catalog.
func LookupAlertCode(code string) (AlertMeta, bool) {
	v, ok := alertCodeJSON[code]
	return v, ok
}

// AlertCodeName returns the semantic name for the given code. Empty
// string on miss.
func AlertCodeName(code string) string {
	return alertCodeMapping[code]
}
