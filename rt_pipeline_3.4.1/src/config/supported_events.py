cloud_events_mapping = {
    "1": "shasta.ap_blink",
    "2": "shasta.configuration_success",
    "3": "shasta.factory_reset",
    "4": "shasta.firmware_change",
    "5": "shasta.ap_reboot",
    "6": "shasta.wifi_scan",
    "7": "shasta.rtty",
    "8": "shasta.firmware_update_success",
    "9": "shasta.firmware_update_failure",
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
    "N1": "shasta.nofitication.tickets",
    "N2": "shasta.notification.firmware"
}

alerts_mapping_json = {
    "n0": "alarm",
    "n1": "ticket",
    "n2": "notification"
}

alert_code_mapping = {
    "alr_1": "infra_status",
    "alr_2": "infra_cpu",
    "alr_3": "infra_memory",
    "alr_4": "infra_uplink_speed",
    "alr_5": "infra_networks",
    "alr_6": "infra_aaa_no_response",
    "alr_7": "infra_aaa_rtt_avg",
    "alr_8": "infra_dns_unreachable",
    "alr_10": "notifications",
    "alr_11": "tickets",
    "alr_12": "temperature_throttling",
    "alr_13": "temperature_danger",
    "alr_14": "reboot_alarm",
    "alr_15": "infra_networks_8021x",
    "alr_16": "infra_timestamp_drift"
}

alert_code_json = {
    "alr_1": {
        "description": "The <infra_category_name> has lost connection to the Cloud",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""

    },
    "alr_2": {
        "description": "The CPU usage of the <infra_category_name> has exceeded 75%. High CPU usage can cause performance degradation and potentially lead to service interruptions",
        "enable_push_notification": True,
        "push_notification_title": "<infra_type> - High CPU",
        "push_notification_description": "<org_name>,<venue_name>,<infra_type>:<infra_name> - CPU usage above 75%"
    },
    "alr_3": {
        "description": "The memory usage of the <infra_category_name> has exceeded 75%. High memory usage can cause performance degradation and potentially lead to becoming unresponsive",
        "enable_push_notification": True,
        "push_notification_title": "<infra_type> - High Memory",
        "push_notification_description": "<org_name>,<venue_name>,<infra_type>:<infra_name> - Memory usage above 75%"
    },
    "alr_4": {
        "description": "The AP uplink port speed is <port_speed> Mbps.  This can cause unexpected performance limitations",
        "enable_push_notification": True,
        "push_notification_title": "Uplink nonoptimal",
        "push_notification_description": "<org_name>,<venue_name>,<infra_type>:<infra_name> - Negotiated speed below 1 Gbps"
    },
    "alr_5": {
        "description": "Due to a configuration change, there are more than 8 networks associated to this AP which is above the supported limit. Networks <networks> were not configured to this AP",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "alr_6": {
        "description": "One or more clients failed to connect within the past minute due to the AAA server <aaa_server>:<aaa_port> not responding",
        "enable_push_notification": True,
        "push_notification_title": "AAA Unreachable",
        "push_notification_description": "<org_name>,<venue_name>,<infra_type>:<infra_name> - can't reach AAA server <aaa_server>"
    },
    "alr_7": {
        "description": "The average response time of the AAA server <aaa_server>:<aaa_port> is above 250 ms over the past minute",
        "enable_push_notification": True,
        "push_notification_title": "AAA Slow Response",
        "push_notification_description": "<org_name>,<venue_name>,<infra_type>:<infra_name> - slow response from AAA server <aaa_server>"
    },
    "alr_8": {
        "description": "The DNS server <ip_address> is unreachable",
        "enable_push_notification": True,
        "push_notification_title": "DNS Unreachable",
        "push_notification_description": "<org_name>,<venue_name>,<infra_type>:<infra_name> - can't reach DNS server <ip_address>"
    },
    "venue_alr_1": {
        "description": "<alerts_infra_count> out of <total_infra_count> infrastructure have lost connection to the Cloud",
        "enable_push_notification": True,
        "push_notification_title": "Cloud Connection Drop",
        "push_notification_description": "<org_name>,<venue_name> - More than 30% of venue infrastructures lost cloud management connection"
    },
    "venue_alr_6": {
        "description": "<alerts_infra_count> out of <total_infra_count> infrastructure have AAA server not responding",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "venue_alr_7": {
        "description": "<alerts_infra_count> out of <total_infra_count> infrastructure have AAA server slow response",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "venue_alr_8": {
        "description": "<alerts_infra_count> out of <total_infra_count> infrastructure have DNS server unreachable",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "venue_alr_9": {
        "description": "AP <infra_name> on band <band> with RSSI <rssi_avg> dBm",
        # "description": "AP: <infra_name>, SSID: <ssid>, Channel: <channel>, Band: <band>, RSSI: <rssi_avg> dBm"
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "venue_alr_14": {
        "description": "More than 10 reboots reported by infrastructure within site venue",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "alr_14": {
        "description": "More than 3 reboots reported by infrastructure",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "alr_12": {
        "description": "The temperature of <infra_category_name> has exceeded the throttling threshold",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "alr_13": {
        "description": "The temperature of <infra_category_name> has exceeded the danger threshold",
        "description1": "The temperature of <infra_category_name> has fallen below the minimum threshold",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "alr_15": {
        "description": "Due to a configuration change, multiple networks with IEEE 802.1X authentication enabled are associated to this AP. IEEE 802.1X settings are applied only from the earliest created network <networks> to this AP",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "alr_16": {
        # "description": "The <infra_category_name> payload timestamp is drifted by <drift_days> days from the current time",
        "description": "The <infra_category_name> clock is not synced with the NTP server",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    }
}

ap_events_json =  {
    "unit.configuration_change": {
        "display_name": "Configuration Updated",
        "impact" : "Minor",
        "description": "An updated configuration was applied to the <>"
    },
    "unit.firmware_change": {
        "display_name": "Firmware Update",
        "impact" : "Major",
        "description": "A firmware update was successful"
    },
    "pipeline.unit.boot-up": {
        "display_name":"Device Reboot Detected",
        "impact" : "Critical",
        "description": "A user initiated the reboot operation"
    },
    "client.join": {
        "display_name":"Client Connected",
        "impact" : "Minor",
        "description": "Client successfully connected"
    },
    "client.leave": {
        "display_name":"Client Disconnected",
        "impact" : "Minor",
        "description": "Client successfully disconnected"
    },
    "client.migrate": {
        "display_name":"Client Migrated",
        "impact" : "Minor",
        "description": "Client successfully migrated"
    },
    "client.key-mismatch": {
        "display_name":"Client Key Mismatch",
        "impact" : "Critical",
        "description": "Client authentication failed"
    },
    "health.memory": {
        "display_name":"Memory Exhasuted",
        "impact" : "Critical",
        "description": "<> high memory utilization"
    },
    "wired.carrier-up": {
        "display_name":"Port Status Change",
        "impact" : "Minor",
        "description": "Link on Port <name> on <infra_name> changed from Down to Up (<speed> Mbps/<duplex>)"
    },
    "wired.carrier-down": {
        "display_name":"Port Status Change",
        "impact" : "Major",
        "description": "Link on Port <name> on <infra_name> changed from Up (<speed> Mbps/<duplex>) to Down"
    },
    "pipeline.ap.up": {
        "display_name":"AP Connected",
        "impact" : "Minor",
        "description": "The AP has established a connection to the Cloud"
    },
    "pipeline.ap.down": {
        "display_name":"AP Disconnected",
        "impact" : "Critical",
        "description": "The AP has lost connection to the Cloud"
    },
    "pipeline.switch.up": {
        "display_name":"Switch Connected",
        "impact" : "Minor",
        "description": "The Switch has established a connection to the Cloud"
    },
    "pipeline.switch.down": {
        "display_name":"Switch Disconnected",
        "impact" : "Critical",
        "description": "The Switch has lost connection to the Cloud"
    },
    "pipeline.client.ip_change": {
        "display_name": "Client IP Change",
        "impact": "Minor",
        "description": "The Client IP address has changed from <old_ipaddress> to <new_ipaddress>"
    },
    "client.hostapd-radius": {
        "display_name": "AAA Failure",
        "impact": "Critical",
        "description": "Failure received in AAA"
    },
    "stp.loop-detected": {
        "display_name": "STP Loop Detected",
        "impact": "Critical",
        "description": "STP has detected a network loop on interface <port>"
    },
    "stp.loop-cleared": {
        "display_name": "STP Loop Cleared",
        "impact": "Major",
        "description": "STP has resolved the previously detected loop on interface <port>"
    },
    "stp.state-change": {
        "display_name": "STP Port State Change Detected",
        "impact": "Minor",
        "description": "STP state changed from <old_state> to <new_state> on interface <port>"
    },
    "rstp.loop-detected": {
        "display_name": "RSTP Loop Detected",
        "impact": "Critical",
        "description": "RSTP has detected a network loop on interface <port>"
    },
    "rstp.loop-cleared": {
        "display_name": "RSTP Loop Cleared",
        "impact": "Major",
        "description": "RSTP has resolved the previously detected loop on interface <port>"
    },
    "rstp.state-change": {
        "display_name": "RSTP Port State Change Detected",
        "impact": "Minor",
        "description": "RSTP state changed from <old_state> to <new_state> on interface <port>"
    }
}

cloud_events_json = {
    "shasta.ap_blink": {
        "display_name": "AP LED Blink",
        "impact" : "Minor",
        "description": "LED blink operation initiated on <infra_name> by <user_name> (<email>)",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""

    },
    "shasta.configuration_success": {
        "display_name":"Configuration Updated",
        "impact" : "Minor",
        "description": "A new configuration was pushed to the <infra_category_name> (<infra_name>) after setting up the <operation>",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.factory_reset": {
        "display_name":"Factory Reset",
        "impact" : "Critical",
        "description": "The factory reset operation initiated on <infra_name> by <user_name> (<email>)",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.firmware_change": {
        "display_name":"Firmware Update",
        "display_name1":"Firmware Update Started",
        "impact" : "Major",
        "description": "A firmware update from <previous_version> to <current_version> has been started",
        "description1": "A firmware update from <previous_version> to <current_version> has been started",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.ap_reboot": {
        "display_name":"Device Reboot Initiated",
        "impact" : "Critical",
        "description": "The reboot operation initiated on <infra_name> by <user_name> (<email>)",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.wifi_scan": {
        "display_name":"Wi-Fi Scan",
        "impact" : "Minor",
        "description": "The Wi-Fi Scan operation initiated by <user_name> (<email>)",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.rtty": {
        "display_name":"RTTY",
        "impact" : "Minor",
        "description": "A Remote TTY (RTTY) connection to the <infra_category_name> (<infra_name>) initiated by <user_name> (<email>)",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.firmware_update_success": {
        "display_name":"Firmware Update Success",
        "display_name1":"Firmware Update Finished", 
        "impact" : "Minor",
        "description": "A firmware update from <previous_version> to <current_version> was successful",
        "description1": "A firmware update from <previous_version> to <current_version> has finished",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.firmware_update_failure": {
        "display_name":"Firmware Update Failure",
        "display_name1":"Firmware Update Finished",
        "impact" : "Critical",
        "description": "A firmware update from <previous_version> to <current_version> has failed",
        "description1": "A firmware update from <previous_version> to <current_version> has finished",
        "enable_push_notification": True,
        "push_notification_title": "Upgrade Failure",
        "push_notification_description": "<org_name>,<venue_name>,<infra_type>:<infra_name> -Failed firmware upgrade"
    },
    "shasta.configuration_mismatch_success": {
        "display_name":"Configuration Fixed",
        "impact" : "Minor",
        "description": "An updated configuration that failed to apply previously was now successfully applied to the <infra_category_name> (<infra_name>)",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.configuration_fail": {
        "display_name":"Configuration Failed",
        "impact" : "Critical",
        "description": "An updated configuration failed to apply to the <infra_category_name> (<infra_name>). An automatic retry will occur. If this persists, please open a support ticket",
        "enable_push_notification": True,
        "push_notification_title": "Configuration Failure",
        "push_notification_description": "<org_name>,<venue_name>,<infra_type>:<infra_name> - Failed applying configuration"
    },
    "shasta.configuration_pending": {
        "display_name":"Configuration Pending",
        "impact" : "Minor",
        "description": "A new configuration is ready for <infra_category_name> (<infra_name>) when it comes online after setting up the <operation>",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.venue_configuration": {
        "display_name":"Configuration Updated",
        "impact" : "Minor",
        "description": "A new configuration was pushed to the Venue (<venue_name>) after setting up the <operation>",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.configuration_retry_success": {
        "display_name":"Configuration Fixed",
        "impact" : "Minor",
        "description": "An updated configuration that failed to apply previously was now successfully applied to the <infra_category_name> (<infra_name>)",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.location_place": {
        "display_name":"Pin Placed on Floor-Plan",
        "impact" : "Minor",
        "description": "A placement pin was added by <user_name> (<email>) for the <infra_category_name> (<infra_name>) to <floor_plan_name>",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.ap_image_upload": {
        "display_name":"Installation Photo Added",
        "impact" : "Minor",
        "description": "An installation photo of the <infra_category_name> (<infra_name>) was added by <user_name> (<email>)",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.initialize": {
        "display_name":"Infrastructure Initialized",
        "impact" : "Minor",
        "description": "The <infra_category_name> (<infra_name>) has connected to the cloud for the first time by <user_name>",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.validation": {
        "display_name":"Validation Test Performed",
        "impact" : "Minor",
        "description": "The AP (<infra_name>) was validated by <user_name> (<email>): <upload_speed> Mbps upload, <download_speed> Mbps download, <latency> ms latency, <rssi> dBm rssi, <channel> channel, <band> band",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.client.banned": {
        "display_name": "Client Banned",
        "impact": "Major",
        "description": "Client banned successfully",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.client.unbanned": {
        "display_name": "Client Unbanned",
        "impact": "Major",
        "description": "Client unbanned successfully",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.text_place": {
        "display_name":"Pin Placed on Floor-Plan",
        "impact" : "Minor",
        "description": "A text based placement was added by <user_name> (<email>) for the <infra_category_name> (<infra_name>) to <floor_plan_name>, room: <room>, location: <location>",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.location_place_update": {
        "display_name":"Pin Placed on Floor-Plan",
        "impact" : "Minor",
        "description": "A placement pin was updated by <user_name> (<email>) for the <infra_category_name> (<infra_name>) to <floor_plan_name>",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.text_place_update": {
        "display_name":"Pin Placed on Floor-Plan",
        "impact" : "Minor",
        "description": "A text based placement was updated by <user_name> (<email>) for the <infra_category_name> (<infra_name>) to <floor_plan_name>, room: <room>, location: <location>",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.firmware_update_offline": {                                 # this is venue level event
        "display_name": "Firmware Update Delayed",
        "display_name1":"Firmware Update Finished",
        "impact": "Major",
        "description1": "A firmware update from <previous_version> to <current_version> has finished",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.infra_disable": {
        "display_name": "Infrastructure Disabled",
        "impact": "Major",
        "description": "Infrastructure got disabled",                # This description is not used on pipeline side, so added dummy description
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.ping": {
        "display_name": "ping",
        "impact": "Minor",
        "description": "Ping operation initiated by <user_name> (<email>)",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.trace_route": {
        "display_name": "traceroute",
        "impact": "Minor",
        "description": "Trace route operation initiated by <user_name> (<email>)",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.dns_lookup": {
        "display_name": "dnslookup",
        "impact": "Minor",
        "description": "DNS lookup operation initiated by <user_name> (<email>)",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.firmware_schedule_created": {
        "display_name": "New Firmware Update Schedule Created",
        "impact": "Minor",
        "description": "A firmware update schedule has been created",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.firmware_schedule_started": {
        "display_name": "Firmware Update Schedule Started",
        "impact": "Minor",
        "description": "A firmware update schedule has started execution",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.firmware_schedule_finished": {
        "display_name": "Firmware Update Schedule Finished",
        "impact": "Minor",
        "description": "A firmware update schedule has finished execution",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    },
    "shasta.firmware_schedule_canceled": {                              # this is venue level event
        "display_name": "Firmware Update Canceled",
        "display_name1": "Firmware Update Finished",
        "impact": "Minor",
        "description1": "A firmware update from <previous_version> to <current_version> has finished",
        "enable_push_notification": False,
        "push_notification_title": "",
        "push_notification_description": ""
    }
}

reboot_reason_map = {
    "factory": "Factory Reset",
    "reboot": "Reboot",
    "upgrade": "Upgrade",
    "transfer": "Cloud Transfer",
    "certupdate": "Certificate Update",
    "fixedconfig": "Configuration Update",
    "shasta-wd": "Software Recovery",
    "upgradefailed": "Upgrade Failed",
    "crashlog": "Crash Recovery",
    "recovery": "Unknown",
    "socket": "Unknown",
    "coldboot": "Cold Boot",
    "bdfupdate": "Country Code Change"
  }

gw_logs_event_types = {
    "log": 0,
    "crashlog": 1,
    "rebootlog": 2
}