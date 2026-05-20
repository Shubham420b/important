"""Identity for the topology simulators."""

# Switch identity (used for wired client_join/client_leave). Category 2 = Switch.
SWITCH_MAC = "020000000001"
SWITCH_CLOUD_HEADER = {
    "shasta-infra":          1001,
    "shasta-infra-category": 2,
    "shasta-org":            100,
    "shasta-site-venue":     500,
    "shasta-venue":          500,
}
SWITCH_INFRA_GROUP_ID = 500

# AP identity (used for wireless client_join/client_leave). Category 1 = AP.
AP_MAC = "020000000002"
AP_CLOUD_HEADER = {
    "shasta-infra":          1002,
    "shasta-infra-category": 1,
    "shasta-org":            100,
    "shasta-site-venue":     501,
    "shasta-venue":          501,
}
AP_INFRA_GROUP_ID = 501

# Same demo client MAC for join/leave pairing.
CLIENT_MAC = "020000000010"

# Wired (switch) port.
WIRED_PORT_NAME = "Ethernet1"
WIRED_VLAN_ID = 1

# Wireless (AP) port params.
WIRELESS_SSID = "Demo_Auto"
WIRELESS_BAND = "5G"
WIRELESS_CHANNEL = 36
WIRELESS_CHANNEL_WIDTH = 20
WIRELESS_RSSI = -50
WIRELESS_NETWORK_ID = "1000"

# AAA reply for wireless join (scrubbed placeholders).
WIRELESS_AAA_SERVER = "10.0.0.1"
WIRELESS_AAA_USERNAME = "demo"
WIRELESS_AAA_REPLY = "Request processed"
WIRELESS_CLIENT_IP = "10.0.0.50"
