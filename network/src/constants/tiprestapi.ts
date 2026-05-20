
export const cloudHeader = {
  "shasta-org": 1,
  "shasta-venue": 1,
  "shasta-infra": 1,
  "shasta-infra-category": 1,
};

export const radiosObj = [
  {
    "allow-dfs": false,
    band: "5G",
    channel: "auto",
    "channel-mode": "HE",
    "channel-width": 40,
    country: "US",
  },
  {
    "allow-dfs": false,
    band: "2G",
    channel: "auto",
    "channel-mode": "HT",
    "channel-width": 20,
    country: "US",
  },
];

export const servicesObj = {
  lldp: {
    describe: "uCentral",
    location: "universe",
  },
};

export const metricsObj = {
  statistics: {
    interval: 60,
    types: ["ssids", "lldp", "clients"],
  },
  health: {
    interval: 60,
  },
  realtime: {
    types: [
      "client.join",
      "client.leave",
      "client.key-mismatch",
      "wired",
      "unit.boot-up",
      "wifi.start",
      "wifi.stop",
      "client.hostapd-radius",
    ],
  },
};

export const rate_limit = {
  "ingress-rate": 0,
  "egress-rate": 0,
};

export const ssidOpenObj = {
  name: "OpenWifi_wpa",
  role: "downstream",
  "isolate-clients": false,
  "isolate-hosts": false,
  "isolate-network": false,
  "proxy-arp": false,
  "wifi-bands": ["2G", "5G"],
  "bss-mode": "ap",
  encryption: {
    proto: "none",
    ieee80211w: "disabled",
  },
  "max-inactivity": 300,
  "hidden-ssid": false,
};

export const ssidOpenAAAObj = {
  name: "OpenWifi_wpa",
  role: "downstream",
  "isolate-clients": false,
  "isolate-hosts": false,
  "isolate-network": false,
  "proxy-arp": false,
  "wifi-bands": ["2G", "5G"],
  "bss-mode": "ap",
  encryption: {
    proto: "none",
    ieee80211w: "disabled",
  },
  radius: {
    authentication: {},
    accounting: {},
  },
  "max-inactivity": 300,
  "hidden-ssid": false,
};

//based on notion
export const ssidMPSK = {
  name: "OpenWifi_wpa_mpsk",
  role: "downstream",
  "isolate-clients": false,
  "isolate-hosts": false,
  "isolate-network": false,
  "proxy-arp": false,
  "wifi-bands": ["2G", "5G"],
  "bss-mode": "ap",
  encryption: {
    ieee80211w: "disabled",
    proto: "psk2-radius",
    "wpa-group-rekey": 3600
  },
  radius: {
    authentication: {},
    accounting: {},
  },
  roaming: {
    "message-exchange": "air",
    "generate-psk": true,
    "domain-identifier": "EFAB",
  },
  "max-inactivity": 300,
  "hidden-ssid": false,
};

export const ssidWPA2 = {
  name: "OpenWifi_wpa2",
  role: "downstream",
  "isolate-clients": false,
  "isolate-hosts": false,
  "isolate-network": false,
  "proxy-arp": false,
  "wifi-bands": ["2G", "5G"],
  "bss-mode": "ap",
  encryption: {
    ieee80211w: "disabled",
    proto: "wpa2",
    "wpa-group-rekey": 3600
  },
  radius: {
    authentication: {},
    accounting: {},
  },
  roaming: {
    "message-exchange": "air",
    "generate-psk": true,
    "domain-identifier": "EFAB",
  },
  "max-inactivity": 300,
  "hidden-ssid": false,
};

export const ssidPskObj = {
  name: "OpenWifi_wpa",
  role: "downstream",
  "isolate-clients": false,
  "isolate-hosts": false,
  "isolate-network": false,
  "proxy-arp": false,
  "wifi-bands": ["2G", "5G"],
  "bss-mode": "ap",
  encryption: {
    proto: "psk2",
    key: "OpenWifi",
    ieee80211w: "disabled",
    "wpa-group-rekey": 3600
  },
  roaming: {
    "message-exchange": "air",
    "generate-psk": true,
    "domain-identifier": "EFAB",
  },
  "max-inactivity": 300,
  "hidden-ssid": false,
};

export const wanVlanObj = {
  name: "WAN",
  role: "upstream",
  services: ["lldp"],
  ethernet: [
    {
      "select-ports": ["WAN*"],
      "vlan-tag": "tagged",
    },
  ],
};

export const maverickSSIDObj = {
  thresholds: [
    {
      "error-count": 5,
      "heal-count": 5,
      name: "cloud_connectivity",
      "warning-count": 5,
    },
  ],
  "wifi-key": "openwifi",
  "wifi-ssid": "Wifi_Err_Unknown",
};

export const ethernetSwitchObj = {
  duplex: "full",
  enabled: true,
  "select-ports": ["Ethernet*"],
  speed: "1000",
  poe: {
    "admin-mode": true,
    detection: "4pt-dot3af",
    "power-limit": 90000,
    priority: "high",
  },
};

export const BASICLLDP = {
  "lldp-admin-status": "rx-tx",
  "lldp-basic-tlv-mgmt-ip-v4": true,
  "lldp-basic-tlv-mgmt-ip-v6": false,
  "lldp-basic-tlv-port-descr": true,
  "lldp-basic-tlv-sys-capab": true,
  "lldp-basic-tlv-sys-descr": true,
  "lldp-basic-tlv-sys-name": true,
  "lldp-notification": false
}

export const TLV8021 = {
  "lldp-dot1-tlv-proto-ident": true,
  "lldp-dot1-tlv-proto-vid": true,
  "lldp-dot1-tlv-pvid": true,
  "lldp-dot1-tlv-vlan-name": true,
}

export const TLV8023 = {
  "lldp-dot3-tlv-link-agg": true,
  "lldp-dot3-tlv-mac-phy": true,
  "lldp-dot3-tlv-max-frame": true,
  "lldp-dot3-tlv-poe": true,
}

export const MEDTLV = {
  "lldp-med-notification": false,
  "lldp-med-tlv-ext-poe": true,
  "lldp-med-tlv-inventory": true,
  "lldp-med-tlv-location": true,
  "lldp-med-tlv-med-cap": true,
  "lldp-med-tlv-network-policy": true,
}

export const wanSwitchObj = {
  ethernet: [],
  name: "mgmt",
  role: "upstream",
  services: ["ssh", "lldp"],
  vlan: {
    id: 1,
    proto: "802.1q",
  },
};

export const wanObj = {
  name: "WAN",
  role: "upstream",
  services: ["lldp"],
  ethernet: [
    {
      "select-ports": ["WAN*"],
    },
  ],
  ipv4: {
    addressing: "dynamic",
  },
};

export const roaming11K = {
  "neighbor-reports": {
    enable: true,
    "band-config": {
      "2G": {
        "max-neighbors": 21,
        "include-self": true,
        "include-bands": {
          0: "5G",
          1: "2G",
        },
      },
      "5G": {
        "max-neighbors": 21,
        "include-self": true,
        "include-bands": {
          0: "5G",
          1: "6G",
        },
      },
      "6G": {
        "max-neighbors": 21,
        "include-self": true,
        "include-bands": {
          0: "6G",
          1: "5G",
        },
      },
    },
  },
};

export const blockClientConfig = {
  "access-control-list": {
    mode: "deny",
    "mac-address": [],
  },
};

export const bridgeConfiguration = {
  uuid: 20,
  radios: radiosObj,
  interfaces: [],
  metrics: metricsObj,
  services: servicesObj,
};

export const goldenConfiguration = {
  interfaces: [
    {
      ethernet: [
        {
          "select-ports": ["WAN*", "LAN*"],
        },
      ],
      ipv4: {
        addressing: "dynamic",
      },
      name: "WAN",
      role: "upstream",
      services: ["lldp"],
    },
  ],
  metrics: {
    health: {
      interval: 60,
    },
    statistics: {
      interval: 60,
      types: ["ssids", "lldp", "clients"],
    },
    realtime: {
      types: [
        "client.join",
        "client.leave",
        "client.key-mismatch",
        "wired",
        "unit.boot-up",
        "wifi.start",
        "wifi.stop",
      ],
    },
  },
  radios: [
    {
      "allow-dfs": false,
      band: "5G",
      channel: "auto",
      "channel-mode": "HE",
      "channel-width": 40,
      country: "US",
    },
    {
      "allow-dfs": false,
      band: "2G",
      channel: "auto",
      "channel-mode": "HT",
      "channel-width": 20,
      country: "US",
    },
  ],
  services: {
    lldp: {
      describe: "uCentral",
      location: "universe",
    },
  },
  unit: {
    "leds-active": true,
    "random-password": true,
  },
  uuid: 1662463866,
};

export const switchGoldenConfiguration = {
  services: {
    lldp: {
      describe: "uCentral",
      location: "universe",
    },
  },
  ethernet: [
    {
      "select-ports": ["Ethernet*"],
      speed: 1000,
      duplex: "full",
      enabled: true,
      poe: {
        "admin-mode": true,
      },
    },
  ],
  interfaces: [
    {
      vlan: {
        id: 1,
        proto: "802.1q",
      },
      ethernet: [
        {
          "select-ports": ["Ethernet*"],
          "vlan-tag": "un-tagged",
        },
      ],
      role: "upstream",
      name: "mgmt-vlan",
    },
  ],
  metrics: {
    health: {
      interval: 120,
    },
    statistics: {
      interval: 60,
      types: ["lldp", "clients"],
    },
  },
  switch: {
    "loop-detection": {
      instances: [
        {
          id: 1,
          enabled: true,
        },
      ],
    },
  },
  unit: {
    "leds-active": true,
    "usage-threshold": 95,
  },
  uuid: 1681816878,
};

export const apUnitObj = {
  "leds-active": true,
  "random-password": true,
}

export const switchUnitObj = {
  "leds-active": true,
  "usage-threshold": 95,
  multicast: {
    "igmp-snooping-enable": false,
    "querier-enable": false,
  },
};

export const loopDetectionObj = {
  instances: [
    {
      id: 1,
      enabled: true,
    },
  ],
}

export const rtEventsObjs = {
  "rstp": {
    "enabled": true,
    "sub-events": {
      "loop-detected": true,
      "loop-cleared": true,
      "state-change": true
    }
  }
}

export const switchServicesObj = {
  lldp: {
    describe: "uCentral",
    location: "universe",
  },
  snmp: {
    enable: false
  },
  http: {
    enable: false
  },
  https: {
    enable: false
  },
  ssh: {
    enable: false,
  },
  telnet: {
    enable: false,
  },
};

export const loopDetectionInstanceObj = {
  id: 1,
  enabled: true,
  priority: 32768,
  forward_delay: 15,
  hello_time: 2,
  max_age: 20,
};

export const radSecStaticConfiguration = {
  "host": "127.0.0.1",
  "accountingPort": 1813,
  "authenticationPort": 1812,
  "secret": "secret"
}


export const ATF = {
  "voice-weight": 4,
  "packet-threshold": 100,
  "bulk-threshold": 50,
  "priority-threshold": 30,
  "weight-normal": 256,
  "weight-priority": 384,
  "weight-bulk": 128
}
