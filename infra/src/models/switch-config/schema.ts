import {orgIdProperty} from '../rfprofile';

export const subnetRegex =
  "^((25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?).){3}(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)/(3[0-2]|[0-2]?[0-9])$";

export const ipv4Regex =
  "^$|^(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)$";

export const duplexProperty = {
  type: "string",
  enum: ["full", "half", "auto"],
  default: "full",
};

export const switchDuplexInheritProperty = {
  type: "string",
  enum: ["full", "half", "inherit", "auto"],
  default: "inherit",
};

export const inheritProp = {
  type: "string",
  enum: ["inherit"],
};

export const enableProperty = {
  type: "boolean",
  default: true,
};

export const switchEnableInheritProperty = {
  default: "inherit",
  anyOf: [enableProperty, inheritProp],
};

export const speedProperty = {
  anyOf: [
    {
      type: "number",
      minimum: 10,
      enum: [10, 100, 1000, 2500, 5000, 10000, 25000, 40000, 50000, 100000],
    },
    {
      type: "string",
      enum: ["auto"],
    }
  ],
  default: "auto",
};


export const switchSpeedInheritProperty = {
  default: "inherit",
  anyOf: [inheritProp, speedProperty],
};

const modeProperty = {
  type: "string",
  enum: ["Access", "Trunk"],
};

const taggedVlansProp = {
  type: "array",
  items: {
    type: "number",
    minimum: 1,
    maximum: 4096,
  },
};

const untaggedVlanProp = {
  type: "number",
  minimum: 1,
  maximum: 4096,
};

export const switchTaggedVlansInheritProperty = {
  default: "inherit",
  anyOf: [inheritProp, taggedVlansProp],
};

export const switchUntaggedVlanInheritProperty = {
  default: "inherit",
  anyOf: [inheritProp, untaggedVlanProp],
};

export const subnetStringProp = {
  type: "string",
  pattern: subnetRegex,
};

const subnetArrayProp = {
  type: "array",
  items: {
    type: "object",
    additionalProperties: false,
    required: ["prefix"],
    properties: {
      prefix: subnetStringProp,
    },
  },
};

const gatwayProp = {
  type: "array",
  minItems: 1,
  items: {
    type: "object",
    additionalProperties: false,
    required: ["prefix"],
    properties: {
      prefix: subnetStringProp,
      nexthop: { type: "string", pattern: ipv4Regex },
    },
  },
};

const dhcpProp = {
  type: "object",
  additionalProperties: false,
  required: ["relay-server"],
  properties: {
    "relay-server": { type: "string", pattern: ipv4Regex },
    "circuit-id-format": { type: "string", default: "{Name}:{VLAN-ID}" },
  },
};

const boolTrueProperty = {
  type: "boolean",
  default: true,
};

const boolFalseProperty = {
  type: "boolean",
  default: false,
};

export const multiCastVersionProperty = {
  type: "number",
  default: 3,
  enum: [1, 2, 3],
};

const queryIntervalProperty = {
  type: "number",
  default: 120,
  minimum: 2,
  maximum: 31744,
};

const LastMemberIntervalProperty = {
  type: "number",
  default: 100,
  minimum: 10,
  maximum: 317440,
};

const maxResponseTimeProperty = {
  type: "number",
  default: 100,
  minimum: 100,
  maximum: 317400,
};

const multiCastProperty = {
  type: "object",
  additionalProperties: false,
  required: ["unknown-multicast-flood-control", "igmp", "enable"],
  properties: {
    enable: enableProperty,
    "unknown-multicast-flood-control": boolTrueProperty,
    igmp: {
      type: "object",
      additionalProperties: false,
      required: [
        "snooping-enable",
        "version",
        "querier-enable",
        "fast-leave-enable",
        "query-interval",
        "last-member-query-interval",
        "max-response-time",
      ],
      properties: {
        "snooping-enable": boolTrueProperty,
        version: multiCastVersionProperty,
        "querier-enable": boolFalseProperty,
        "fast-leave-enable": boolFalseProperty,
        "query-interval": queryIntervalProperty,
        "last-member-query-interval": LastMemberIntervalProperty,
        "max-response-time": maxResponseTimeProperty,
        "proxy-reporting": boolFalseProperty,
      },
    },
  },
};

const dhcpSnoopProperty = {
  type: "object",
  required: ["enable"],
  properties: {
    enable: { type: "boolean", default: false }
  }
}

const arpInspectProperty = {
  type: "object",
  additionalProperties: false,
  required: ["enable"],
  properties: {
    enable: { type: "boolean", default: false }
  }
}

const ipv4Prop = {
  type: "object",
  additionalProperties: false,
  // required: ["addressing", "subnet"],
  properties: {
    addressing: { type: "string", default: "static" },
    subnet: subnetArrayProp,
    dhcp: dhcpProp,
    multicast: multiCastProperty,
    dhcpSnooping: dhcpSnoopProperty,
    arpInspect: arpInspectProperty
  },
};

const vlanProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    mode: modeProperty,
    taggedVlans: taggedVlansProp,
    untaggedVlan: untaggedVlanProp,
  },
};

export const voiceDetectionProperty = {
  type: "string",
  enum: ["LLDP", "Disabled"],
  default: "LLDP"
}

export const nonVoiceTrafficProperty = {
  type: "string",
  enum: ["Allowed", "Not Allowed"],
  default: "Allowed"
}

export const voiceVlanProperty = {
  type: "object",
  additionalProperties: false,
  required: ["voiceDetection", "nonVoiceTraffic"],
  properties: {
    voiceDetection: voiceDetectionProperty,
    nonVoiceTraffic: nonVoiceTrafficProperty
  }
}

const voiceVlanIdProperty = {
  type: "integer",
  minimum: 1,
  maximum: 4094
}

export const adminModeProperty = {
  type: "boolean",
  default: true,
};

const adminInheritProperty = {
  default: "inherit",
  anyOf: [adminModeProperty, inheritProp],
};

export const detectionProperty = {
  type: "string",
  enum: [
    "2pt-dot3af",
    "2pt-dot3af+legacy",
    "4pt-dot3af",
    "4pt-dot3af+legacy",
    //"dot3bt",
    //"dot3bt+legacy",
    "legacy",
  ],
  default: "4pt-dot3af",
};

const detectionInheritProperty = {
  default: "inherit",
  anyOf: [detectionProperty, inheritProp],
};

export const powerLimitProperty = {
  type: "number",
  enum: [4000,7000,15400,30000,45000,60000,75000,90000]
};

export const powerInheritProperty = {
  default: "inherit",
  anyOf: [powerLimitProperty, inheritProp],
};

export const priorityProperty = {
  type: "string",
  enum: ["critical", "high", "medium", "low"],
  default: "high",
};

const priorityInheritProperty = {
  default: "inherit",
  anyOf: [inheritProp, priorityProperty],
};

export const poeProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    "admin-mode": adminModeProperty,
    detection: detectionProperty,
    "power-limit": powerLimitProperty,
    priority: priorityProperty,
  },
};

export const ieeeProp = {
  type: "object",
  additionalProperties: false,
  //required: ["is-authenticator", "authentication-mode", "host-mode"],
  properties: {
    "is-authenticator": { type: "boolean", default: false },
    "authentication-mode": { type: "string", default: "auto" },
    "guest-vlan": { type: "integer", minimum: 1, maximum: 4094 },
    "unauthenticated-vlan": { type: "integer", minimum: 1, maximum: 4094 },
    "mac-address-bypass:": { type: "boolean", default: false },
    "mac-address-bypass-timeout-minutes": { type: "integer", minimum: 0, maximum: 1440, default: 60 },
    "host-mode": { type: "string", default: "multi-auth" },
  },
};

export const lldpProperties = {
  type: "object",
  additionalProperties: false,
  required: ["enabled", "8023TLV", "8021TLV", "MEDTLV"],
  properties: {
    "enabled": enableProperty,
    "8023TLV": enableProperty,
    "8021TLV": enableProperty,
    "MEDTLV": enableProperty,
  }
}

export const bpduGuardProperty = {
  type: "object",
  additionalProperties: false,
  required: ["enabled"],
  properties: {
    enabled: { type: "boolean", default: false },
    "autoRecoveryIntvlSecs": {
      type: "integer",
      minimum: 30,
      maximum: 86400, //based on Edgecore limitations
      default: 300,
    },
  },
}

export const bpduGuardInheritProperty = {
  default: "inherit",
  anyOf: [inheritProp, bpduGuardProperty],
}

export const PPSProperty = {
  type: "number",
  minimum: 0,
  default: 0,
};

export const stormControlProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    "broadcastPPS": PPSProperty,
    "multicastPPS": PPSProperty,
    "unknownUnicastPPS": PPSProperty,
  },
}

export const stormControlInheritProperty = {
  default: "inherit",
  anyOf: [inheritProp, stormControlProperty],
}

export const trustProperty = {
  type: "boolean",
  default: true,
};

export const trustInheritProperty = {
  default: "inherit",
  anyOf: [trustProperty, inheritProp],
};

export const switchEthernetProperty = {
  type: "object",
  additionalProperties: false,
  required: ["duplex", "enabled", "speed"],
  properties: {
    duplex: duplexProperty,
    enabled: enableProperty,
    speed: speedProperty,
    vlan: vlanProperty,
    poe: poeProperty,
    ieee8021x: ieeeProp,
    lldp: lldpProperties,
    lagId: {type: "number", minimum: 0, maximum: 65535, default: 0},
    voiceVlan: voiceVlanProperty,
    bpduGuard: bpduGuardProperty,
    stormControl: stormControlProperty,
    isTrusted: trustProperty
  },
};


export const switchEthernetPatchProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    duplex: duplexProperty,
    enabled: enableProperty,
    speed: speedProperty,
    vlan: vlanProperty,
    poe: poeProperty,
    ieee8021x: ieeeProp,
    lldp: lldpProperties,
    lagId: {type: "number", minimum: 1, maximum: 65535, default: 1},
    voiceVlan: voiceVlanProperty,
    bpduGuard: bpduGuardProperty,
    stormControl: stormControlProperty,
    isTrusted: trustProperty
  },
};

const vlanInheritProperty = {
  default: "inherit",
  anyOf: [inheritProp, vlanProperty],
}

const voiceDetectionInheritProp = {
  default: "inherit",
  anyOf: [voiceDetectionProperty, inheritProp],
};

const nonVoiceTrafficInheritProp = {
  default: "inherit",
  anyOf: [nonVoiceTrafficProperty, inheritProp],
};

export const voiceVlanInheritProperty = {
  type: "object",
  additionalProperties: false,
  required: ["voiceDetection", "nonVoiceTraffic"],
  properties: {
    "voiceDetection": voiceDetectionInheritProp,
    "nonVoiceTraffic": nonVoiceTrafficInheritProp
  }
}

const lldpInheritProperty = {
  default: "inherit",
  anyOf: [inheritProp, lldpProperties],
}

export const lldpInheritProperties = {
  type: "object",
  additionalProperties: false,
  required: ["enabled", "8023TLV", "8021TLV", "MEDTLV"],
  properties: {
    "enabled": switchEnableInheritProperty,
    "8023TLV": switchEnableInheritProperty,
    "8021TLV": switchEnableInheritProperty,
    "MEDTLV": switchEnableInheritProperty,
  }
}

export const poeInheritProperty = {
  type: "object",
  additionalProperties: false,
  // required: ["admin-mode", "detection", "power-limit", "priority"],
  properties: {
    "admin-mode": adminInheritProperty,
    detection: detectionInheritProperty,
    "power-limit": powerInheritProperty,
    priority: priorityInheritProperty,
  },
}

const edgePortInheritProperty = {
  default: "inherit",
  anyOf: [{type: "boolean", default: false}, inheritProp],
};

const ipSrcGuardInheritProperty = {
  default: "inherit",
  anyOf: [{type: "boolean", default: false}, inheritProp],
};

export const inheritEthernetProperty = {
  type: "object",
  additionalProperties: false,
  // required: ["duplex", "speed", "enabled", "poe"],
  properties: {
    name: {type: "string" , maxLength: 60},
    duplex: switchDuplexInheritProperty,
    enabled: switchEnableInheritProperty,
    speed: switchSpeedInheritProperty,
    vlan: vlanInheritProperty,
    lldp: lldpInheritProperties,
    poe: poeInheritProperty,
    voiceVlan: voiceVlanInheritProperty,
    bpduGuard: bpduGuardInheritProperty,
    stormControl: stormControlInheritProperty,
    isTrusted: trustInheritProperty
  },
};

export const validateInheritEthernetProperty = {
  type: "object",
  additionalProperties: false,
  // required: ["duplex", "speed", "enabled", "poe"],
  properties: {
    name: {type: "string" , maxLength: 60},
    duplex: switchDuplexInheritProperty,
    enabled: switchEnableInheritProperty,
    speed: switchSpeedInheritProperty,
    vlan: vlanInheritProperty,
    lldp: lldpInheritProperties,
    poe: poeInheritProperty,
    voiceVlan: voiceVlanInheritProperty,
    bpduGuard: bpduGuardInheritProperty,
    stormControl: stormControlInheritProperty,
    isTrusted: trustInheritProperty,
    edgePort: edgePortInheritProperty,
    ipSrcGuard: ipSrcGuardInheritProperty
  },
};

export const inheritProperty = {
  type: "object",
  additionalProperties: false,
  // required: ["portsConfiguration", "vlans"],
  properties: {
    portsConfiguration: {
      type: "object",
      properties: {
        Ethernet0: inheritEthernetProperty,
      },
    },
    vlans: {
      type: "object",
      properties: {
        1: {
          type: "object",
          additionalProperties: false,
          required: ["subnet"],
          properties: {
            subnet: subnetArrayProp,
            dhcpSnooping: dhcpSnoopProperty,
            arpInspect: arpInspectProperty,
          },
        },
      },
    },
  },
};

export const switchUplinkPortProperty = {
  type: "object",
  additionalProperties: false,
  required: ["duplex", "enabled", "speed"],
  properties: {
    duplex: duplexProperty,
    enabled: enableProperty,
    speed: speedProperty,
    vlan: vlanProperty,
    ieee8021x: ieeeProp,
  },
};

export const validateSwitchInheritUplinkProperty = {
  type: "object",
  additionalProperties: false,
  required: ["duplex", "enabled", "speed"],
  properties: {
    name: {type: "string" , maxLength: 60},
    duplex: switchDuplexInheritProperty,
    enabled: switchEnableInheritProperty,
    speed: switchSpeedInheritProperty,
    vlan: vlanInheritProperty,
    lldp: lldpInheritProperties,
    voiceVlan: voiceVlanInheritProperty,
    bpduGuard: bpduGuardInheritProperty,
    stormControl: stormControlInheritProperty,
    isTrusted: trustInheritProperty,
    edgePort: edgePortInheritProperty,
    ipSrcGuard: ipSrcGuardInheritProperty
  },
};

export const switchInheritUplinkProperty = {
  type: "object",
  additionalProperties: false,
  required: ["duplex", "enabled", "speed"],
  properties: {
    name: {type: "string" , maxLength: 60},
    duplex: switchDuplexInheritProperty,
    enabled: switchEnableInheritProperty,
    speed: switchSpeedInheritProperty,
    vlan: vlanInheritProperty,
    lldp: lldpInheritProperties,
    voiceVlan: voiceVlanInheritProperty,
    bpduGuard: bpduGuardInheritProperty,
    stormControl: stormControlInheritProperty,
    isTrusted: trustInheritProperty
  },
};

const interfaceListUPProp = {
  type: "object",
  additionalProperties: false,
  required: ["interface-list"],
  properties: {
    "interface-list": {
      type: "array",
      minItems:1,
      items: {
        type: "string",
      },
    },
  },
};

const interfaceListDownProp = {
  type: "object",
  additionalProperties: false,
  required: ["interface-list"],
  properties: {
    "interface-list": {
      type: "array",
      items: {
        type: "string",
      },
    },
  },
};

const sessionProperty = {
  type: "array",
  minItems:1,
  items: {
    type: "object",
    additionalProperties: false,
    required: ["id", "uplink", "downlink"],
    properties: {
      id: { type: "number", default: 1 },
      uplink: interfaceListUPProp,
      downlink: interfaceListDownProp,
    },
  },
};

export const jumboFramesProperty = {
  type: "boolean",
  default: false,
}

export const portIsolationProperty = {
  type: "object",
  additionalProperties: false,
  required: ["enable"],
  properties: {
    enable: enableProperty,
    sessions: sessionProperty,
  },
  allOf: [
    {
      if: {
        properties: {
          "enable": {const: true}
        }
      },
      then: {
        required: ["sessions"]
      }
    }
  ]
};

export const ntpServerProperty = {
  type: "array",
  items: {
    type: "string"
  }
}

const ntpOneServerProperty = {
  type: "array",
  items: {
    type: "string"
  },
  minItems: 1
}

const ntpProperty = {
  type: "object",
  additionalProperties: false,
  required: ["servers", "enable"],
  properties: {
    enable: enableProperty,
    servers: ntpServerProperty
  },
  allOf: [
    {
      if: {
        properties: {
          enable: { const: true } // Check if enable is true
        },
        required: ["enable"]
      },
      then: {
        properties: {
          servers: ntpOneServerProperty
        },
        required: ["servers"] // Ensures servers is present
      },
      else: {
        properties: {
          servers: ntpServerProperty
        }
      }
    }
  ]
}

const mirrorPortsProperty = {
  type: "object",
  additionalProperties: false,
  required: ["monitor-ports", "analysis-port"],
  properties: {
    "monitor-ports": {type: "array", minItems:1, items: {type: "integer", minimum: 0}},
    "analysis-port": {type: "integer", minimum: 0}
  }
}

const mirrorProperty = {
  type: "array",
  items: mirrorPortsProperty
}

const mirrorOneProperty = {
  type: "array",
  items: mirrorPortsProperty,
  minItems:1
}

const portMirrorProperty = {
  type: "object",
  additionalProperties: false,
  required: ["enable", "mirror"],
  properties: {
    enable: enableProperty,
    mirror: mirrorProperty
  },
  allOf: [
    {
      if: {
        properties: {
          enable: { const: true } // Check if enable is true
        },
        required: ["enable"]
      },
      then: {
        properties: {
          mirror: mirrorOneProperty
        },
        required: ["mirror"] // Ensures servers is present
      },
      else: {
        properties: {
          mirror: mirrorProperty
        }
      }
    }
  ]
}

const portsArrayProperty = {
  type: "array",
  items: {
    type: "string",
    pattern: "^Ethernet[0-9]+$"
  },
  minItems: 1
}

export const lagdhcpProp = {
  type: "object",
  additionalProperties: false,
  required: ["relay-server", "enabled"],
  properties: {
    "relay-server": { type: "string", pattern: ipv4Regex },
    "enabled": { type: "boolean"},
  },
};

const lagObjProperty = {
  type: "object",
  additionalProperties: false,
  required: ["lagId", "lagName", "ports", "vlan"],
  properties: {
    lagId: {type: "number", minimum: 1, maximum: 65535, default: 1},
    lagName: {type: "string", minLength: 1, maxLength: 60},
    ports: portsArrayProperty,
    vlan: vlanProperty,
    svip: subnetStringProp,
    dhcp: lagdhcpProp
  }
}

const lagProperty = {
  type : "array",
  items: lagObjProperty
}

const ipSrcGuardProperty = {
  type: "object",
  required: ["enable"],
  properties: {
    enable: { type: "boolean", default: false }
  }
}

export const switchProfileProperty = {
  type: "object",
  additionalProperties: false,
  required: ["switchModels", "services"],
  properties: {
    switchModels: {
      type: "object",
      properties: {
        "13": {
          type: "object",
          required: [
            "portsConfiguration",
            "stpProtocol",
            "staticRouting",
            "ieee8021x",
            "vlans",
            "routes",
            "portIsolation",
            "customize",
          ],
          properties: {
            portsConfiguration: {
              type: "object",
              properties: {
                Ethernet0: switchEthernetProperty,
              },
            },
            stpProtocol: {
              type: "string",
              enum: ["rpvstp", "mstp", "none"],
            },
            stpBridgePriority: {
              type: "number",
              minimum: 0,
              maximum: 65535,
              default: 32768
            },
            staticRouting: {
              type: "object",
              additionalProperties: false,
              properties: {
                blackhole: subnetArrayProp,
                unreachable: subnetArrayProp,
                gateway: gatwayProp,
              },
            },
            ieee8021x: {
              type: "object",
              additionalProperties: false,
              required: ["enable"],
              properties: {
                enable: enableProperty,
                "auth-control-enable": { type: "boolean", default: false },
                radius: {
                  type: "array",
                  items: {
                    type: "object",
                    additionalProperties: false,
                    required: [
                      "server-host",
                      "server-authentication-port",
                      "server-key",
                      "server-priority",
                    ],
                    properties: {
                      "server-host": { type: "string", pattern: ipv4Regex },
                      "server-authentication-port": { type: "integer" },
                      "server-key": { type: "string" },
                      "server-priority": { type: "integer" },
                    },
                  },
                },
              },
            },
            vlans: {
              type: "object",
              required: ["1"],
              properties: {
                1: {
                  type: "object",
                  additionalProperties: false,
                  properties: {
                    name: { type: "string", default: "Vlan1(Default Vlan)" },
                    ipv4: ipv4Prop,
                  },
                },
              },
            },
            routes: {
              type: "object",
              properties: {
                "1.1.1.1/24": { type: "string" },
              },
            },
            customize: { type: "boolean", default: false },
            jumboFrames: { type: "boolean", default: false },
            portIsolation: portIsolationProperty,
            ntp: ntpProperty,
            portMirror: portMirrorProperty,
            lag: lagProperty,
            voiceVlanId: voiceVlanIdProperty,
            ipSrcGuard: ipSrcGuardProperty
          },
        },
      },
    },
    services: {
      type: "object",
      additionalProperties: false,
      required: ["telnet", "ssh", "random-password", "https"],
      properties: {
        telnet: { type: "boolean", default: false },
        ssh: { type: "boolean", default: false },
        https: { type: "boolean", default: false },
        snmp: { type: "boolean", default: false },
        "random-password": {
          type: "object",
          additionalProperties: false,
          required: ["enable", "password"],
          properties: {
            enable: { type: "boolean", default: false },
            password: { type: "string", default: "openwifi" },
          },
        },
      },
    },
  },
};

export const stpProtocolProperty = {
  type: "string",
  enum: ["rpvstp", "mstp", "none", "rstp"],
}

export const staticRoutingProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    blackhole: subnetArrayProp,
    unreachable: subnetArrayProp,
    gateway: gatwayProp,
  },
}

export const vlanPatchProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    name: { type: "string", default: "Vlan1(Default Vlan)" },
    ipv4: ipv4Prop,
  },
}

export const ieee8021xPatchProperty = {
  type: "object",
  additionalProperties: false,
  required: ["enable"],
  properties: {
    enable: enableProperty,
    "auth-control-enable": { type: "boolean", default: false },
    radius: {
      type: "array",
      minItems: 1,
      items: {
        type: "object",
        additionalProperties: false,
        required: [
          "server-host",
          "server-authentication-port",
          "server-key",
          "server-priority",
        ],
        properties: {
          "server-host": { type: "string" }, // No pattern here by default
          "server-authentication-port": { type: "integer" },
          "server-key": { type: "string" },
          "server-priority": { type: "integer" , minimum: 1},
        },
      },
    },
  },
  allOf: [
    {
      if: {
        properties: { enable: { const: true } }
      },
      then: {
        properties: {
          radius: {
            items: {
              properties: {
                "server-host": { type: "string", pattern: ipv4Regex } // Apply pattern when enable = true
              }
            }
          }
        },
        required: ["auth-control-enable", "radius"]
      },
      else: {
        properties: {
          radius: {
            items: {
              properties: {
                "server-host": { type: "string" } // No regex pattern when enable = false
              }
            }
          }
        }
      }
    }
  ]
};


export const modelsSwitchProfileProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    portsConfiguration: {
      type: "object",
      properties: {
        Ethernet0: switchEthernetPatchProperty,
      },
    },
    stpProtocol: stpProtocolProperty,
    stpBridgePriority: {
      type: "number",
      minimum: 0,
      maximum: 65535,
      default: 32768
    },
    staticRouting: staticRoutingProperty,
    ieee8021x: ieee8021xPatchProperty,
    vlans: {
      type: "object",
      properties: {
        1: vlanPatchProperty,
      },
    },
    routes: {
      type: "object",
      properties: {
        "1.1.1.1/24": { type: "string" },
      },
    },
    customize: { type: "boolean", default: false },
    jumboFrames: jumboFramesProperty,
    portIsolation: portIsolationProperty,
    ntp: ntpProperty,
    portMirror: portMirrorProperty,
    lag: lagProperty,
    voiceVlanId: voiceVlanIdProperty,
    ipSrcGuard: ipSrcGuardProperty
  },
}

export const switchServicesProperty = {
  type: "object",
  additionalProperties: false,
  required: ["telnet", "ssh", "random-password", "https"],
  properties: {
    telnet: { type: "boolean", default: false },
    https: { type: "boolean", default: false },
    ssh: { type: "boolean", default: false },
    snmp: { type: "boolean", default: false },
    "random-password": {
      type: "object",
      additionalProperties: false,
      required: ["enable", "password"],
      properties: {
        enable: { type: "boolean", default: false },
        password: { type: "string", default: "openwifi" },
      },
    },
  },
}

export const switchProfileServicesProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    telnet: { type: "boolean", default: false },
    https: { type: "boolean", default: false },
    ssh: { type: "boolean", default: false },
    snmp: { type: "boolean", default: false },
    "random-password": {
      type: "object",
      additionalProperties: false,
      required: ["enable", "password"],
      properties: {
        enable: { type: "boolean", default: false },
        password: { type: "string", default: "openwifi" },
      },
    },
  },
}

export const switchProfilePatchProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    switchModels: {
      type: "object",
      properties: {
        "1": modelsSwitchProfileProperty,
      },
    },
    services: switchProfileServicesProperty,
  },
};

export const infraItemIdPathSwitchProperty: any = {
  name: "id",
  in: "path",
  description: "infraItemId",
  schema: { type: "integer" },
};

export const switchInheritProperty = {
  configuration: inheritProperty,
  orgId: orgIdProperty
};
