import {networkTypeIdProperty} from "../network-type";
import {infrastructuresProperty} from '../rfprofile';
import {booleanDefaultFalseProperty, booleanDefaultTrueProperty, radSecProperty} from '../approfile';
import {bpduGuardProperty, duplexProperty, lagdhcpProp, lldpProperties, multiCastVersionProperty, powerLimitProperty, priorityProperty, speedProperty, stormControlProperty} from '../switch-config';
import {NETWORK_SERVICE_TYPES, WIRELESS_NETWORK_TYPES} from '../../constants';

export const RADIUS_REGEX = /^(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)$/
export const networkColumnProperty: any = {
  name: "columns",
  in: "query",
  description:
    "List of columns with comma seperated [Type, Bands, Organization, Venue, Infrastructure,VenueNames]",
  schema: {type: "string"},
};

export const networkVenueColumnProperty: any = {
  name: "columns",
  in: "query",
  description:
    "List of columns with comma seperated [Type, Bands, Venue, Infrastructure]",
  schema: {type: "string"},
};

export const networkIdProperty = {
  type: "integer",
};

const venueIdProperty = {
  type: "array",
  items: {
    type: "integer",
    minimum: 1,
  },
};

const wiredInfrastructure = {
  type: "array",
  uniqueItems: true,
  items: {
    type: "object",
    additionalProperties: false,
    required: ["infraItemId", "portIds"],
    properties:{
      infraItemId: {type: "integer", minimum: 1},
      portIds: {
        type: "array",
        minItems: 1,
        items: {
          type: "integer",
          minimum: 1,
        }
      }
    }
  }
}

const wiredVenueProperty = {
  type: "array",
  uniqueItems: true,
  items: {
    type: "object",
    additionalProperties: false,
    required: ["venueId", "infraTypes"],
    properties:{
      venueId: {type: "integer", minimum: 1},
      infraTypes: {
        type: "array",
        minItems: 1,
        items: {
          type: "object",
          additionalProperties: false,
          required: ["infraTypeId", "portIds"],
          properties: {
            infraTypeId: {type: "integer", minimum: 1},
            portIds: {
              type: "array",
              minItems: 1,
              items: {
                type: "integer",
                minimum: 1,
              }
            }
          }
        }
      }
    }
  }
}

const orgIdProperty = {
  type: "integer",
};

export const networkNameProperty = {
  type: "string",
  default: "Network Name",
  minLength: 2,
  maxLength: 32,
  //pattern: "^[a-zA-Z0-9][a-zA-Z0-9_ #@.&-]*$",
};

export const descriptionProperty = {
  type: "string",
  minLength: 0,
  maxLength: 255,
};

export const passwordProperty = {
  type: "string",
  maxLength: 63,
  minLength: 8,
};

const vlanProperty = {
  type: "integer",
  minimum: 0,
  maximum: 4096,
  not: { enum: [1] },
  errorMessage: {
    type: "VLAN must be a number",
    minimum: "VLAN must be greater than or equal to 0",
    maximum: "VLAN must be less than or equal to 4096",
    not: "VLAN cannot be 1"
  },
  description: "VLAN ID (0, 2-4096)",
  title: "VLAN ID"
};

const untaggedVlanProperty = {
  type: "integer",
  minimum: 0,
  maximum: 4096,
  title: "Untagged VLAN ID"
}

const taggedVlanNetwork = {
  type: "array",
  items: {
    type: "object",
    additionalProperties: false,
    required: ["start", "end"],
    properties: {
      start: {
        type: "integer",
        minimum: 1,
        maximum: 4096
      },
      end: {
        type: "integer",
        minimum: 1,
        maximum: 4096
      },
    },
  },
};

export const downStreamProperty = {
  type: "integer",
  minimum: 0,
  maximum: 10000000,
};

export const upStreamProperty = {
  type: "integer",
  minimum: 0,
  maximum: 10000000,
};

export const clientProperty = {
  type: "string",
  enum: ["NETWORK", "OFF"],
};

export const venueCountProperty = {
  type: "integer",
};

export const infrastructureCountProperty = {
  type: "integer",
};

export const radiusServerProp = {
  type: "string",
};

export const authenticationPortProp = {
  type: "integer",
  minimum: 1,
  maximum: 65535,
};

export const accountingPortProp = {
  type: "integer",
  minimum: 1,
  maximum: 65535,
};

export const secretProp = {
  type: "string",
};

export const accLevelProp = {
  type: "integer",
  minimum: 60,
  maximum: 6000,
};

export const nasIDprop = {
  type: "string",
};

export const nasTypeProp = {
  type: "string",
  enum: ["None", "Custom", "Venue"]
};

export const COAProp = {
  type: "boolean",
};

export const COA_hostProp = {
  type: "string",
};

export const COA_portProp = {
  type: "integer",
  default: 3799,
};

export const COA_secretProp = {
  type: "string",
};

export const enterPriseAAAProp = {
  type: "boolean",
};
export const networkQuickFilterProperty: any = {
  name: "filter",
  in: "query",
  description: "Network Quick filter",
  schema: {
    type: "string",
    enum: [
      "all",
      "wireless",
      "wired",
    ],
    default: "all",
  },
};
export const wifiBandsProperty = {
  type: "array",
  minItems: 1,
  uniqueItems: true,
  default: ["2G", "5G"],
  items: {
    type: "string",
    enum: ["2G", "5G", "6G"],
  },
};

export const hiddenProperty = {
  type: "boolean",
  default: false,
};

export const aaaMacAuthProp = {
  type: "boolean",
  default: false,
};

export const securityTypeProperty = {
  type: "string",
  enum: ["WPA2", "WPA3", "WPA3-Transition"],
};

const band11kProperty = {
  type: "object",
  additionalProperties: false,
  required: ["max-neighbors", "include-self", "include-bands"],
  properties: {
    "max-neighbors": {type: "number", default: 21},
    "include-self": {type: "boolean", default: true},
    "include-bands": {
      type: "object",
      additionalProperties: false,
      properties: {
        "0": {type: "string", enum: ["2G", "5G", "6G"]},
        "1": {type: "string", enum: ["2G", "5G", "6G"]},
        "2": {type: "string", enum: ["2G", "5G", "6G"]},
      },
    },
  },
};

const band11kPatchProperty = {
  type: "object",
  additionalProperties: false,
  required: ["max-neighbors", "include-self", "include-bands"],
  properties: {
    "max-neighbors": {type: "number", default: 21},
    "include-self": {type: "boolean", default: true},
    "include-bands": {
      type: "object",
      additionalProperties: false,
      nullable:true,
      properties: {
        "0": {type: "string", enum: ["2G", "5G", "6G"], nullable: true},
        "1": {type: "string", enum: ["2G", "5G", "6G"], nullable: true},
        "2": {type: "string", enum: ["2G", "5G", "6G"], nullable: true},
      },
    },
  },
};

const bandConfig11kV2Property = {
  type: "object",
  additionalProperties: false,
  required: ["2G", "5G", "6G"],
  properties: {
    "2G": band11kPatchProperty,
    "5G": band11kPatchProperty,
    "6G": band11kPatchProperty,
  },
};

const bandConfig11kProperty = {
  type: "object",
  additionalProperties: false,
  required: ["2G", "5G", "6G"],
  properties: {
    "2G": band11kProperty,
    "5G": band11kProperty,
    "6G": band11kProperty,
  },
};

const neighborReports11kProperty = {
  type: "object",
  additionalProperties: false,
  required: ["enable", "band-config"],
  properties: {
    enable: {type: "boolean", default: true},
    "band-config": bandConfig11kProperty,
  },
};

const ieee80211kProperty = {
  type: "object",
  additionalProperties: false,
  required: ["neighbor-reports"],
  properties: {
    "neighbor-reports": neighborReports11kProperty,
  },
};

const neighborReports11kV2Property = {
  type: "object",
  additionalProperties: false,
  required: ["enable"],
  properties: {
    enable: {type: "boolean", default: true},
    "band-config": bandConfig11kV2Property,
  },
};

const ieee80211kV2Property = {
  type: "object",
  additionalProperties: false,
  required: ["neighbor-reports"],
  properties: {
    "neighbor-reports": neighborReports11kV2Property,
  },
}

const stickySteerProperty = {
  type: "boolean",
  default: true
}

const domainIdentifierProperty = {
  type: "string",
  pattern: "^[a-fA-F0-9]{4}$"
}

const rekeyProperty = {
  type: "integer",
  default: 3600,
  minimum: 0,
  maximum: 4194303
}

const clientIdleTimeoutProperty = {
  type: "integer",
  default: 300,
  minimum: 0,
  maximum: 86400
}

const ieee80211wProperty = {
  type: "string",
  enum: ["disabled", "required", "optional"]
}

const roamingProperty = {
  type: "boolean",
  default: true,
}

const allowedMacsProperty = {
  type: "array",
  maxItems: 5,
  items: {
    type: "object",
    additionalProperties: false,
    properties: {
      mac: {type: "string", pattern: "^(?:[0-9A-Fa-f]{2}:){5}[0-9A-Fa-f]{2}$|^[0-9A-Fa-f]{12}$", example: "3ec3393db68a", description: "Client Mac Address(12 hexadecimal characters)"},
      description: {type: "string", minLength: 0, maxLength: 32}
    }
  }
}

const captiveProperty = {
  type: "object",
  additionalProperties: false,
  required: [
    "enable",
    "auth-mode",
    "uam-port",
    "uam-secret",
    "uam-server",
    "auth-server",
    "auth-port",
    "auth-secret",
    "final-redirect-url",
    "walled-garden-fqdn"
  ],
  properties: {
    enable: {type: "boolean", default: false},
    "auth-mode": {type: "string", enum: ["uam"]},
    "uam-port": {type: "integer", minimum: 1, maximum: 65535, default: 3990},
    "uam-secret": {type: "string", maxLength: 32},
    "uam-server": {type: "string", maxLength: 256},
    "nasid": nasIDprop,
    "auth-server": {type: "string", maxLength: 256},
    "auth-port": {type: "integer", minimum: 1, maximum: 65535, default: 1812},
    "auth-secret": {type: "string", maxLength: 32},
    "final-redirect-url": {type: "string", maxLength: 256},
    "walled-garden-fqdn": {type: "array", items: {type: "string"}}
  }
}

const roamingOKCProperty = {
  type: "string",
  maxLength: 64
}

const scheduleProperty = {
  type: "array",
  items: {
    type: "object",
    additionalProperties: false,
    required: ["day", "intervals"],
    properties: {
      day: {type: "string", enum: ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"]},
      intervals: {
        type: "array",
        items: {
          type: "object",
          additionalProperties: false,
          required: ["action", "time"],
          properties: {
            action: {type: "string", enum: ["turn_on", "turn_off"]},
            time: {type: "string", pattern: "^([0-1][0-9]|2[0-3]):[0-5][0-9]$"},
          }
        }
      }
    }
  }
}


export const configurationPatchProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    name: networkNameProperty,
    description: descriptionProperty,
    password: {...passwordProperty, nullable: true},
    securityType: {...securityTypeProperty, nullable: true},
    vlan: {...vlanProperty, nullable: true},
    downStream: {...downStreamProperty, nullable: true},
    upStream: {...upStreamProperty, nullable: true},
    clientIsolation: {...clientProperty, nullable: true},
    allowedMacs: {...allowedMacsProperty, nullable: true},
    radSec: {type: "boolean", default: false, nullable: true},
    radius: {...radiusServerProp, nullable: true},
    AuthPort: {...authenticationPortProp, nullable: true},
    AccPort: {...accountingPortProp, nullable: true},
    secret: {...secretProp, nullable: true},
    interval: {...accLevelProp, nullable: true},
    nas_identifier: {...nasIDprop, nullable: true},
    enable_COA: {...COAProp, nullable: true},
    COA_host: {...COA_hostProp, nullable: true},
    COA_port: {...COA_portProp, nullable: true},
    COA_secret: {...COA_secretProp, nullable: true},
    aaaMacAuth: {...aaaMacAuthProp, nullable: true},
    wifiBands: wifiBandsProperty,
    domainIdentifier: domainIdentifierProperty,
    hidden: hiddenProperty,
    ieee80211k: ieee80211kProperty,
    stickySteer: stickySteerProperty,
    reKey: {...rekeyProperty, nullable: true},
    clientIdleTimeout: {...clientIdleTimeoutProperty, nullable: true},
    ieee80211w: {...ieee80211wProperty, nullable: true},
    roaming: {...roamingProperty, nullable: true},
    captive: {...captiveProperty, nullable: true},
    roamingOKC: {...roamingOKCProperty, nullable: true},
    schedule: {...scheduleProperty, nullable: true}
  }
}

export const configurationProperty = {
  type: "object",
  required: [
    "name",
    "clientIsolation",
    "wifiBands",
    "networkTypeId",
    "ieee80211k",
    "hidden",
    "stickySteer"
  ],
  additionalProperties: false,
  properties: {
    name: networkNameProperty,
    description: descriptionProperty,
    password: passwordProperty,
    securityType: securityTypeProperty,
    vlan: vlanProperty,
    downStream: downStreamProperty,
    upStream: upStreamProperty,
    clientIsolation: clientProperty,
    allowedMacs: allowedMacsProperty,
    radSec: {type: "boolean", default: false},
    radius: radiusServerProp,
    AuthPort: authenticationPortProp,
    AccPort: accountingPortProp,
    secret: secretProp,
    interval: accLevelProp,
    nas_identifier: nasIDprop,
    enable_COA: COAProp,
    COA_host: COA_hostProp,
    COA_port: COA_portProp,
    COA_secret: COA_secretProp,
    aaaMacAuth: aaaMacAuthProp,
    wifiBands: wifiBandsProperty,
    networkTypeId: networkTypeIdProperty,
    domainIdentifier: domainIdentifierProperty,
    hidden: hiddenProperty,
    ieee80211k: ieee80211kProperty,
    stickySteer: stickySteerProperty,
    reKey: rekeyProperty,
    clientIdleTimeout: clientIdleTimeoutProperty,
    ieee80211w: ieee80211wProperty,
    roaming: roamingProperty,
    captive: captiveProperty,
    roamingOKC: roamingOKCProperty,
    schedule: scheduleProperty
  },
};
export const offsetProperty: any = {
  name: "offset",
  in: "query",
  description: "Offset",
  schema: {type: "integer", minimum: 0, default: 0},
};


export const orderByProperty: any = {
  name: "orderBy",
  in: "query",
  description:
    "Sort data by networkId, networkName, description, networkType, venueCount, infraCount",
  schema: {
    type: "string",
    default: "networkId",
    maxLength: 100,
    enum: [
      "networkId",
      "networkName",
      "description",
      "networkTypeId",
      "venueCount",
      "infraCount",
      "networkServiceType"
    ],
  },
};
export const orderByForVenueProperty: any = {
  name: "orderBy",
  in: "query",
  description: "Sort data by networkId, networkName, networkType, infraCount",
  schema: {
    type: "string",
    default: "networkId",
    maxLength: 100,
    enum: ["networkId", "networkName", "networkTypeId", "infraCount"],
  },
};
export const orderProperty: any = {
  name: "order",
  in: "query",
  description: "Order in which data return",
  schema: {
    type: "string",
    default: "DESC",
    maxLength: 100,
    enum: ["ASC", "DESC"],
  },
};

export const limitProperty: any = {
  name: "limit",
  in: "query",
  description: "Limit max items",
  schema: {type: "integer", minimum: 1, default: 10},
};

export const searchNetworkProperty: any = {
  name: "search",
  in: "query",
  required: false,
  description: "Search by Network Name or description",
  schema: {type: "string"},
};

export const deleteNetworkProperty: any = {
  name: "deleteNetwork",
  in: "query",
  required: false,
  description: "delete Network",
  schema: {type: "boolean", default: false},
};

export const networkProperty = {
  networkId: networkIdProperty,
  networkName: networkNameProperty,
  networkTypeId: networkTypeIdProperty,
  configuration: configurationProperty,
  venueId: venueIdProperty,
  venueIdDelete: venueIdProperty,
  infrastructures: infrastructuresProperty,
  infrastructureIdDelete: infrastructuresProperty,
  orgId: orgIdProperty,
  venueCount: venueCountProperty,
  infrastructureCount: infrastructureCountProperty,
  description: descriptionProperty,
};

const generalConfigurationProperty = {
  type: "object",
  additionalProperties: false,
  required: ["applyToAPUplink", "applyToFabric", "taggedVlan", "untaggedVlan", "dynamicVlan"],
  properties: {
    applyToAPUplink: booleanDefaultTrueProperty,
    applyToFabric: booleanDefaultTrueProperty,
    taggedVlan: taggedVlanNetwork,
    untaggedVlan: untaggedVlanProperty,
    dynamicVlan: taggedVlanNetwork
  }
}

const generalConfigurationPatchProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    applyToAPUplink: booleanDefaultTrueProperty,
    applyToFabric: booleanDefaultTrueProperty,
    taggedVlan: taggedVlanNetwork,
    untaggedVlan: untaggedVlanProperty,
    dynamicVlan: taggedVlanNetwork,
    mgmtVlan: untaggedVlanProperty,
  }
}

const wiredNasIDProperty = {
  type: "object",
  additionalProperties: false,
  properties:{
    id: nasIDprop,
    type: nasTypeProp
  }
}

const ieeeProp = {
  type: "object",
  additionalProperties: false,
  //required: ["is-authenticator", "authentication-mode", "host-mode"],
  properties: {

    "guest-vlan": { type: "integer", minimum: 1, maximum: 4094, nullable: true },
    "macAuth": {
      type: "object",
      additionalProperties: false,
      required: ["mac-address-bypass"],
      properties: {
        "mac-address-bypass": { type: "boolean", default: false, nullable: true },
        "mac-address-bypass-timeout-minutes": { type: "integer", minimum: 0, maximum: 1440, default: 60, nullable: true },
      }
    },
    "nasId": wiredNasIDProperty,
  },
};

const v2Networkieee8021xProperty = {
  type: "object",
  additionalProperties: false,
  required: ["enable", "radius"],
  properties: {
    enable: booleanDefaultFalseProperty,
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
  }
};

const wiredAuthenticationTypeProperty = {
  type: "object",
  additionalProperties: false,
  required: ["ieee8021x", "advanceSettings"],
  properties:{
    ieee8021x: v2Networkieee8021xProperty,
    advanceSettings: ieeeProp,
  }
}

const wiredAuthenticationTypePatchProperty = {
  type: "object",
  additionalProperties: false,
  nullable:true,
  required: ["ieee8021x", "advanceSettings"],
  properties:{
    ieee8021x: v2Networkieee8021xProperty,
    advanceSettings: ieeeProp
  }
}

const portIsolationNetworkProperty = {
  type: "string",
  default: "NONE",
  enum: ["NONE", "ISOLATED", "PROMISCUOUS"],
}

const wiredSecuritySettingsProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    "dhcpSnooping": booleanDefaultFalseProperty,
    "arpInspect": booleanDefaultFalseProperty,
    "bpduGuard": bpduGuardProperty,
    "edgePort": booleanDefaultFalseProperty,
    "stormControl": stormControlProperty,
    "trustedPort": booleanDefaultFalseProperty,
    "portIsolation": portIsolationNetworkProperty,
    "ipSrcGuard": booleanDefaultFalseProperty,
  }
}

const poeNetworkWiredProperty = {
  type: "object",
  additionalProperties: false,
  required: ["enabled", "powerLimitMWatt", "priority"],
  properties:{
    enabled: booleanDefaultTrueProperty,
    powerLimitMWatt: powerLimitProperty,
    priority: priorityProperty
  }
}

const queryIntervalProperty = {
  type: "number",
  default: 120,
  minimum: 2,
  maximum: 31744,
};

const LastMemberIntervalProperty = {
  type: "number",
  default: 100,
  minimum: 1,
  maximum: 31744,
};

const maxResponseTimeProperty = {
  type: "number",
  default: 100,
  minimum: 10,
  maximum: 31740,
};

const multiCastProperty = {
  type: "object",
  additionalProperties: false,
  required: ["unknown-multicast-flood-control", "igmp", "enable"],
  properties: {
    enable: booleanDefaultTrueProperty,
    "unknown-multicast-flood-control": booleanDefaultTrueProperty,
    igmp: {
      type: "object",
      additionalProperties: false,
      required: [
        "snooping-enable",
        "version",
        "querier-enable",
        "fast-leave-enable",
        "queryIntervalSec",
        "lastMemberQueryIntervalSec",
        "maxResponseTimeSec",
      ],
      properties: {
        "snooping-enable": booleanDefaultTrueProperty,
        version: multiCastVersionProperty,
        "querier-enable": booleanDefaultFalseProperty,
        "fast-leave-enable": booleanDefaultFalseProperty,
        "queryIntervalSec": queryIntervalProperty,
        "lastMemberQueryIntervalSec": LastMemberIntervalProperty,
        "maxResponseTimeSec": maxResponseTimeProperty,
        "mrouter-enable": booleanDefaultFalseProperty,
        "proxy-reporting": booleanDefaultFalseProperty,
      },
    },
  },
};

const networkServiceTypeProperty = {
  type: "string",
  enum: NETWORK_SERVICE_TYPES,
  default: "LEGACY",
};

const wirelessNetworkTypes = {
  type: "string",
  enum: WIRELESS_NETWORK_TYPES,
}

const wiredSetttingsConfigurationProperty = {
  type: "object",
  additionalProperties: false,
  properties:{
    link: {
      type: "object",
      additionalProperties: false,
      required: ["enabled", "speed", "duplex"],
      properties:{
        enabled: booleanDefaultTrueProperty,
        speed: speedProperty,
        duplex: duplexProperty
      }
    },
    poe: poeNetworkWiredProperty,
    lldp:lldpProperties,
    dhcpRelay:lagdhcpProp,
    igmp:multiCastProperty

  }
}

const wiredConfigurationProperty = {
  type: "object",
  additionalProperties: false,
  properties:{
    isNone: booleanDefaultFalseProperty,
    authenticationType: wiredAuthenticationTypeProperty,
    settings:wiredSetttingsConfigurationProperty,
    securitySettings:wiredSecuritySettingsProperty
  }
};

const wiredConfigurationPatchProperty = {
  type: "object",
  additionalProperties: false,
  nullable: true,
  properties:{
    isNone: booleanDefaultFalseProperty,
    authenticationType: wiredAuthenticationTypePatchProperty,
    settings:wiredSetttingsConfigurationProperty,
    securitySettings:wiredSecuritySettingsProperty
  }
};

const passphrasesProperty = {
  type: "array",
  maxItems: 5,
  minItems: 1,
  items: {
    type: "object",
    additionalProperties: false,
    required: ["passphraseId", "password", "vlanId"],
    properties: {
      passphraseId: {
        type: "integer",
        minimum: 1,
        maximum: 5
      },
      password: {
        type: "string",
        minLength: 8,
        maxLength: 63
      },
      vlanId: {
        type: "integer",
        minimum: 1,
        maximum: 4094
      },
      expiresOn: {
        type: "string",
        format: "date-time",
        nullable: true,
      },
      upRateKbps: {
        type: "integer",
        minimum: 0,
        default: 0,
        nullable: true,
      },
      downRateKbps: {
        type: "integer",
        minimum: 0,
        default: 0,
        nullable: true,
      },
      notes: {
        type: "string",
        maxLength: 255
      }
    }
  }
};

// Passpoint Configuration Schema (uCentral pass-point)
const passpointConfigurationProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    enable: booleanDefaultFalseProperty,

    // Required fields
    "friendly-name": {
      type: "array",
      minItems: 1,
      items: {
        type: "string"
      }
    },
    "domain-name": {
      type: "array",
      minItems: 1,
      items: {
        type: "string"
      }
    },

    // Roaming Consortium
    "roaming-consortium": {
      type: "array",
      items: {
        type: "string"
      }
    },

    // Access Network Type
    "access-network-type": {
      type: "integer"
    },

    // 3GPP Cellular
    "anqp-3gpp-cell-net": {
      type: "array",
      items: {
        type: "string"
      }
    },

    // NAI Realm
    "nai-realm": {
      type: "array",
      items: {
        type: "string"
      }
    },

    // Venue Information
    "venue-name": {
      type: "array",
      items: {
        type: "string"
      }
    },
    "venue-group": {
      type: "integer"
    },
    "venue-type": {
      type: "integer"
    },
    "venue-url": {
      type: "array",
      items: {
        type: "string",
        format: "uri",
        maxLength: 256
      }
    },

    // Interworking/Hotspot 2.0 booleans
    asra: booleanDefaultFalseProperty,  // Additional Step Required for Access
    internet: booleanDefaultTrueProperty,  // CRITICAL: Internet connectivity
    esr: booleanDefaultFalseProperty,  // Emergency Services Reachable
    uesa: booleanDefaultFalseProperty,  // Unauth Emergency Service Accessible

    // HESSID
    hessid: {
      type: "string"
    },

    // Connection Capability
    "connection-capability": {
      type: "array",
      items: {
        type: "string"
      }
    },

    // DGAF and other features
    "disable-dgaf": booleanDefaultFalseProperty,
    osen: booleanDefaultFalseProperty,  // OSU Server-only Authentication

    // ANQP Domain ID
    "anqp-domain": {
      type: "integer"
    },

    // IP Address Type Availability
    "ipaddr-type-available": {
      type: "integer"
    },

    // Network Authentication Type
    "auth-type": {
      type: "object",
      additionalProperties: false,
      properties: {
        type: {
          type: "string"
        },
        url: {
          type: "string"
        }
      }
    },

    // WAN Metrics
    "wan-metrics": {
      type: "object",
      additionalProperties: false,
      properties: {
        "link-status": {
          type: "string"
        },
        symmetric: booleanDefaultFalseProperty,
        "at-capacity": booleanDefaultFalseProperty,
        downlink: {type: "integer"},
        uplink: {type: "integer"},
        "downlink-load": {type: "integer"},
        "uplink-load": {type: "integer"},
        lmd: {type: "integer"}
      }
    },

    // QoS Map Set
    "qos-map": {
      type: "array",
      maxItems: 21,  // up to 21 DSCP exceptions per PDF
      items: {
        type: "object",
        additionalProperties: false,
        properties: {
          dscp: {type: "integer", minimum: 0, maximum: 63},
          "user-priority": {type: "integer", minimum: 0, maximum: 7}
        },
        required: ["dscp", "user-priority"]
      }
    },

    // Operating Class
    "operating-class": {
      type: "string"
    },

    // BSS Load Element
    "bss-load": {
      type: "string"
    },

    // GAS Address3 Behavior
    "gas-address3": {
      type: "integer"
    },

    // Proxy ARP
    "proxy-arp": booleanDefaultFalseProperty,

    // Operator Icon Metadata
    icons: {
      type: "array",
      items: {
        type: "object",
        additionalProperties: false,
        properties: {
          width: {type: "integer", minimum: 1},
          height: {type: "integer", minimum: 1},
          type: {type: "string"},  // MIME type like "image/png"
          icon: {type: "string"},  // filename
          language: {type: "string", pattern: "^[a-z]{3}$"}
        },
        required: ["width", "height", "type", "icon"]
      }
    },

    // Terms and Conditions
    tos: {
      type: "object",
      additionalProperties: false,
      properties: {
        filename: {type: "string", maxLength: 256},
        timestamp: {type: "integer", minimum: 0},
        "server-url": {type: "string", format: "uri", maxLength: 256}
      }
    },

    // Advanced passpoint parameters (JSON blob)
    advanced: {
      type: "object",
      additionalProperties: true
    }
  }
};

// Patch version
const passpointConfigurationPatchProperty = {
  type: "object",
  nullable: true,
  additionalProperties: false,
  properties: {
    ...passpointConfigurationProperty.properties,
    "friendly-name": {
      type: "array",
      nullable: true,
      items: {
        type: "string"
      }
    },
    "domain-name": {
      type: "array",
      nullable: true,
      items: {
        type: "string"
      }
    },
    "auth-type": {
      type: "object",
      nullable: true,
      additionalProperties: false,
      properties: passpointConfigurationProperty.properties["auth-type"].properties
    },
    "wan-metrics": {
      type: "object",
      nullable: true,
      additionalProperties: false,
      properties: passpointConfigurationProperty.properties["wan-metrics"].properties
    },
    "qos-map": {
      type: "array",
      nullable: true,
      items: passpointConfigurationProperty.properties["qos-map"].items
    },
    icons: {
      type: "array",
      nullable: true,
      items: passpointConfigurationProperty.properties.icons.items
    },
    tos: {
      type: "object",
      nullable: true,
      additionalProperties: false,
      properties: passpointConfigurationProperty.properties.tos.properties
    },
    advanced: {
      type: "object",
      nullable: true,
      additionalProperties: true
    }
  }
};

const wirelessConfigurationProperty = {
  type: "object",
  additionalProperties: false,
  properties:{
    ssid: networkNameProperty,
    password: passwordProperty,
    securityType: securityTypeProperty,
    downRateKbps: downStreamProperty,
    upRateKbps: upStreamProperty,
    clientIsolation: clientProperty,
    isolationAllowedMacs: allowedMacsProperty,
    aaa: {
      type: "object",
      additionalProperties: false,
      properties:{
        radSec: booleanDefaultFalseProperty,
        radius: radiusServerProp,
        AuthPort: authenticationPortProp,
        AccPort: accountingPortProp,
        secret: secretProp,
        interval: accLevelProp,
        nas_identifier: nasIDprop,
        enable_COA: COAProp,
        COA_host: COA_hostProp,
        COA_port: COA_portProp,
        COA_secret: COA_secretProp,
        roamingKey: roamingOKCProperty,
      }
    },
    passphrases: passphrasesProperty,
    radSecSettings:radSecProperty,
    aaaMacAuth: aaaMacAuthProp,
    networkType: wirelessNetworkTypes,
    mobilityDomain: domainIdentifierProperty,
    hidden: hiddenProperty,
    ieee80211k: ieee80211kV2Property,
    stickySteer: stickySteerProperty,
    reKey: rekeyProperty,
    clientIdleTimeout: clientIdleTimeoutProperty,
    ieee80211w: ieee80211wProperty,
    roaming: roamingProperty,
    captive: captiveProperty,
    schedule: scheduleProperty,
    passpoint: passpointConfigurationProperty,
  }
}

const wirelessConfigurationPatchProperty = {
  type: "object",
  additionalProperties: false,
  properties:{
    ssid: networkNameProperty,
    password: passwordProperty,
    securityType: securityTypeProperty,
    downRateKbps: downStreamProperty,
    upRateKbps: upStreamProperty,
    clientIsolation: clientProperty,
    isolationAllowedMacs: allowedMacsProperty,
    aaa: {
      type: "object",
      nullable: true,
      additionalProperties: false,
      properties:{
        radSec: booleanDefaultFalseProperty,
        radius: radiusServerProp,
        AuthPort: authenticationPortProp,
        AccPort: {...accountingPortProp, nullable: true},
        secret: secretProp,
        interval: accLevelProp,
        nas_identifier: nasIDprop,
        enable_COA: COAProp,
        COA_host: COA_hostProp,
        COA_port: COA_portProp,
        COA_secret: COA_secretProp,
        roamingKey: roamingOKCProperty,
      }
    },
    passphrases: passphrasesProperty,
    radSecSettings:{...radSecProperty, nullable: true},
    aaaMacAuth: aaaMacAuthProp,
    networkType: wirelessNetworkTypes,
    mobilityDomain: domainIdentifierProperty,
    hidden: hiddenProperty,
    ieee80211k: ieee80211kV2Property,
    stickySteer: stickySteerProperty,
    reKey: rekeyProperty,
    clientIdleTimeout: clientIdleTimeoutProperty,
    ieee80211w: ieee80211wProperty,
    roaming: roamingProperty,
    captive: captiveProperty,
    schedule: {...scheduleProperty, nullable: true},
    passpoint: passpointConfigurationPatchProperty,
  }
}

export const networkV2ConfigurationProperty = {
  type: "object",
  additionalProperties: false,
  required: ["general"],
  properties:{
    general: generalConfigurationProperty,
    wireless: wirelessConfigurationProperty,
    wired: wiredConfigurationProperty
  }
}

export const networkV2ConfigurationPatchProperty = {
  type: "object",
  additionalProperties: false,
  properties:{
    general: generalConfigurationPatchProperty,
    wireless: wirelessConfigurationPatchProperty,
    wired: wiredConfigurationPatchProperty
  }
}

const wirelessInfrastructure = {
  type: "array",
  uniqueItems: true,
  items: {
    type: "object",
    additionalProperties: false,
    required: ["infraItemId", "bands"],
    properties:{
      infraItemId: {type: "integer", minimum: 1},
      bands: wifiBandsProperty
    }
  }
}

const wirelessVenues = {
  type: "array",
  uniqueItems: true,
  items: {
    type: "object",
    additionalProperties: false,
    required: ["venueId", "bands"],
    properties:{
      venueId: {type: "integer", minimum: 1},
      bands: wifiBandsProperty
    }
  },
}

export const networkV2Property = {
  networkId: networkIdProperty,
  networkName: networkNameProperty,
  // networkTypeId: networkTypeIdProperty,
  networkServiceType: networkServiceTypeProperty,
  configuration: networkV2ConfigurationProperty,
  orgId: orgIdProperty,
  wiredInfrastructure: wiredInfrastructure,
  wiredVenues: wiredVenueProperty,
  wirelessInfrastructure: wirelessInfrastructure,
  wirelessVenues: wirelessVenues,
  venueCount: venueCountProperty,
  infrastructureCount: infrastructureCountProperty,
  description: descriptionProperty,
}

export const networkV2PatchProperty = {
  networkId: networkIdProperty,
  networkName: networkNameProperty,
  // networkTypeId: networkTypeIdProperty,
  networkServiceType: networkServiceTypeProperty,
  configuration: networkV2ConfigurationPatchProperty,
  orgId: orgIdProperty,
  wiredInfrastructure: wiredInfrastructure,
  wiredVenues: wiredVenueProperty,
  wirelessInfrastructure: wirelessInfrastructure,
  wirelessVenues: wirelessVenues,
  venueCount: venueCountProperty,
  infrastructureCount: infrastructureCountProperty,
  description: descriptionProperty,
}

export const networkIdPathProperty: any = {
  name: "id",
  in: "path",
  description: "networkId",
  schema: {type: "integer"},
};

export const networkIDPathProperty: any = {
  name: "networkId",
  in: "path",
  description: "networkId",
  schema: {type: "integer"},
};

export const orgIdPathProperty: any = {
  name: "orgId",
  in: "path",
  description: "orgId",
  schema: {type: "integer"},
};

export const orgPathProperty: any = {
  name: "id",
  in: "path",
  description: "orgId",
  schema: {type: "integer"},
};

export const orgIdQueryProperty: any = {
  name: "orgId",
  in: "query",
  required: true,
  description: "orgId",
  schema: {type: "integer", minimum: 1},
};

export const lanPortsQueryProperty: any = {
  name: 'LANInfrasOnly',
  in: 'query',
  required: false,
  description: 'Return only LAN infras',
  schema: {type: 'boolean', default: false}
};

export const networkIdQueryProperty: any = {
  name: 'networkId',
  in: 'query',
  required: false,
  description: 'networkId',
  schema: {type: "integer", minimum: 0}
}
