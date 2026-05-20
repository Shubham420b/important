import {ipv4Regex, jumboFramesProperty, nonVoiceTrafficProperty, ntpServerProperty, subnetRegex, subnetStringProp, voiceDetectionProperty} from '../switch-config';
import {booleanDefaultTrueProperty, recoveryNwProperty} from '../approfile';

const ETHERNET_PATTERN = "^Ethernet([0-5]?[0-9])$";

const booleanDefaultFalseProperty = {
  type: 'boolean',
  default: false
}

const ethernetPortsProperty = {
  type: "array",
  items: {
    type: "string",
    pattern: ETHERNET_PATTERN
  }
}

const ethernetProperty = {
  type: 'string',
  pattern: ETHERNET_PATTERN
}

const stringProperty = {
  type: 'string'
}

const numberProperty = {
  type: 'number',
  minimum: 1
}

const subnetArrayProp = {
  type: "array",
  items: {
    type: "object",
    additionalProperties: false,
    required: ["prefix","name"],
    properties: {
      name: stringProperty,
      prefix: subnetStringProp,
    },
  },
};

const routeProp = {
  type: "array",
  items: {
    type: "object",
    additionalProperties: false,
    required: ["prefix","nexthop","name"],
    properties: {
      name: stringProperty,
      prefix: subnetStringProp,
      nexthop: { type: "string", pattern: ipv4Regex },
    },
  },
};

const staticRoutingProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    blackhole: subnetArrayProp,
    unreachable: subnetArrayProp,
    route: routeProp,
  },
}

const timeoutProperty = {
  type: "string",
  enum: ["short", "long"],
  default: "long"
}

const infraLagGroupProperty = {
  type: "object",
  additionalProperties: false,
  required: ["infraItemId", "lagId", "name", "ports"],
  properties: {
    "infraItemId": numberProperty,
    "lagId": numberProperty,
    "name": stringProperty,
    "timeout": timeoutProperty,
    "ports": ethernetPortsProperty,
  }
}

const infraMLagGroupProperty = {
  type: "object",
  additionalProperties: false,
  required: ["mlagId", "name", "infrastructures"],
  properties: {
    "mlagId": numberProperty,
    "name": stringProperty,
    "infrastructures": {
      type: "array",
      maxItems: 2,
      items: {
        type: "object",
        additionalProperties: false,
        required: ["infraItemId", "memberPorts", "peerPort"],
        properties:{
          "infraItemId": numberProperty,
          "memberPorts": ethernetPortsProperty,
          "peerPort": ethernetProperty
        }
      }
    }
  }
}

const managementProperty = {
  type: 'object',
  additionalProperties: false,
  properties:{
    "telnet": booleanDefaultFalseProperty,
    "ssh": booleanDefaultFalseProperty,
    "snmp": booleanDefaultFalseProperty,
    "https": booleanDefaultFalseProperty,
    "randomPassword": booleanDefaultFalseProperty,
  }
}

const portMirrorProperty = {
  type: "object",
  additionalProperties: false,
  required: ["analysisPort", "monitorPorts", "infraItemId", "name"],
  properties: {
    "analysisPort": ethernetProperty,
    "monitorPorts": ethernetPortsProperty,
    "infraItemId": numberProperty,
    "name": stringProperty,
  }
}

const loopbackProtocolProperty = {
  type:"object",
  additionalProperties: false,
  properties: {
    protocol: {
      type: "string",
      default: "rstp",
      enum: ["rpvstp", "mstp", "none", "rstp"],
    },
    priority: {
      type: "array",
      items: {
        type: "object",
        additionalProperties: false,
        required: ["infraItemId", "priority"],
        properties: {
          infraItemId: numberProperty,
          priority: {
            type: "number",
            enum: [0, 4096, 8192, 12288, 16384, 20480, 24576, 28672, 32768, 36864, 40960, 45056, 49152, 53248, 57344, 61440],
            default: 32768
          }
        }
      }
    }
  }
}

const portGroupProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    lag: {type: "array", items: infraLagGroupProperty},
    mlag: {type: "array", items: infraMLagGroupProperty},
    portMirror: {type: "array", items: portMirrorProperty}
  }
}

const igmpQuerierProperty:any = {
  type: 'array',
  items: {
    type: 'object',
    additionalProperties: false,
    required: ['infraItemId'],
    properties: {
      infraItemId: numberProperty,
    }
  }
}

const voiceVlanVstackProperty:any = {
  type: 'object',
  additionalProperties: false,
  required: ['vlan', "voiceDetection", "nonVoiceTraffic"],
  properties:{
    vlan: {type: 'number', minimum: 0, maximum: 4094},
    voiceDetection: voiceDetectionProperty,
    nonVoiceTraffic: nonVoiceTrafficProperty
  }
}

const l3SVIInterfacesProperty:any = {
  type: 'array',
  items: {
    type: 'object',
    additionalProperties: false,
    required: ['infraItemId', "interfaces"],
    properties:{
      infraItemId: numberProperty,
      interfaces: {
        type: 'array',
        items: {
          type: 'object',
          additionalProperties: false,
          required: ['vlan', 'description', 'subnet'],
          properties:{
            vlan: {type: 'number', minimum: 1, maximum: 4094},
            subnet: {type: 'string', pattern: subnetRegex},
            description: stringProperty,
          }
        }
      }
    }
  }
}

export const switchConfigProperty:any = {
  type: 'object',
  additionalProperties: false,
  properties:{
    "loopbackProtocol": loopbackProtocolProperty,
    "jumboFrames": jumboFramesProperty,
    "ntp": ntpServerProperty,
    "staticRouting": staticRoutingProperty,
    "portGroups": portGroupProperty,
    "management": managementProperty,
    "igmpQuerier": igmpQuerierProperty,
    "voiceVlan": voiceVlanVstackProperty,
    "l3SVIInterfaces": l3SVIInterfacesProperty
  }
}

export const apManagementProperty:any = {
  type: 'object',
  additionalProperties: false,
  properties:{
    ssh: booleanDefaultFalseProperty,
    randomPassword: booleanDefaultFalseProperty,
  }
}

export const apConfigProperty:any = {
  type: 'object',
  additionalProperties: false,
  properties:{
    management: apManagementProperty,
    leds: booleanDefaultTrueProperty,
    recoveryNetwork: recoveryNwProperty
  }
}

export const vstackConfigProperty:any = {
  type: 'object',
  additionalProperties: false,
  properties:{
    "switchConfig": switchConfigProperty,
    "apConfig": apConfigProperty
  }
}
