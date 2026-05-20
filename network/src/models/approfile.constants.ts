import {radiusServerProp, authenticationPortProp, secretProp, accountingPortProp, COA_hostProp, COA_portProp, COA_secretProp, nasIDprop} from './network.model';
import {inheritProp, ipv4Regex} from './switch-config.constants';

const vlanProperty = {
  type: "integer",
  minimum: 0,
  maximum: 4096,
  not: { enum: [1] },
}

const taggedVlansProp = {
  type: "array",
  items: {
    type: "number",
    minimum: 0,
    maximum: 4096,
    not: { enum: [1] },
  },
}

export const ipv4Property = {
  type: "string",
  pattern: ipv4Regex
}

export const peersProperty = {
  type: "array",
  minItems: 1,
  items:{
    type: "object",
    additionalProperties: false,
    properties:{
      "peer_bgp_asn":{type:"number"},
      "peer_management_ipv4":ipv4Property,
    }
  }
}

export const vniMapProperty = {
  type: "array",
  minItems:1,
  items:{
    type:"object",
    additionalProperties:false,
    required:["vlan_id","vni"],
    properties:{
      "vlan_id": {type: "number"},
      "vni": {type: "number"}
    }
  }
}

export const vxLanProperty = {
  type: "object",
  additionalProperties: false,
  required:["enable","management_ipv4","loopback_ipv4","port","bgp_asn", "peers", "vlans"],
  properties: {
    "enable": {type: "boolean"},
    "management_ipv4":ipv4Property,
    "loopback_ipv4":ipv4Property,
    "port": {type: "number", default:4789},
    "bgp_asn":{type: "number"},
    "vlans":vniMapProperty,
    "peers": peersProperty
  }
}

export const vxLanConfigurationProperty = {
  vxlan_evpn:vxLanProperty,
  reset: {type:"boolean", default:false}
}

export const httpProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    port: {type: "integer", default: 80}
  }
}

export const sshProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    port: {type: "integer", default: 22}
  }
}

export const randomPasswordProperty = {
  type:"boolean",
  default:true,
}

const duplexProperty = {
  default:"auto",
  type:"string", enum:["half","full","auto"]
}

export const integerSpeedProperty = {
  type: "integer",
  enum: [10, 100, 1000, 2500, 5000, 10000]
};

export const stringSpeedProperty = {
  type: "string",
  enum: ["auto"],
};

export const speedPortProperty = {
  default:"auto",
  anyOf: [integerSpeedProperty, stringSpeedProperty],
}

export const inheritPortsProperty = {
  type: "object",
  additionalProperties: false,
  required: ["name"],
  properties: {
    "name": {type: "string", enum: ["LAN1", "LAN2", "LAN3", "LAN4", "LAN5", "LAN6", "LAN7", "LAN8", "LAN9", "LAN"]},
    "speed": {default: "inherit", anyOf:[speedPortProperty, inheritProp]},
    "vlan": {default: "inherit", anyOf:[inheritProp,vlanProperty]},
    "taggedVlans": {default: "inherit", anyOf:[inheritProp,taggedVlansProp]},
    "duplex":{default: "inherit", anyOf:[duplexProperty, inheritProp]},
    "status": {default: "inherit", anyOf:[inheritProp, {type:"boolean"}]}
  }
}

export const inheritConfiguration:any = {
  type: "object",
  additionalProperties: false,
  properties: {
    leds: { default: "inherit", anyOf: [{type: "boolean"}, {type: "string", default: "inherit", enum:["inherit"]}] },
    "Ports": {
      type: "array",
      items: inheritPortsProperty
    }
  }
}


export const apProfileParametersProperty = {
  "name": {type: "string"},
  "speed": speedPortProperty,
  "vlan": vlanProperty,
  "taggedVlans": taggedVlansProp,
  "duplex":duplexProperty,
  "status": {type: "boolean"},
  "ieee8021x":{type: "boolean"},
}

export const EAP101Property = {
  type: "object",
  additionalProperties: false,
  required: [
    "infraTypeId",
    "lanPort",
    "uplinkPort",
    "usbPort",
    "leds",
    "customize",
    "Ports"
  ],
  properties: {
    "infraTypeId": {type: "integer", enum: [10]},
    "lanPort": {type: "integer"},
    "uplinkPort": {type: "integer"},
    "usbPort": {type: "integer"},
    "leds": {type: "boolean"},
    "customize": {type: "boolean"},
    "Ports": {
      type: "array",
      items: {
        type: "object",
        additionalProperties: false,
        properties: apProfileParametersProperty
      }
    },
  }
}

export const EAP102Property = {
  type: "object",
  additionalProperties: false,
  required: [
    "infraTypeId",
    "lanPort",
    "uplinkPort",
    "usbPort",
    "leds",
    "customize",
    "Ports"
  ],
  properties: {
    "infraTypeId": {type: "integer", enum: [11]},
    "lanPort": {type: "integer"},
    "uplinkPort": {type: "integer"},
    "usbPort": {type: "integer"},
    "leds": {type: "boolean"},
    "customize": {type: "boolean"},
    "Ports": {
      type: "array",
      items: {
        type: "object",
        additionalProperties: false,
        properties: apProfileParametersProperty
      }
    },
  }
}

export const EAP104Property = {
  type: "object",
  additionalProperties: false,
  required: [
    "infraTypeId",
    "lanPort",
    "uplinkPort",
    "usbPort",
    "leds",
    "customize",
    "Ports"
  ],
  properties: {
    "infraTypeId": {type: "integer", enum: [12]},
    "lanPort": {type: "integer"},
    "uplinkPort": {type: "integer"},
    "usbPort": {type: "integer"},
    "leds": {type: "boolean"},
    "customize": {type: "boolean"},
    "Ports": {
      type: "array",
      items: {
        type: "object",
        additionalProperties: false,
        properties: apProfileParametersProperty
      }
    },
  }
}

export const CIG_WF196Property = {
  type: "object",
  additionalProperties: false,
  required: [
    "infraTypeId",
    "lanPort",
    "uplinkPort",
    "usbPort",
    "leds",
    "customize",
    "Ports"
  ],
  properties: {
    "infraTypeId": {type: "integer", enum: [6]},
    "lanPort": {type: "integer"},
    "uplinkPort": {type: "integer"},
    "usbPort": {type: "integer"},
    "leds": {type: "boolean"},
    "customize": {type: "boolean"},
    "Ports": {
      type: "array",
      items: {
        type: "object",
        additionalProperties: false,
        properties: apProfileParametersProperty
      }
    },
  }
}

export const modelProperty = {
  type: "object",
  additionalProperties: false,
  required: [
    "infraTypeId",
    "lanPort",
    "uplinkPort",
    "usbPort",
    "leds",
    "customize",
    "Ports"
  ],
  properties: {
    "infraTypeId": {type: "integer", minimum: 1},
    "lanPort": {type: "integer"},
    "uplinkPort": {type: "integer"},
    "usbPort": {type: "integer"},
    "leds": {type: "boolean"},
    "customize": {type: "boolean"},
    "Ports": {
      type: "array",
      items: {
        type: "object",
        additionalProperties: false,
        required: ["name","speed","vlan","duplex","status","ieee8021x"],
        properties: apProfileParametersProperty
      }
    },
  }
}

export const modelPatchProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    "infraTypeId": {type: "integer", minimum: 1},
    "lanPort": {type: "integer"},
    "uplinkPort": {type: "integer"},
    "usbPort": {type: "integer"},
    "leds": {type: "boolean"},
    "customize": {type: "boolean"},
    "Ports": {
      type: "array",
      items: {
        type: "object",
        additionalProperties: false,
        required: ["name"],
        properties: apProfileParametersProperty
      }
    },
  }
}


export const infraTypeDataProperty = {
  "6": CIG_WF196Property,
  "10": EAP101Property,
  "11": EAP102Property,
  "12": EAP104Property,
}

const ieee8021xProperty = {
  "use-local-certificates": {type: "boolean", default:true},
  "ports":{type: "array", items: {type: "string"}},
  "mode": {type: "string", default: "radius"},
  "radSec": {type: "boolean", default: false},
  "radius": {
    type: "object",
    additionalProperties: false,
    required: [
      "auth-server-addr",
      "auth-server-port",
      "auth-server-secret",
      "acct-server-addr",
      "acct-server-port",
      "acct-server-secret"
    ],
    properties: {
      "auth-server-addr": radiusServerProp,
      "auth-server-port": authenticationPortProp,
      "auth-server-secret":secretProp,
      "acct-server-addr": {type: "string"},
      "acct-server-port": accountingPortProp,
      "acct-server-secret": {type: "string"},
      "coa-server-addr": COA_hostProp,
      "coa-server-port": COA_portProp,
      "coa-server-secret": COA_secretProp,
      "nas-identifier": nasIDprop,
      "mac-address-bypass": {type: "boolean", default:false}
    }
  }
}

const ieee8021xPatchProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    "use-local-certificates": {type: "boolean", default:true},
    "ports":{type: "array", items: {type: "string"}},
    "mode": {type: "string", default: "radius"},
    "radSec": {type: "boolean", default: false},
    "radius": {
      type: "object",
      additionalProperties: false,
      properties: {
        "auth-server-addr": radiusServerProp,
        "auth-server-port": authenticationPortProp,
        "auth-server-secret":secretProp,
        "acct-server-addr": {type: "string"},
        "acct-server-port": accountingPortProp,
        "acct-server-secret": {type: "string"},
        "coa-server-addr": COA_hostProp,
        "coa-server-port": COA_portProp,
        "coa-server-secret": COA_secretProp,
        "nas-identifier": nasIDprop,
        "mac-address-bypass": {type: "boolean", default:false}
      }
    }
  }
}

export const logProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    host: {type: "string", default: "logs.shastacloud.com"},
    port: {type: "integer", default: 514},
    proto: {type: "string", default: "tcp"},
    size: {type: "integer", default: 4096}
  }
}

export const realmsProperty = {
  type: "array",
  minItems: 1,
  items: {
    type: "object",
    additionalProperties: false,
    required: ["protocol", "realm", "host", "port", "use-local-certificates"],
    properties: {
      protocol: {type: "string", default: "radsec"},
      realm: {
        type: "array",
        minItems: 1,
        items: {
          type: "string",
          enum: ["*"]
        }
      },
      host: {type: "string", default: "1.1.1.1"},
      port: {type: "integer", minimum: 1024, maximum: 65535},
      "use-local-certificates": {type: "boolean", default: false},
      "ca-certificate": {type: "string"},
      "certificate": {type: "string"},
      "private-key": {type: "string"}
    },
    allOf: [
      {
        if: {
          properties: {
            "use-local-certificates": {const: false}
          }
        },
        then: {
          required: ["ca-certificate", "certificate", "private-key"]
        }
      }
    ],
  }
}


export const radSecProperty = {
  type: "object",
  additionalProperties: false,
  properties:{
    enable: {type: "boolean", default:false},
    realms: realmsProperty
  },
  // allOf: [
  //   {
  //     if: {
  //       properties: {
  //         "enable": {const: true}
  //       }
  //     },
  //     then: {
  //       required: ["realms"]
  //     }
  //   }
  // ]
}

export const apProfileConfigProperty = {
  type: "object",
  additionalProperties: false,
  required: ["InfraModels","services"],
  properties: {
    "InfraModels": {
      type: "object",
      properties:{
        ...infraTypeDataProperty
      }
    },
    "services":{
      type: "object",
      additionalProperties: false,
      required: ["ieee8021x","http","ssh","log", "radius-proxy", "random-password"],
      properties:{
        "ieee8021x": {
          type: "object",
          additionalProperties: false,
          properties:{
            ...ieee8021xProperty
          }
        },
        "http": httpProperty,
        "ssh": sshProperty,
        "log": logProperty,
        "radius-proxy": radSecProperty,
        "random-password": randomPasswordProperty
      }
    }
  }
}

export const apServicesProperty = {
  type: "object",
  additionalProperties: false,
  required: [
    "ieee8021x",
    "http",
    "ssh",
    "log",
    "radius-proxy",
    "random-password"
  ],
  properties: {
    "ieee8021x": ieee8021xPatchProperty,
    "http": httpProperty,
    "ssh": sshProperty,
    "log": logProperty,
    "radius-proxy": radSecProperty,
    "random-password": randomPasswordProperty
  }
}

export const apProfileServicesProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    "ieee8021x": ieee8021xPatchProperty,
    "http": httpProperty,
    "ssh": sshProperty,
    "log": logProperty,
    "radius-proxy": radSecProperty,
    "random-password": randomPasswordProperty
  }
}


export const apProfilePatchProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    "InfraModels": {
      type: "object",
      properties:{
        "1": modelPatchProperty
      }
    },
    "services":apProfileServicesProperty
  }
}

