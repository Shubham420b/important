export declare global {
    interface AUTH0 {
      ORG_ID: string
      PERMISSION: string
      SESSION_EXPIRY: number
    }
    interface TIP_ROUTE {
        INVENTORY: string,
        VENUE: string,
        DEVICE: string,
        ENTITY: string,
        CERTIFICATE: string,
        TRANSFER: string,
        AUTH: string,
        DEVICEMODEL:string,
    }
    namespace CONSTANT {
      const TIP_ROUTE: TIP_ROUTE
      const AUTH0: AUTH0
      const SCOPE: SCOPE
      const HIERARCHY: HIERARCHY
      const LEVEL_TYPE: LEVEL_TYPE
      const MAX_HIERARCHY_LEVEL: number
    }

    interface SCOPE{
      MANAGE: number
      DELETE: number
      UPDATE: number
      VIEW: number
      NONE: number
    }
    interface LEVEL_TYPE{
      SHASTA: {
        TAG: string
        ADMIN: string
        ID: number
        ADMIN_ID: number
      }
      MSP: {
        TAG: string
        ADMIN: string
        ID: number
        ADMIN_ID: number
      }
      BUSINESS: {
        TAG: string
        ADMIN: string
        ID: number
        ADMIN_ID: number
      }
      VIRTUAL_WAREHOUSE: {
        TAG: string
        ADMIN: string
        ID: number
        ADMIN_ID: number
      }
    }
    interface HIERARCHY{
      INVALID: number
      NEED_VALIDATION: number
      VALIDATED: number
    }

    interface portConfigBody {
      name: string;
      vlan: number;
      speed: number | string;
      duplex: string;
      status: boolean;
      ieee8021x: boolean
    }
    interface speedDuplexBody {
      speed: number,
      duplex: string,
    }

    interface wiredAPPortConfig{
      duplex: string,
      status: string,
      speed: string,
      vlan: string
    }

    interface stormControl{
      broadcastPPS: number,
      multicastPPS: number,
      unknownUnicastPPS: number,
    }

    interface bpduGuard{
      enabled: boolean
      autoRecoveryIntvlSecs: number
    }

    interface lldpSwitch{
      enabled: string | boolean,
      "8023TLV": string | boolean,
      "8021TLV": string | boolean,
      MEDTLV: string | boolean,
    }

    interface voicedVlanConfig{
      voiceDetection: string | boolean,
      nonVoiceTraffic: string | boolean
    }

    interface switchPOEConfig{
      "admin-mode": string | boolean,
      detection: string,
      "power-limit": string | number,
      priority: string,
    }

    interface vlanConfig{
      untaggedVlan: number,
      taggedVlans: number[],
    }

    interface wiredSwitchPortConfig{
      duplex: string,
      enabled: string | boolean,
      speed: string | number,
      vlan: string | vlanConfig,
      lldp: lldpSwitch,
      voiceVlan: voicedVlanConfig,
      poe?: switchPOEConfig,
      bpduGuard: string | bpduGuard,
      stormControl: string | stormControl,
      trustedPort: string | boolean,
      edgePort: string | boolean,
      ipSrcGuard: string | boolean,
    }

    interface infraPriorityConfig{
      infraItemId: number,
      priority: number,
    }

    interface loopbackProtocolConfig{
      protocol: string,
      priority: infraPriorityConfig[],
    }

    interface switchConfigType {
      loopbackProtocol: loopbackProtocolConfig,
      jumboFrames: boolean,
      ntp: string[],
      staticRouting: {
        blackhole: any[],
        route: any[],
        unreachable: any[]
      },
      portGroups: {
        lag: any[],
        mlag: any[],
        portMirror: any[]
      },
      management: {
        telnet: boolean,
        ssh: boolean,
        https: boolean,
        snmp: boolean,
        randomPassword: boolean
      },
      igmpQuerier: any[],
      voiceVlan: {
        vlan: number,
        voiceDetection: string,
        nonVoiceTraffic: string
      },
      l3SVIInterfaces: any[]
    }

    interface apConfigType {
      management: {
        ssh: boolean,
        randomPassword: boolean
      },
      leds: boolean,
      recoveryNetwork: string
    }

    interface vStackConfig {
      switchConfig: switchConfigType,
      apConfig: apConfigType
    }
  }
