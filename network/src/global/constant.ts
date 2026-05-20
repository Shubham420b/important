const AUTH0: AUTH0 = {
  ORG_ID: 'http://shasta-cloud.net/orgId',
  PERMISSION: 'http://shasta-cloud.net/permissions',
  SESSION_EXPIRY: parseInt(process.env.SESSION_EXPIRY || '') || 10000
}
const TIP_ROUTE: TIP_ROUTE = {

  INVENTORY: process.env.TIP_PROV_URL + "/inventory/",
  VENUE: process.env.TIP_PROV_URL + "/venue/",
  DEVICE: process.env.TIP_GATEWAY_URL + "/device/",
  AUTH: process.env.TIP_AUTH_URL || '',
}
const SCOPE: SCOPE = {
  MANAGE: 4,
  DELETE: 3,
  UPDATE: 2,
  VIEW: 1,
  NONE: 0
}
const HIERARCHY: HIERARCHY = {
  INVALID: 0,
  NEED_VALIDATION: 1,
  VALIDATED: 2
}
const LEVEL_TYPE: LEVEL_TYPE = {
  SHASTA: {
    TAG: 'Shasta',
    ADMIN: 'Platform-Admin',
    ID: 1,
    ADMIN_ID: 1,
  },
  MSP: {
    TAG: 'MSP',
    ADMIN: 'MSP-Admin',
    ID: 2,
    ADMIN_ID: 3,
  },
  BUSINESS: {
    TAG: 'Business',
    ADMIN: 'Business-Admin',
    ID: 3,
    ADMIN_ID: 5
  },
  VIRTUAL_WAREHOUSE: {
    TAG: 'Virtual Warehouse',
    ADMIN: '',
    ID: 4,
    ADMIN_ID: 0
  }
}

export const CONSTANT: any = {
  TIP_ROUTE: TIP_ROUTE,
  AUTH0: AUTH0,
  HIERARCHY: HIERARCHY,
  LEVEL_TYPE: LEVEL_TYPE,
  MAX_HIERARCHY_LEVEL: 4,
  SCOPE: SCOPE
}

export const portConfiguration: portConfigBody = {
  name: "LAN",
  vlan: 0,
  speed: "auto",
  duplex: "auto",
  status: true,
  ieee8021x: false,
}

export const compareSpeedDuplex: speedDuplexBody = {
  speed: 1000,
  duplex: "full"
}

export const NUMBER_OF_SSID = 8;

export const NUMBER_OF_LAG = 28;
