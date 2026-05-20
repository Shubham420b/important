
const AUTH0: AUTH0 = {
  ORG_ID: 'http://shasta-cloud.net/orgId',
  PERMISSION: 'http://shasta-cloud.net/permissions',
  SESSION_EXPIRY: parseInt(process.env.SESSION_EXPIRY || '') || 10000
}
const TIP_ROUTE: TIP_ROUTE = {
  AUTH: process.env.TIP_AUTH_URL || '',
  DEVICE: process.env.TIP_GATEWAY_URL + "/device"
}
const TICKET_ROUTE: TICKET_ROUTE = {
  SELF: process.env.TICKET_BASEURL || '',
  TICKET: process.env.TICKET_BASEURL + "/tickets",
  CONTACT: process.env.TICKET_BASEURL + "/contacts",
  COMPANY: process.env.TICKET_BASEURL + "/companies",
  AGENT: process.env.TICKET_BASEURL + "/agents",
  SOLUTION: process.env.TICKET_BASEURL + "/solutions",
  ATTACHMENT: process.env.TICKET_BASEURL + "/attachments",
  //FIELDS: process.env.TICKET_BASEURL + "/ticket_",

  SEARCH_TICKET: process.env.TICKET_BASEURL + "/search/tickets",
  SEARCH_SOLUTION: process.env.TICKET_BASEURL + "/search/solutions"
}
const FRESHDESK_ROUTE: FRESHDESK_ROUTE = {
  SELF: process.env.FRESHDESK_URL || '',
  TICKET: process.env.FRESHDESK_URL + '/tickets',
  ATTACHMENT: process.env.FRESHDESK_URL + "/attachments"

}

const MQTT_ARTICLE_ID = 151000199255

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
  TICKET_ROUTE: TICKET_ROUTE,
  FRESHDESK_ROUTE: FRESHDESK_ROUTE,
  AUTH0: AUTH0,
  HIERARCHY: HIERARCHY,
  LEVEL_TYPE: LEVEL_TYPE,
  MAX_HIERARCHY_LEVEL: 4,
  SCOPE: SCOPE,
  MQTT_ARTICLE_ID: MQTT_ARTICLE_ID
}
