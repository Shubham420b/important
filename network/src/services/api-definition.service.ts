
export interface APIDef {
  code: number,
  tag: string,
  name: string,
  method: string,
  action?: string,
  url: string,
  regex: any | RegExp,
  description: string
}

export const apiDefList: APIDef[] = [
  //ap profile
  {
    code: 401,
    tag: "Configuration",
    name: "CREATE_AP_PROFILE",
    method: "POST",
    action: 'CONFIGURATION',
    url: "/approfile",
    regex: /^\/approfile[^\/]*$/,
    description: "Create AP Profile"
  },
  {
    code: 402,
    tag: "Configuration",
    name: "UPDATE_AP_PROFILE",
    method: "PUT",
    action: 'CONFIGURATION',
    url: "/approfile/{id}",
    regex: /^\/approfile\/([0-9]+)[^\/]*$/,
    description: "Update AP Profile"
  },
  {
    code: 403,
    tag: "Configuration",
    name: "UPDATE_AP_PROFILE_INFRA",
    method: "PUT",
    action: 'CONFIGURATION',
    url: "/approfile/infrastructure/{id}",
    regex: /^\/approfile\/infrastructure\/([0-9]+)[^\/]*$/,
    description: "Update Infrastructure"
  },
  {
    code: 404,
    tag: "Configuration",
    name: "DELETE_AP_PROFILE",
    method: "DELETE",
    action: 'CONFIGURATION',
    url: "/approfile/{id}",
    regex: /^\/approfile\/([0-9]+)[^\/]*$/,
    description: "Delete AP Profile"
  },

  //rfprofile
  {
    code: 410,
    tag: "Configuration",
    name: "CREATE_RF_PROFILE",
    method: "POST",
    action: 'CONFIGURATION',
    url: "/rfprofile",
    regex: /^\/rfprofile[^\/]*$/,
    description: "Create RF Profile"
  },
  {
    code: 411,
    tag: "Configuration",
    name: "UPDATE_RF_PROFILE",
    method: "PUT",
    action: 'CONFIGURATION',
    url: "/rfprofile/{id}",
    regex: /^\/rfprofile\/([0-9]+)[^\/]*$/,
    description: "Update RF Profile"
  },
  {
    code: 412,
    tag: "Configuration",
    name: "DELETE_RF_PROFILE",
    method: "DELETE",
    action: 'CONFIGURATION',
    url: "/rfprofile/{id}",
    regex: /^\/rfprofile\/([0-9]+)[^\/]*$/,
    description: "Delete RF Profile"
  },

  //network
  {
    code: 420,
    tag: "Configuration",
    name: "CREATE_NETWORK",
    method: "POST",
    action: 'CONFIGURATION',
    url: "/network",
    regex: /^\/network[^\/]*$/,
    description: "Create Network"
  },
  {
    code: 421,
    tag: "Configuration",
    name: "UPDATE_NETWORK",
    method: "PUT",
    action: 'CONFIGURATION',
    url: "/network/{id}",
    regex: /^\/network\/([0-9]+)[^\/]*$/,
    description: "Update Network"
  },
  {
    code: 422,
    tag: "Configuration",
    name: "DELETE_NETWORK",
    method: "DELETE",
    action: 'CONFIGURATION',
    url: "/network/{id}",
    regex: /^\/network\/([0-9]+)[^\/]*$/,
    description: "Delete Network"
  },
  {
    code: 423,
    tag: "Configuration",
    name: "ATTACH_NETWORK_VENUE",
    method: "POST",
    action: 'CONFIGURATION',
    url: "/network/{id}/venue/{venueId}",
    regex: /^\/network\/([0-9]+)\/venue\/([0-9]+)[^\/]*$/,
    description: "Attach Network"
  },
  {
    code: 424,
    tag: "Configuration",
    name: "DETACH_NETWORK_VENUE",
    method: "DELETE",
    action: 'CONFIGURATION',
    url: "/network/{id}/venue/{venueId}",
    regex: /^\/network\/([0-9]+)\/venue\/([0-9]+)[^\/]*$/,
    description: "Detach Network"
  },


  //configaudit
  {
    code: 430,
    tag: "Configuration",
    name: "CONFIG_AUDIT",
    method: "POST",
    action: 'CONFIGURATION',
    url: "/configaudit",
    regex: /^\/configaudit[^\/]*$/,
    description: "Config audit"
  },
  //networkDiscrepancies
  {
    code: 431,
    tag: "Configuration",
    name: "NETWORK_DISCREPANCIES",
    method: "POST",
    action: 'CONFIGURATION',
    url: "/networkDiscrepancies",
    regex: /^\/networkDiscrepancies[^\/]*$/,
    description: "Network service discrepancies"
  },
  //failed retry
  {
    code: 432,
    tag: "Configuration",
    name: "FAILED_SMART_RETRY_OPERATION",
    method: "POST",
    action: 'CONFIGURATION',
    url: "/failedoperation/retry",
    regex: /^\/failedoperation\/retry[^\/]*$/,
    description: "Smart Retry"
  },
  ///switchconfig/{id}
  {
    code: 440,
    tag: "Configuration",
    name: "UPDATE_SWITCH_CONFIGURATION",
    method: "PUT",
    action: 'CONFIGURATION',
    url: "/switchconfig/{id}",
    regex: /^\/switchconfig\/([0-9]+)[^\/]*$/,
    description: "Update Switch"
  },
  ///

]

export const apiDefListKafka: APIDef[] = [
  {
    code: 301,
    tag: "Configuration",
    name: "CREATE_INFRASTRUCTURE",
    method: "POST",
    action: 'CONFIGURATION',
    url: "/infrastructure",
    regex: /^\/infrastructure[^\/]*$/,
    description: "Create Infrastructure"
  },
  {
    code: 302,
    tag: "Configuration",
    name: "UPDATE_INFRASTRUCTURE",
    method: "PUT",
    action: 'CONFIGURATION',
    url: "/infrastructure/{id}",
    regex: /^\/infrastructure\/([0-9]+)[^\/]*$/,
    description: "Update Infrastructure"
  },
  {
    code: 204,
    tag: "Configuration",
    name: "DELETE_VENUE",
    action: 'CONFIGURATION',
    method: "DELETE",
    url: "/venue/{id}",
    regex: /^\/venue\/([0-9]+)[^\/]*$/,
    description: "Delete Venue"
  }
]
export function buildActionPayloadKafka(url: string, method: string) {
  try {
    let payload: any = {}
    method = method.toUpperCase()
    const result = apiDefListKafka.filter((it: APIDef) => method == it.method && url == it.url)
    if (!result.length) {
      return undefined
    }
    payload['code'] = result[0]?.code
    payload['tag'] = result[0]?.tag
    payload['name'] = result[0]?.name
    payload['description'] = result[0]?.description
    payload['action'] = result[0]?.action

    return payload

  } catch (e) {
    return undefined
  }
}
export function buildActionPayload(url: any, method: any) {
  try {
    let payload: any = {}
    method = method.toUpperCase()
    const result = apiDefList.filter((it: APIDef) => method == it.method && it.regex.test(url))
    if (!result.length) {
      return undefined
    }
    payload['action'] = result[0]
    payload['logId'] = `${payload?.action?.code}-${new Date().getTime()}`
    payload['tag'] = payload?.action?.tag || undefined
    return payload

  } catch (e) {
    return undefined
  }
}

 // let a = [
 //   "CRETAE_ORGANIZATION",
 //   "UPDATE_ORGANIZATION",
 //   "DELETE_ORGANIZATION",

 //   "CREATE_IDENTITY",
 //   "UPDATE_IDENTITY",
 //   "DELETE_IDENTITY",
 //   "CONTROL_IDENTITY",
 //   ""
 // ]

 // let action = [
 //     "ORGANIZATION",
 //     "IDENTITY",
 //     "INVITE",
 //     "CONFIGURATION",
 //     "FIRMWARE",
 //     "INFRASTRUCTURE",
 //     "VENUE"
 // ]

