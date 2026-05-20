
const AUTH0: AUTH0 = {
    ORG_ID: 'http://shasta-cloud.net/orgId',
    PERMISSION: 'http://shasta-cloud.net/permissions',
    SESSION_EXPIRY: parseInt(process.env.SESSION_EXPIRY || '') || 10000
}
const TIP_ROUTE: TIP_ROUTE = {
    AUTH: process.env.TIP_AUTH_URL || '',
    ENTITY: process.env.TIP_PROV_URL + '/entity',
    VENUE: process.env.TIP_PROV_URL + '/venue',
    DEVICE: process.env.TIP_GATEWAY_URL + "/device",
    FILE: process.env.TIP_GATEWAY_URL + "/file"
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
        ID: 1,
    },
    MSP: {
        TAG: 'MSP',
        ID: 2,
    },
    BUSINESS: {
        TAG: 'Business',
        ID: 3,
    },
    VIRTUAL_WAREHOUSE:{
        TAG: 'Virtual Warehouse',
        ID: 4
    }
}

const  ALARM_ZONE: ALARM_ZONE = {
    RED_ZONE: 'RED_ZONE',
    ORANGE_ZONE: 'ORANGE_ZONE',
    YELLOW_ZONE: 'YELLOW_ZONE',
    GREEN_ZONE: 'GREEN_ZONE'
}
const SERVICETAG: SERVICETAG = {
    DB: 'replica-database',
    MASTER_DB: 'master-database',
}
const WEBHOOK: WEBHOOK = {
    RATE_LIMIT: 15000
}
const STATE: STATE = {

    MSP: {
        DISABLED : 1,
        LIVE : 2,
        ONBOARDING : 3,
        OPPORTUNITY : 4
    },

    BUSINESS: {
        DISABLED : 1,
        LIVE : 2,
        ONBOARDING : 3,
        OPPORTUNITY : 4
    },

    VENUE: {
        DEPLOYMENT: 1,
        DESIGN: 2,
        DISABLED: 3,
        LIVE: 4
    }

};
export const CONSTANT: any = {
    TIP_ROUTE: TIP_ROUTE,
    AUTH0: AUTH0,
    HIERARCHY: HIERARCHY,
    LEVEL_TYPE: LEVEL_TYPE,
    MAX_HIERARCHY_LEVEL: 4,
    SCOPE: SCOPE,
    SERVICETAG: SERVICETAG,
    WEBHOOK: WEBHOOK,
    ALARM_ZONE: ALARM_ZONE,
    STATE: STATE

}

export const venueStateMapping: any = {
    'Deployment' : 1,
    'Design' : 2,
    'Disabled' : 3,
    'Live' : 4
}

export const severityMapping : any = {
    1: "Minor",
    2: "Major",
    3: "Critical"
}

export interface event {
    "system": {},
    "payload": {
      "payload": {},
      "serial": any,
      "infra_id"?: any,
      "timestamp": number,
      "type": number,
      "venue_id": number, 
      "description": string
    }
}

export const restrictURLs: string[] = [
    'dev.shastacloud.com',
    'api-dev.shastacloud.com',
    'dev-orgservice.shastacloud.com',
    'dev-infraservice.shastacloud.com',
    'dev-digitalservice.shastacloud.com',
    'dev-billingservice.shastacloud.com',
    'dev-swupgrade.shastacloud.com',
    'dev-networkservice.shastacloud.com',
    'dev-telemetryservice.shastacloud.com',
    'dev-wreservice.shastacloud.com',

    'test.shastacloud.com',
    'api-test.shastacloud.com',
    'test-orgservice.shastacloud.com',
    'test-infraservice.shastacloud.com',
    'test-digitalservice.shastacloud.com',
    'test-billingservice.shastacloud.com',
    'test-swservice.shastacloud.com',
    'test-networkservice.shastacloud.com',
    'test-telemetryservice.shastacloud.com',
    'test-wreservice.shastacloud.com',

    'stg.shastacloud.com',
    'api-stg.shastacloud.com',
    'stg-orgservice.shastacloud.com',
    'stg-infraservice.shastacloud.com',
    'stg-digitalservice.shastacloud.com',
    'stg-billingservice.shastacloud.com',
    'stg-swservice.shastacloud.com',
    'stg-networkservice.shastacloud.com',
    'stg-telemetryservice.shastacloud.com',
    'stg-wreservice.shastacloud.com',

    'web.shasta.cloud',
    'api.shasta.cloud',
    'orgservice.shasta.cloud',
    'infraservice.shasta.cloud',
    'digitalservice.shasta.cloud',
    'billingservice.shasta.cloud',
    'swservice.shasta.cloud',
    'networkservice.shasta.cloud',
    'telemetryservice.shasta.cloud',
    'wreservice.shasta.cloud',

    'web.test01.apps.shastacloud.com',
    'apis.test01.apps.shastacloud.com',
    'organization-service.test01.apps.shastacloud.com',
    'infra-service.test01.apps.shastacloud.com',
    'digitalbusiness-service.test01.apps.shastacloud.com',
    'billing-service.test01.apps.shastacloud.com',
    'sw-service.test01.apps.shastacloud.com',
    'network-service.test01.apps.shastacloud.com',
    'telemetry-service.test01.apps.shastacloud.com',
    'wre-service.test01.apps.shastacloud.com',


    'web.dev01.apps.shastacloud.com',
    'apis.dev01.apps.shastacloud.com',
    'organization-service.dev01.apps.shastacloud.com',
    'infra-service.dev01.apps.shastacloud.com',
    'digitalbusiness-service.dev01.apps.shastacloud.com',
    'billing-service.dev01.apps.shastacloud.com',
    'sw-service.dev01.apps.shastacloud.com',
    'network-service.dev01.apps.shastacloud.com',
    'telemetry-service.dev01.apps.shastacloud.com',
    'wre-service.dev01.apps.shastacloud.com'

]
