const AUTH0: AUTH0 = {
    ORG_ID: 'http://shasta-cloud.net/orgId',
    PERMISSION: 'http://shasta-cloud.net/permissions',
    SESSION_EXPIRY: parseInt(process.env.SESSION_EXPIRY || '') || 1800,
    HIERARCHY: "http://shasta-cloud.net/hierarchy",
    SUB_ORGS: "http://shasta-cloud.net/orgs"
}
const SWAGGER: SWAGGER = {
    API_KEY: process.env.SWAGGER_API_KEY || '',
    BASEPATH: process.env.SWAGGER_BASEPATH || ''
}
const SCOPE: SCOPE = {
    MANAGE: 4,
    DELETE: 3,
    UPDATE: 2,
    VIEW: 1,
    NONE: 0
}
const EMAIL: EMAIL = {
    INVITE_ORG: 'INVITE_ORG',
    INVITE_USER: 'INVITE_USER',
    UNSUBSCRIBE_USER: 'UNSUBSCRIBE_USER',
    SUBSCRIBE_USER: 'SUBSCRIBE_USER',
    BROADCAST: 'BROADCAST',
    UPGRADE_EMAIL: 'upgrade-email',
    FORGOT_PASSWORD: 'FORGOT_PASSWORD',
    NEW_INVITE_USER: 'NEW_INVITE_USER',
    QUOTE_MAIL: 'QUOTE_MAIL',
    ALARM_MAIL: 'ALARM_MAIL',
    FAILED_MAIL: 'FAILED_EMAIL',
    RATE_LIMIT_MAIL: 'RATE_LIMIT_EMAIL',
    RELEASE_EMAIL: 'RELEASE_EMAIL',
    PASSPHRASE_EMAIL: 'PASSPHRASE_EMAIL',
    PDF_REPORT: 'PDF_REPORT',
    NOTIFICATION_EMAIL: 'NOTIFICATION_EMAIL'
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
        ID: 4,
    }
}
let d = {
    CANCELED: 1,
    COMMERCIAL: 2,
    DISABLED: 3,
    FIRST_ORDER: 4,
    IN_ACTIVE: 5,
    LOST:6,
    ON_BOARDING:7,
    OPPORTUNITY: 8,
    QUOTE: 9,
}
const STATE: STATE = {

    ORG: {
        DISABLED: 1,
        LIVE: 2,
        ONBOARDING: 3,
        OPPORTUNITY: 4,
    },

    VENUE: {
        DEPLOYMENT: 1,
        DESIGN: 2,
        DISABLED: 3,
        LIVE: 4
    }

};
export const CONSTANT: any = {
    EMAIL: EMAIL,
    AUTH0: AUTH0,
    SWAGGER: SWAGGER,
    SCOPE: SCOPE,
    HIERARCHY: HIERARCHY,
    LEVEL_TYPE: LEVEL_TYPE,
    MAX_HIERARCHY_LEVEL: 5,
    STATE: STATE,
    API_KEY_LENGTH: 64,
    SHASTA_ORG_ID: parseInt(process.env.AUTH0_TENANT_SHASTA_ROOT_ORG_ID!)
}