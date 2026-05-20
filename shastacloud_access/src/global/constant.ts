
const AUTH0: AUTH0 = {
    ORG_ID: 'http://shasta-cloud.net/orgId',
    PERMISSION: 'http://shasta-cloud.net/permissions',
    SESSION_EXPIRY: parseInt(process.env.SESSION_EXPIRY || '') || 10000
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

const SERVICETAG: SERVICETAG = {
    DB: 'replica-database',
    MASTER_DB: 'master-database',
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
    AUTH0: AUTH0,
    HIERARCHY: HIERARCHY,
    LEVEL_TYPE: LEVEL_TYPE,
    MAX_HIERARCHY_LEVEL: 4,
    SCOPE: SCOPE,
    SERVICETAG: SERVICETAG,
    STATE: STATE
}

export const commandMapping: any = {
    CLIENT_DISCONNECT: 'Client Disconnect',
}
