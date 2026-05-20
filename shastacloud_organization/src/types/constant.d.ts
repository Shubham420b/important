export declare global {
    interface AUTH0{
        ORG_ID: string
        PERMISSION: string
        SESSION_EXPIRY: number
        HIERARCHY: string
        SUB_ORGS: string
    }
    interface SWAGGER{
        API_KEY: string
        BASEPATH: string
    }
    interface EMAIL{
        INVITE_ORG: string
        INVITE_USER: string
        UNSUBSCRIBE_USER: string
        SUBSCRIBE_USER: string
        BROADCAST: string
        UPGRADE_EMAIL: string
        FORGOT_PASSWORD: string
        NEW_INVITE_USER: string
        QUOTE_MAIL: string
        ALARM_MAIL: string
        FAILED_MAIL: string
        RATE_LIMIT_MAIL: string
        RELEASE_EMAIL: string
        PASSPHRASE_EMAIL: string
        PDF_REPORT: string
        NOTIFICATION_EMAIL: string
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
            ID: number
        }
        MSP: {
            TAG: string
            ID: number
        }
        BUSINESS: {
            TAG: string
            ID: number
        }
        VIRTUAL_WAREHOUSE: {
            TAG: string
            ID: number
        }
    }
    interface HIERARCHY{
        INVALID: number
        NEED_VALIDATION: number
        VALIDATED: number
    }
    interface STATE {
        ORG: {
            OPPORTUNITY: number;
            ONBOARDING: number;
            LIVE: number;
            DISABLED: number;
        };
        VENUE: {
            DEPLOYMENT: number,
            DESIGN: number,
            DISABLED: number,
            LIVE: number
        }
    }
    namespace CONSTANT{   
        const EMAIL: EMAIL,
        const AUTH0: AUTH0,
        const SWAGGER: SWAGGER
        const SCOPE: SCOPE
        const HIERARCHY: HIERARCHY
        const LEVEL_TYPE: LEVEL_TYPE
        const MAX_HIERARCHY_LEVEL: number
        const STATE: STATE
        const API_KEY_LENGTH: number
        const SHASTA_ORG_ID: number
    }
    
}