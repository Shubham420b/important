export declare global {
    interface AUTH0 {
        ORG_ID: string
        PERMISSION: string
        SESSION_EXPIRY: number
    }
    interface TIP_ROUTE {
        AUTH: string,
        ENTITY: string,
        VENUE: string,
        DEVICE: string,
        FILE: string
    }
    interface SCOPE{
        MANAGE: number
        DELETE: number
        UPDATE: number
        VIEW: number
        NONE: number
    }
    interface STATE {
        MSP: {
            DISABLED: number;
            LIVE: number;
            ONBOARDING: number;
            OPPORTUNITY: number;
        };
        BUSINESS: {
            DISABLED: number;
            LIVE: number;
            ONBOARDING: number;
            OPPORTUNITY: number;
        };
        VENUE: {
            DEPLOYMENT: number,
            DESIGN: number,
            DISABLED: number,
            LIVE: number
        }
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
    
    interface ALARM_ZONE{
        RED_ZONE: string,
        ORANGE_ZONE: string,
        YELLOW_ZONE: string,
        GREEN_ZONE: string
    }
    interface HIERARCHY{
        INVALID: number
        NEED_VALIDATION: number
        VALIDATED: number
    }
    interface SERVICETAG {
        DB: string;
        MASTER_DB: string;
    }
    interface WEBHOOK{
        RATE_LIMIT: number;
    }
    namespace CONSTANT {
        const TIP_ROUTE: TIP_ROUTE
        const AUTH0: AUTH0
        const SCOPE: SCOPE
        const HIERARCHY: HIERARCHY
        const LEVEL_TYPE: LEVEL_TYPE
        const MAX_HIERARCHY_LEVEL: number
        const SCOPE: number
        const SERVICETAG: SERVICETAG
        const WEBHOOK: WEBHOOK
        const ALARM_ZONE: ALARM_ZONE
        const STATE: STATE

    }

    interface speedDuplexBody {
        speed: number,
        duplex: string,
}
}
