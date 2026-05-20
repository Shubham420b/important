export declare global {
    interface TOPIC{
        ORG_TOPIC: string
        VENUE_TOPIC: string
        INFRASTRUCTURE_TOPIC: string
        IDENTITY_TOPIC: string
        SESSION: string
        CLOUD_WEB_SOCKET: string
        MARKET_PLACE_TOPIC: string
        INFRA_STATUS_TOPIC: string
        CLOUD_EVENT_QUEUE_TOPIC: string
        INFRA_TYPE_REFRESH_TOPIC: string
        EMAIL_TOPIC: string
        CLOUD_SDK_AP_EVENT: string
        CLOUD_SDK_CONNECTION: string
        CLOUD_SDK_STATE: string
        CLOUD_UE_EVENT_QUEUE_TOPIC: string
        CLOUD_SDK_SERVICE_EVENT: string
        CGW_CNC: string,
        CGW_CNC_RES: string,
        CLOUD_FIREBASE: string,
        CLOUD_WEBHOOK: string,
        CLOUD_COMMAND_HISTORY: string
        CLOUD_JOB: string
    }

    interface CATEGORY{
        CREATE_ORG: string
        UPDATE_ORG: string
        DELETE_ORG: string
        HARD_DELETE_ORG: string
        
        UPDATE_OLS: string
        CREATE_IDENTITY: string
        UPDATE_IDENTITY: string
        DELETE_IDENTITY: string

        ADD_ON_IDENTITY: string
        DEL_ON_IDENTITY: string
        
        UPGRADE_STATUS : string
        UPGRADE_EMAIL : string
        RELEASE_EMAIL: string
        CLOUD_WEB_SOCKET: string

        REMOVE_SESSION: string
        ADD_SESSION: string
        ADD_ON_SESSION: string
        DEL_ON_SESSION: string
        
        ATTACH_VENUE_SESSION: string
        DETACH_VENUE_SESSION: string
        DEL_ON_VENUE_SESSION: string
        DEL_ON_ORG_SESSION: string
        
        UPDATE_MARKET_PLACE: string
        FIRMWARE_UPGRADE: string
        SUPPORT_REPLY : string
        UPDATE_STATUS_INFRASTRUCTURE: string
        QUOTE_EMAIL: string
        ALARM_NOTIFICATION: string
        DEVICE_BOOT_UP: string

        ALARM_MAIL: string,

        CREATE_VENUE: string
        DUPLICATE_VENUE: string
        UPDATE_VENUE: string
        DELETE_VENUE: string
        INFRA_COUNT: string
        UE_DEBUG: string

        TIMESCALE_DB_EMAIL: string

        RATE_LIMIT_EMAIL: string
        FAILED_EMAIL: string
        UE_REALTIME_EVENT: string
        SWITCH_EVENT: string
        INFRASTRUCTURE_EVENT: string
        MAINTENANCE_MODE: string
        PASSPHRASE_EMAIL: string
        PDF_REPORT: string
        HARD_DELETE_VENUE: string
        CLOUD_JOB_UPDATE: string
    }
    namespace KAFKA{
        const TOPIC: TOPIC
        const CATEGORY: CATEGORY
    }

    
}