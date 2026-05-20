export declare global {
    interface TOPIC {
        ORG_TOPIC: string
        VENUE_TOPIC: string
        INFRASTRUCTURE_TOPIC: string
        NETWORK_TOPIC: string
        INFRA_TYPE_REFRESH_TOPIC: string,
        SESSION: string
        SEND_EVENT: string
        INFRA_COUNT_TOPIC: string
        INFRA_STATUS_TOPIC: string
        CLOUD_EVENT_QUEUE_TOPIC: string
        CONNECTION: string
        CGW_CNC: string,
        CGW_CNC_RES: string,
        CLOUD_COMMAND_HISTORY: string
        CLOUD_JOB: string
        MPSK_REQ: string
        MPSK_RES: string
    }
    interface CATEGORY {
        CREATE_ORG: string
        UPDATE_ORG: string
        DELETE_ORG: string
        HARD_DELETE_ORG: string
        CREATE_ORG_INFRA: string
        UPDATE_ORG_INFRA: string
        DELETE_ORG_INFRA: string
        HARD_DELETE_ORG_INFRA: string

        CREATE_VENUE: string
        UPDATE_VENUE: string
        DELETE_VENUE: string
        HARD_DELETE_VENUE: string
        CREATE_VENUE_INFRA: string
        UPDATE_VENUE_INFRA: string
        DELETE_VENUE_INFRA: string
        HARD_DELETE_VENUE_INFRA: string
        POST_DUPLICATE_VENUE_ACTION: string
        REMOVE_SESSION: string
        ADD_SESSION: string
        ADD_ON_SESSION: string
        DEL_ON_SESSION: string
        DEL_ON_ORG_SESSION: string

        ATTACH_VENUE_SESSION: string
        DETACH_VENUE_SESSION: string
        DEL_ON_VENUE_SESSION: string

        CREATE_INFRASTRUCTURE: string
        UPDATE_INFRASTRUCTURE: string
        DELETE_INFRASTRUCTURE: string

        DELETE_NETWORK: string
        UPDATE_NETWORK: string
        REFRESH_INFRATYPE: string

        CREATE_INFRATYPE: string
        UPDATE_INFRATYPE: string
        DELETE_INFRATYPE: string

        SEND_EVENT: string
        UPDATE_OLS: string
        UPDATE_STATUS_INFRASTRUCTURE: string
        EVENT_QUEUE: string;
        INFRA_COUNT: string
        ALARM_NOTIFICATION: string
        DEVICE_BOOT_UP: string
        COMMAND_HISTORY: string
        UPDATE_COMMAND_HISTORY: string
        COMMAND_HISTORY_UPDATE: string

        PROFILE_CHANGE: string;
        CONFIG_PUSH_INFRASTRUCTURE: string;
        CONFIG_STATUS_UPDATE: string;
        INFRA_CONFIG_STATUS: string;

        ALERT: string
        ALERT_ACK: string

        CLOUD_JOB_UPDATE: string
    }

    namespace KAFKA {
        const TOPIC: TOPIC
        const CATEGORY: CATEGORY
    }
    interface KafkaMessage {
        id: string
        message: {
            category: string
            data: any
        },
        timestamp?: number,
        m_id?: string
    }
}
