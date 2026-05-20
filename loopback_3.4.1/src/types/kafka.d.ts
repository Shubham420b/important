export declare global {
    interface TOPIC {

        ORG_TOPIC: string
        VENUE_TOPIC: string
        INFRASTRUCTURE_TOPIC: string
        SESSION: string
        SEND_EVENT: string
        CLOUD_EVENT_QUEUE_TOPIC: string
        WEBHOOK_TOPIC: string
        WEBHOOK_MSP_TOPIC: string
        CGW_CNC: string
        CGW_CNC_RES: string
        CLOUD_COMMAND_HISTORY: string
        EMAIL_TOPIC: string
    }
    interface CATEGORY {
        CREATE_ORG: string
        UPDATE_ORG: string
        DELETE_ORG: string
        HARD_DELETE_ORG: string
        CREATE_ORG_TELEMETRY: string
        UPDATE_ORG_TELEMETRY: string
        DELETE_ORG_TELEMETRY: string
        HARD_DELETE_ORG_TELEMETRY: string


        CREATE_VENUE: string
        UPDATE_VENUE: string
        DELETE_VENUE: string
        HARD_DELETE_VENUE: string
        CREATE_VENUE_TELEMETRY: string
        UPDATE_VENUE_TELEMETRY: string
        DELETE_VENUE_TELEMETRY: string
        HARD_DELETE_VENUE_TELEMETRY: string

        CREATE_INFRASTRUCTURE: string
        UPDATE_INFRASTRUCTURE: string
        DELETE_INFRASTRUCTURE: string
        CREATE_INFRASTRUCTURE_TELEMETRY: string
        UPDATE_INFRASTRUCTURE_TELEMETRY: string
        DELETE_INFRASTRUCTURE_TELEMETRY: string
        RESET_PLACED_FLAG: string
        PROFILE_CHANGE: string
        CONFIG_STATUS_UPDATE: string

        CREATE_INFRATYPE: string,
        UPDATE_INFRATYPE: string,
        DELETE_INFRATYPE: string,

        SEND_EVENT: string
        REMOVE_SESSION: string
        ADD_SESSION: string
        ADD_ON_SESSION: string
        DEL_ON_SESSION: string
        UE_DEBUG: string
        EVENT_QUEUE: string

        ATTACH_VENUE_SESSION: string
        DETACH_VENUE_SESSION: string
        DEL_ON_VENUE_SESSION: string
        DEL_ON_ORG_SESSION: string

        SEND_WEBHOOK: string
        WEBHOOK_ORG_SESSION: string

        COMMAND_HISTORY: string
        PDF_REPORT: string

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