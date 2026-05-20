export declare global {
    interface TOPIC{

        ORG_TOPIC: string
        VENUE_TOPIC: string
        INFRASTRUCTURE_TOPIC: string
        NETWORK_TOPIC: string
        INFRA_TYPE_REFRESH_TOPIC: string,
        SESSION: string
        SEND_EVENT: string
        CLOUD_EVENT_QUEUE_TOPIC: string
        WEBHOOK_TOPIC: string
        WEBHOOK_MSP_TOPIC: string
        CGW_CNC: string
        CGW_CNC_RES: string
        CLOUD_COMMAND_HISTORY: string
        EMAIL_TOPIC: string
        MPSK_REQ: string
        MPSK_RES: string
    }
    interface CATEGORY{
        CREATE_ORG: string
        UPDATE_ORG: string
        DELETE_ORG: string
        HARD_DELETE_ORG: string

        
        CREATE_VENUE: string
        UPDATE_VENUE: string
        DELETE_VENUE: string

        UPDATE_NETWORK: string
        DELETE_NETWORK: string

        CREATE_INFRASTRUCTURE : string
        UPDATE_INFRASTRUCTURE : string
        DELETE_INFRASTRUCTURE: string
        RESET_PLACED_FLAG: string
        PROFILE_CHANGE: string
        REFRESH_INFRATYPE: string

        CREATE_INFRATYPE:string,
        UPDATE_INFRATYPE: string,
        DELETE_INFRATYPE:string,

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
        UPDATE_COMMAND_HISTORY: string
        PASSPHRASE_EMAIL: string
        
    }
    namespace KAFKA{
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