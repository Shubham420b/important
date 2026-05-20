export declare global {
  interface TOPIC {
    ORG_TOPIC: string,
    IDENTITY_TOPIC: string,
    SESSION: string,
    SEND_EVENT: string,
    CLOUD_EVENT_QUEUE_TOPIC: string,
    INFRASTRUCTURE_TOPIC: string,
    VENUE_TOPIC: string,
    CGW_CNC: string,
    CGW_CNC_RES: string,
    CLOUD_COMMAND_HISTORY: string
  }
  interface CATEGORY {
    CREATE_ORG: string,
    UPDATE_ORG: string,
    DELETE_ORG: string,

    REMOVE_SESSION: string,
    ADD_SESSION: string,
    ADD_ON_SESSION: string,
    DEL_ON_SESSION: string,

    ATTACH_VENUE_SESSION: string,
    DETACH_VENUE_SESSION: string,
    DEL_ON_VENUE_SESSION: string,
    DEL_ON_ORG_SESSION: string,

    CREATE_IDENTITY: string,
    UPDATE_IDENTITY: string,
    DELETE_IDENTITY: string,
    ADD_ON_IDENTITY: string,
    DEL_ON_IDENTITY: string,

    SUPPORT_REPLY: string,
    ALERT: string,
    ALERT_ACK: string,
    UPDATE_INFRASTRUCTURE: string,
    HARD_DELETE_ORG: string,

    CREATE_VENUE: string,
    UPDATE_VENUE: string,
    DELETE_VENUE: string,
    HARD_DELETE_VENUE: string,

    COMMAND_HISTORY: string,
    UPDATE_COMMAND_HISTORY: string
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
