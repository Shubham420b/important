export declare global {
  interface TOPIC {
    ORG_TOPIC: string;
    VENUE_TOPIC: string;
    INFRASTRUCTURE_TOPIC: string;
    INFRA_TYPE_REFRESH_TOPIC: string;
    SESSION: string;
    CLOUD_EVENT_QUEUE_TOPIC: string;
    INFRA_STATUS_TOPIC: string;
    DISCONNECTION: string,
    CGW_CNC: string,
    CGW_CNC_RES: string,
    CLOUD_COMMAND_HISTORY: string
  }
  interface CATEGORY {
    CREATE_ORG: string;
    UPDATE_ORG: string;
    DELETE_ORG: string;
    HARD_DELETE_ORG: string;
    DEL_ON_ORG_SESSION: string;

    CREATE_VENUE: string;
    UPDATE_VENUE: string;
    DELETE_VENUE: string;

    REMOVE_SESSION: string
    ADD_SESSION: string
    ADD_ON_SESSION: string
    DEL_ON_SESSION: string

    ATTACH_VENUE_SESSION: string
    DETACH_VENUE_SESSION: string
    DEL_ON_VENUE_SESSION: string

    CREATE_INFRASTRUCTURE: string;
    UPDATE_INFRASTRUCTURE: string;
    DELETE_INFRASTRUCTURE: string;
    PROFILE_CHANGE: string;
    CONFIG_PUSH_INFRASTRUCTURE: string;

    CREATE_INFRATYPE:string
    UPDATE_INFRATYPE:string
    DELETE_INFRATYPE:string
    REFRESH_INFRATYPE: string,

    EVENT_QUEUE: string;
    UPDATE_OLS: string
    UPDATE_STATUS_INFRASTRUCTURE: string
    ALERT: string
    ALERT_ACK: string

    COMMAND_HISTORY: string
    UPDATE_COMMAND_HISTORY: string
  }
  namespace KAFKA {
    const TOPIC: TOPIC;
    const CATEGORY: CATEGORY;
  }
  interface KafkaMessage {
    id: string;
    message: {
      category: string;
      data: any;
    },
    timestamp?: number,
    m_id?: string
  }
}
