const TOPIC: TOPIC = {
    ORG_TOPIC: 'cloud_organization',
    VENUE_TOPIC: 'cloud_venue',
    INFRASTRUCTURE_TOPIC: 'cloud_infrastructure',
    NETWORK_TOPIC: 'cloud_network',
    INFRA_TYPE_REFRESH_TOPIC: 'cloud_infratype_refresh',
    SESSION: 'cloud_session',
    SEND_EVENT: 'cloud_websocket',
    INFRA_COUNT_TOPIC: 'cloud_infrastructure_count',
    INFRA_STATUS_TOPIC: 'cloud_infrastructure_status',
    CLOUD_EVENT_QUEUE_TOPIC: 'cloud_event_queue',
    CONNECTION:'connection',
    CGW_CNC: 'cnc',
    CGW_CNC_RES: 'cnc_res',
    CLOUD_COMMAND_HISTORY: 'command_history',
    CLOUD_JOB: 'cloud_job',
    MPSK_REQ: 'mpsk_requests',
    MPSK_RES: 'mpsk_responses',
}

const CATEGORY: CATEGORY = {
    CREATE_ORG: 'create-org',
    UPDATE_ORG: 'update-org',
    DELETE_ORG: 'delete-org',
    HARD_DELETE_ORG: 'hard-delete-org',
    CREATE_ORG_INFRA: 'create-org-infra',
    UPDATE_ORG_INFRA: 'update-org-infra',
    DELETE_ORG_INFRA: 'delete-org-infra',
    HARD_DELETE_ORG_INFRA: 'hard-delete-org-infra',

    CREATE_VENUE: 'create-venue',
    UPDATE_VENUE: 'update-venue',
    DELETE_VENUE: 'delete-venue',
    HARD_DELETE_VENUE: 'hard-delete-venue',
    CREATE_VENUE_INFRA: 'create-venue-infra',
    UPDATE_VENUE_INFRA: 'update-venue-infra',
    DELETE_VENUE_INFRA: 'delete-venue-infra',
    HARD_DELETE_VENUE_INFRA: 'hard-delete-venue-infra',

    POST_DUPLICATE_VENUE_ACTION: 'post-duplicate-venue-action',
    REMOVE_SESSION: 'remove-session',
    ADD_SESSION: 'add-session',
    ADD_ON_SESSION: 'add-on-session',
    DEL_ON_SESSION: 'del-on-session',
    DEL_ON_ORG_SESSION: 'del-on-org-session',

    ATTACH_VENUE_SESSION: 'attach-venue-session',
    DETACH_VENUE_SESSION: 'detach-venue-session',
    DEL_ON_VENUE_SESSION: 'del-on-venue-session',

    SEND_EVENT: 'cloud_websocket',
    CREATE_INFRASTRUCTURE: 'create-infrastructure',
    UPDATE_INFRASTRUCTURE: 'update-infrastructure',
    DELETE_INFRASTRUCTURE: 'delete-infrastructure',
    CONFIG_PUSH_INFRASTRUCTURE: 'config-push-infrastructure',

    UPDATE_NETWORK: 'update-network',
    DELETE_NETWORK: 'delete-network',

    REFRESH_INFRATYPE: 'refresh-infratype',

    CREATE_INFRATYPE: 'create-infratype',
    UPDATE_INFRATYPE: 'update-infratype',
    DELETE_INFRATYPE: 'delete-infratype',

    UPDATE_OLS: 'update-org-ols',
    UPDATE_STATUS_INFRASTRUCTURE: 'status-infrastructure',
    EVENT_QUEUE: 'event_queue',
    INFRA_COUNT: 'infra-count',
    ALARM_NOTIFICATION: 'ALARM_NOTIFICATION',
    DEVICE_BOOT_UP: 'device-boot-up',
    COMMAND_HISTORY: 'command-history',
    UPDATE_COMMAND_HISTORY: 'update-command-history',
    COMMAND_HISTORY_UPDATE: 'COMMAND_HISTORY_UPDATE',

    ALERT: 'alert',
    ALERT_ACK: 'alert_ack',

    PROFILE_CHANGE: 'profile-change',
    CONFIG_STATUS_UPDATE: 'config-status-update',
    INFRA_CONFIG_STATUS: 'INFRA_CONFIG_STATUS',

    CLOUD_JOB_UPDATE: 'cloud_job_update',
}
export const KAFKA: any = {
    TOPIC: TOPIC,
    CATEGORY: CATEGORY
}
