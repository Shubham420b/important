const TOPIC: TOPIC = {
    ORG_TOPIC: 'cloud_organization',
    VENUE_TOPIC: 'cloud_venue',
    INFRASTRUCTURE_TOPIC: 'cloud_infrastructure',
    NETWORK_TOPIC: 'cloud_network',
    INFRA_TYPE_REFRESH_TOPIC: 'cloud_infratype_refresh',
    SESSION: 'cloud_session',
    SEND_EVENT: 'cloud_websocket',
    CLOUD_EVENT_QUEUE_TOPIC: 'cloud_event_queue',
    WEBHOOK_TOPIC: 'cloud_webhook',
    WEBHOOK_MSP_TOPIC: '/cloud_webhook_\d+/',
    CGW_CNC: 'cnc',
    CGW_CNC_RES: 'cnc_res',
    CLOUD_COMMAND_HISTORY: 'command_history',
    EMAIL_TOPIC: 'cloud_email',
    MPSK_REQ: 'mpsk_requests',
    MPSK_RES: 'mpsk_responses',
}

const CATEGORY: CATEGORY = {
    CREATE_ORG: 'create-org',
    UPDATE_ORG: 'update-org',
    DELETE_ORG: 'delete-org',
    HARD_DELETE_ORG: 'hard-delete-org',
    CREATE_VENUE: 'create-venue',
    UPDATE_VENUE: 'update-venue',
    DELETE_VENUE: 'delete-venue',

    UPDATE_NETWORK: 'update-network',
    DELETE_NETWORK: 'delete-network',
    
    CREATE_INFRASTRUCTURE: 'create-infrastructure',
    UPDATE_INFRASTRUCTURE: 'update-infrastructure',
    DELETE_INFRASTRUCTURE: 'delete-infrastructure',
    REFRESH_INFRATYPE: 'refresh-infratype',
    RESET_PLACED_FLAG: 'reset-placed-flag',
    PROFILE_CHANGE: 'profile-change',
    SEND_EVENT: 'cloud_websocket',
    REMOVE_SESSION: 'remove-session',
    ADD_SESSION: 'add-session',
    ADD_ON_SESSION: 'add-on-session',
    DEL_ON_SESSION: 'del-on-session',
    UE_DEBUG: 'ue-debug',
    EVENT_QUEUE: 'event_queue',

    CREATE_INFRATYPE : 'create-infratype',
    UPDATE_INFRATYPE : 'update-infratype',
    DELETE_INFRATYPE : 'delete-infratype',

    ATTACH_VENUE_SESSION: 'attach-venue-session',
    DETACH_VENUE_SESSION: 'detach-venue-session',
    DEL_ON_VENUE_SESSION: 'del-on-venue-session',
    DEL_ON_ORG_SESSION: 'del-on-org-session',

    SEND_WEBHOOK: 'send-webhook',
    WEBHOOK_ORG_SESSION: 'webhook-org-session',

    COMMAND_HISTORY: 'command-history',
    UPDATE_COMMAND_HISTORY: 'update-command-history',
    PASSPHRASE_EMAIL: 'PASSPHRASE_EMAIL',

}
export const KAFKA: any = {
    TOPIC: TOPIC,
    CATEGORY: CATEGORY,
}
