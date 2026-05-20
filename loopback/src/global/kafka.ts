const TOPIC: TOPIC = {
    ORG_TOPIC: 'cloud_organization',
    VENUE_TOPIC: 'cloud_venue',
    INFRASTRUCTURE_TOPIC: 'cloud_infrastructure',
    SESSION: 'cloud_session',
    SEND_EVENT: 'cloud_websocket',
    CLOUD_EVENT_QUEUE_TOPIC: 'cloud_event_queue',
    WEBHOOK_TOPIC: 'cloud_webhook',
    WEBHOOK_MSP_TOPIC: '/cloud_webhook_\d+/',
    CGW_CNC: 'cnc',
    CGW_CNC_RES: 'cnc_res',
    CLOUD_COMMAND_HISTORY: 'command_history',
    EMAIL_TOPIC: 'cloud_email',
}

const CATEGORY: CATEGORY = {
    CREATE_ORG: 'create-org',
    UPDATE_ORG: 'update-org',
    DELETE_ORG: 'delete-org',
    HARD_DELETE_ORG: 'hard-delete-org',
    CREATE_ORG_TELEMETRY: 'create-org-telemetry',
    UPDATE_ORG_TELEMETRY: 'update-org-telemetry',
    DELETE_ORG_TELEMETRY: 'delete-org-telemetry',
    HARD_DELETE_ORG_TELEMETRY: 'hard-delete-org-telemetry',
    CREATE_VENUE: 'create-venue',
    UPDATE_VENUE: 'update-venue',
    DELETE_VENUE: 'delete-venue',
    HARD_DELETE_VENUE: 'hard-delete-venue',
    CREATE_VENUE_TELEMETRY: 'create-venue-telemetry',
    UPDATE_VENUE_TELEMETRY: 'update-venue-telemetry',
    DELETE_VENUE_TELEMETRY: 'delete-venue-telemetry',
    HARD_DELETE_VENUE_TELEMETRY: 'hard-delete-venue-telemetry',

    CREATE_INFRASTRUCTURE: 'create-infrastructure',
    UPDATE_INFRASTRUCTURE: 'update-infrastructure',
    DELETE_INFRASTRUCTURE: 'delete-infrastructure',
    CREATE_INFRASTRUCTURE_TELEMETRY: 'create-infrastructure-telemetry',
    UPDATE_INFRASTRUCTURE_TELEMETRY: 'update-infrastructure-telemetry',
    DELETE_INFRASTRUCTURE_TELEMETRY: 'delete-infrastructure-telemetry',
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
    PDF_REPORT: 'pdf_report',

}
export const KAFKA: any = {
    TOPIC: TOPIC,
    CATEGORY: CATEGORY,
}
