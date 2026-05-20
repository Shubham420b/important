
const TOPIC: TOPIC = {
    // Cloud topics
    ORG_TOPIC: 'cloud_organization',
    VENUE_TOPIC: 'cloud_venue',
    INFRASTRUCTURE_TOPIC: 'cloud_infrastructure',
    IDENTITY_TOPIC: 'cloud_identity',
    SESSION: 'cloud_session',
    CLOUD_WEB_SOCKET: 'cloud_websocket',
    MARKET_PLACE_TOPIC: 'cloud_marketplace',
    INFRA_STATUS_TOPIC: 'cloud_infrastructure_status',
    INFRA_TYPE_REFRESH_TOPIC: 'cloud_infra_type_refresh',
    CLOUD_EVENT_QUEUE_TOPIC: 'cloud_event_queue',
    EMAIL_TOPIC: 'cloud_email',
    CLOUD_UE_EVENT_QUEUE_TOPIC: 'cloud_ue_event_queue',
    CLOUD_WEBHOOK: 'cloud_webhook',
    CLOUD_COMMAND_HISTORY: 'cloud_command_history',
    CLOUD_JOB: 'cloud_job',

    // Controller topics
    CLOUD_SDK_AP_EVENT: 'device_event_queue',
    CLOUD_SDK_CONNECTION: 'connection',
    CLOUD_SDK_STATE: 'state',
    CLOUD_SDK_SERVICE_EVENT: 'service_events',

    // CGW topics
    CGW_CNC: 'cnc',
    CGW_CNC_RES: 'cnc_res',

    CLOUD_FIREBASE: 'cloud_firebase'
}

const CATEGORY: CATEGORY = {
    CREATE_ORG: 'create-org',
    UPDATE_ORG: 'update-org',
    DELETE_ORG: 'delete-org',

    HARD_DELETE_ORG: 'hard-delete-org',
    
    UPDATE_OLS: 'update-org-ols',
    
    CREATE_IDENTITY: 'create-identity',
    UPDATE_IDENTITY: 'update-identity',
    DELETE_IDENTITY: 'delete-identity',
    ADD_ON_IDENTITY: 'add-on-identity',
    DEL_ON_IDENTITY: 'del-on-identity',
    

    UPGRADE_STATUS : 'upgrade-status',
    
    UPGRADE_EMAIL : 'upgrade-email',
    RELEASE_EMAIL: 'release-email', 

    CLOUD_WEB_SOCKET: 'cloud_websocket',

    REMOVE_SESSION: 'remove-session',
    ADD_SESSION: 'add-session',
    ADD_ON_SESSION: 'add-on-session',
    DEL_ON_SESSION: 'del-on-session',
    
    ATTACH_VENUE_SESSION: 'attach-venue-session',
    DETACH_VENUE_SESSION: 'detach-venue-session',
    DEL_ON_VENUE_SESSION: 'del-on-venue-session',

    DEL_ON_ORG_SESSION: 'del-on-org-session',

    UPDATE_MARKET_PLACE: 'market-place',
    FIRMWARE_UPGRADE: 'firmware-upgrade',
    SUPPORT_REPLY : 'support-reply',
    UPDATE_STATUS_INFRASTRUCTURE: 'status-infrastructure',
    QUOTE_EMAIL: 'quote-email',
    ALARM_NOTIFICATION: 'ALARM_NOTIFICATION',
    DEVICE_BOOT_UP: 'device-boot-up',
    ALARM_MAIL: 'alarm-mail',
    CREATE_VENUE: 'create-venue',
    DUPLICATE_VENUE: 'duplicate-venue',
    UPDATE_VENUE: 'update-venue',
    DELETE_VENUE: 'delete-venue',
    HARD_DELETE_VENUE: 'hard-delete-venue',
    INFRA_COUNT: 'infra-count',
    UE_DEBUG: 'ue-debug',
    TIMESCALE_DB_EMAIL: 'timeline-db-email',

    RATE_LIMIT_EMAIL: 'rate-limit-email',
    FAILED_EMAIL: 'failed-email',
    UE_REALTIME_EVENT: 'UE_REALTIME_EVENT',
    SWITCH_EVENT: 'SWITCH_EVENT',
    INFRASTRUCTURE_EVENT: 'INFRASTRUCTURE_EVENT',
    MAINTENANCE_MODE: 'MAINTENANCE_MODE',
    PASSPHRASE_EMAIL: 'PASSPHRASE_EMAIL',
    PDF_REPORT: 'pdf_report',
    CLOUD_JOB_UPDATE: 'cloud_job_update',
}

export const KAFKA: any = {
    TOPIC: TOPIC,
    CATEGORY: CATEGORY,
}


