const TOPIC: TOPIC = {
  ORG_TOPIC: 'cloud_organization',
  VENUE_TOPIC: 'cloud_venue',
  INFRASTRUCTURE_TOPIC: 'cloud_infrastructure',
  INFRA_TYPE_REFRESH_TOPIC: 'cloud_infratype_refresh',
  SESSION: 'cloud_session',
  CLOUD_EVENT_QUEUE_TOPIC: 'cloud_event_queue',
  INFRA_STATUS_TOPIC: 'cloud_infrastructure_status',
  DISCONNECTION:'connection',
  CGW_CNC: 'cnc',
  CGW_CNC_RES: 'cnc_res',
  CLOUD_COMMAND_HISTORY: 'command_history',
}

const CATEGORY: CATEGORY = {
  CREATE_ORG: 'create-org',
  UPDATE_ORG: 'update-org',
  DELETE_ORG: 'delete-org',
  HARD_DELETE_ORG: 'hard-delete-org',
  DEL_ON_ORG_SESSION: 'del-on-org-session',

  CREATE_VENUE: 'create-venue',
  UPDATE_VENUE: 'update-venue',
  DELETE_VENUE: 'delete-venue',

  REMOVE_SESSION: 'remove-session',
  ADD_SESSION: 'add-session',
  ADD_ON_SESSION: 'add-on-session',
  DEL_ON_SESSION: 'del-on-session',

  ATTACH_VENUE_SESSION: 'attach-venue-session',
  DETACH_VENUE_SESSION: 'detach-venue-session',
  DEL_ON_VENUE_SESSION: 'del-on-venue-session',

  CREATE_INFRASTRUCTURE: 'create-infrastructure',
  UPDATE_INFRASTRUCTURE: 'update-infrastructure',
  DELETE_INFRASTRUCTURE: 'delete-infrastructure',
  PROFILE_CHANGE: 'profile-change',
  CONFIG_PUSH_INFRASTRUCTURE: 'config-push-infrastructure',

  CREATE_INFRATYPE : 'create-infratype',
  UPDATE_INFRATYPE : 'update-infratype',
  DELETE_INFRATYPE : 'delete-infratype',
  REFRESH_INFRATYPE: 'refresh-infratype',

  EVENT_QUEUE: 'event_queue',
  UPDATE_OLS: 'update-org-ols',
  UPDATE_STATUS_INFRASTRUCTURE: 'status-infrastructure',
  ALERT: 'alert',
  ALERT_ACK: 'alert_ack',

  COMMAND_HISTORY: 'command-history',
  UPDATE_COMMAND_HISTORY: 'update-command-history',

}
export const KAFKA: any = {
  TOPIC: TOPIC,
  CATEGORY: CATEGORY
}
