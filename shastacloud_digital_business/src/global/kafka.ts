const TOPIC: TOPIC = {
  ORG_TOPIC: 'cloud_organization',
  IDENTITY_TOPIC: 'cloud_identity',
  SESSION: 'cloud_session',
  SEND_EVENT: 'cloud_websocket',
  CLOUD_EVENT_QUEUE_TOPIC: 'cloud_event_queue',
  INFRASTRUCTURE_TOPIC: 'cloud_infrastructure',
  VENUE_TOPIC: 'cloud_venue',
  CGW_CNC: 'cnc',
  CGW_CNC_RES: 'cnc_res',
  CLOUD_COMMAND_HISTORY: 'command_history'
}

const CATEGORY: CATEGORY = {
  CREATE_ORG: 'create-org',
  UPDATE_ORG: 'update-org',
  DELETE_ORG: 'delete-org',

  REMOVE_SESSION: 'remove-session',
  ADD_SESSION: 'add-session',
  ADD_ON_SESSION: 'add-on-session',
  DEL_ON_SESSION: 'del-on-session',

  ATTACH_VENUE_SESSION: 'attach-venue-session',
  DETACH_VENUE_SESSION: 'detach-venue-session',
  DEL_ON_VENUE_SESSION: 'del-on-venue-session',
  DEL_ON_ORG_SESSION: 'del-on-org-session',

  CREATE_IDENTITY: 'create-identity',
  UPDATE_IDENTITY: 'update-identity',
  DELETE_IDENTITY: 'delete-identity',
  ADD_ON_IDENTITY: 'add-on-identity',
  DEL_ON_IDENTITY: 'del-on-identity',

  SUPPORT_REPLY: 'support-reply',
  ALERT: 'alert',
  ALERT_ACK: 'alert_ack',
  UPDATE_INFRASTRUCTURE: 'update-infrastructure',
  HARD_DELETE_ORG: 'hard-delete-org',

  CREATE_VENUE:  'create-venue',
  UPDATE_VENUE:  'update-venue',
  DELETE_VENUE:  'delete-venue',
  HARD_DELETE_VENUE: 'hard-delete-venue',

  COMMAND_HISTORY: 'command-history',
  UPDATE_COMMAND_HISTORY: 'update-command-history'
}
export const KAFKA: any = {
  TOPIC: TOPIC,
  CATEGORY: CATEGORY
}
