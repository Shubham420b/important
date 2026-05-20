export const CGW_TAG_PREFIX = 'cgw-';
export const CGW_TYPE = {
  CREATE_VENUE: 'infrastructure_group_create',
  DELETE_VENUE: 'infrastructure_group_delete',

  CREATE_INFRAS: 'infrastructure_group_infras_add',

  DELETE_INFRAS: 'infrastructure_group_infras_del',
  COMMAND: 'infrastructure_group_infra_message_enqueue',
  CAPABILITIES: 'infrastructure_group_infra_capabilities_changed',
  INFRA_REQUEST_RESULT: 'infra_request_result'
}
export const GGW_REQUEST_TIMEOUT = 15000;
export const GGW_REQUEST_TIMEOUT_V2 = 180000;
export const CGW_ERROR_MESSAGE = "Unable to process your request at this time. Please try again after sometime"

export const CGW_ERROR_CODE = {
  "DISABLED": 3201,
  "NO_CONSUMER": 3202,
  "NO_PARTITION": 3203,
  "TIMEOUT": 3204,
  "UNABLE_TO_PARSE_RES": 3205
}
