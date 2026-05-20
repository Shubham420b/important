export const CGW_TAG_PREFIX = 'cgw-';
export const CGW_TYPE = {
    CREATE_VENUE: 'infrastructure_group_create',
    DELETE_VENUE: 'infrastructure_group_delete',

    CREATE_INFRAS: 'infrastructure_group_infras_add',

    DELETE_INFRAS: 'infrastructure_group_infras_del',
    COMMAND: 'infrastructure_group_infra_message_enqueue',
    INFRA_REQUEST_RESULT: 'infra_request_result',
    INFRA_CLOUD_HEADER: 'infrastructure_group_infras_set_cloud_header',
    GET_LAST_STATE: 'infrastructure_group_infra_fetch_state',
    FETCH_VENUE: 'infrastructure_groups_fetch',
    INFRA_GROUP_CLOUD_HEADER: 'infrastructure_group_set_cloud_header',
    CAPABILITIES: 'infrastructure_group_infra_capabilities_changed',
    INFRA_JOIN: 'infra_join',
    FETCH_GROUPS: 'infrastructure_groups_ids_fetch',
    FETCH_INFRA: 'infrastructure_infras_info_fetch',
} as const;

export type CgwEventType = typeof CGW_TYPE[keyof typeof CGW_TYPE];

export const GGW_REQUEST_TIMEOUT = 120000;
export const GGW_REQUEST_TIMEOUT_V2 = 300000;
export const CGW_ERROR_MESSAGE = "Unable to process your request at this time. Please try again after sometime"

export const CGW_ERROR_CODE = {
    "DISABLED": 3201,
    "NO_CONSUMER": 3202,
    "NO_PARTITION": 3203,
    "TIMEOUT": 3204,
    "UNABLE_TO_PARSE_RES": 3205
}
