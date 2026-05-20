export const CGW_TAG_PREFIX = 'cgw-';
export const CGW_TYPE = {
    CREATE_VENUE: 'infrastructure_group_create',
    DELETE_VENUE: 'infrastructure_group_delete',

    CREATE_INFRAS: 'infrastructure_group_infras_add',

    DELETE_INFRAS: 'infrastructure_group_infras_del',
    INFRA_GROUP_CLOUD_HEADER: 'infrastructure_group_set_cloud_header'
}
export const GGW_REQUEST_TIMEOUT = 5000;

export const CGW_ERROR_MESSAGE = "Unable to process your request at this time. Please try again after sometime"

export const CGW_ERROR_CODE = {
    "DISABLED": 3201,
    "NO_CONSUMER": 3202,
    "NO_PARTITION": 3203,
    "TIMEOUT": 3204,
    "UNABLE_TO_PARSE_RES": 3205

}
