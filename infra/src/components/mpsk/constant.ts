export const MPSK_TAG_PREFIX = "mpsk_"

export const MPSK_TYPE = {
    ADD_PASSPHRASES: 'mpsk_list_add',
    UPDATE_PASSPHRASES: 'mpsk_list_update',
    UPDATE_SSID: 'mpsk_list_set_ssid_list',
    DELETE_PASSPHRASES: 'mpsk_list_remove',
    DELETE_PASSPHRASES_BY_NETWORK_ID: 'mpsk_db_list_remove'
}

export const MPSK_REQUEST_TIMEOUT = 60000;
export const MPSK_ERROR_MESSAGE = "Unable to process your MPSK request at this time. Please try again after sometime"

export const MPSK_ERROR_CODE = {
    "DISABLED": 4201,
    "NO_CONSUMER": 4202,
    "TIMEOUT": 4203,
    "UNABLE_TO_PARSE_RES": 4204,
    "UUID_MISMATCH": 4205
}
