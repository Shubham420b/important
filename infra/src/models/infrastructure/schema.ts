import {ALL_INFRA, FAKE_INFRA, REAL_INFRA} from '../../constants/string';
import {infraTypeIdProperty} from '../infra-type';

export const infraDisplayNameRegex = "^[a-zA-Z0-9',. _-]*$"

export const infraItemIdProperty = {
    type: 'integer',
    minimum: 1,
}

export const venueIdProperty = {
    type: 'integer',
    minimum: 1,
}

export const uProperty = {
    type: 'string',
}

export const macAddressProperty = {
    type: 'string',
    nullable: true,
}

export const serialNumberProperty = {
    type: 'string',
    maxLength: 48,
}

export const assetTagProperty = {
    type: 'string',
    maxLength: 48,
}

export const infraDisplayNameProperty = {
    type: 'string',
    maxLength: 32,
    minLength: 3,
    //pattern: infraDisplayNameRegex
}

export const isActiveProperty = {
    type: 'boolean'
}

export const dateProperty = {
    type: 'string',
    format: 'date-time',
    maxLength: 30
}

export const orgIdProperty = {
    type: 'integer',
    minimum: 1,
}

export const venueNameProperty = {
    type: 'string'
}

export const descriptionProperty = {
    type: 'string',
    maxLength: 512
}

export const ipAddressProperty = {
    type: 'string',
}

export const infrastructureConnected = {
    type: 'boolean'
}

export const statisticsProperty = {
    ipAddress: ipAddressProperty,
    load: {type: 'array', items: {type: 'integer'}},
    upTime: {type: 'integer'},
    totalMemory: {type: 'integer'},
    usedMemory: {type: 'integer'},
    radios: {
        type: 'array',
        items: {
            type: 'object',
            properties: {
                channel: {type: 'integer'},
                channelWidth: {type: 'string'},
                noise: {type: 'integer'},
                txPower: {type: 'integer'},
                band: {type: 'string'},
            }
        }
    }
}

export const realInfraProperty = {
    type: 'boolean',
    default: true,
}

export const sourceIdProperty = {
    type: "integer",
    enum: [1, 2, 3]
}

export const infraProperty = {
    infraItemId: infraItemIdProperty,
    venueId: venueIdProperty,
    infraTypeId: infraTypeIdProperty,
    macAddress: macAddressProperty,
    serialNumber: serialNumberProperty,
    assetTag: assetTagProperty,
    infraDisplayName: infraDisplayNameProperty,
    sourceId: sourceIdProperty,
    description: descriptionProperty,
    isActive: isActiveProperty,
    createdAt: dateProperty,
    updatedAt: dateProperty,
    orgId: orgIdProperty,
    venueName: venueNameProperty,
    connected: infrastructureConnected,
    ipAddress: ipAddressProperty,
    realInfra: realInfraProperty,
    enabled: realInfraProperty,

    mapping: {
        type: 'object',
        properties: {
            action: {
                type: 'string',
                enum: ['clone']
            },
            infraItemId: infraItemIdProperty,
            macAddress: macAddressProperty,
        }
    }
}


export const searchProperty: any = {
    name: 'search',
    in: 'query',
    required: false,
    description: 'Search by Infrastructure Name, macAddress or MAC Address or Status',
    schema: {type: 'string'}
}

export const infraItemIdPathProperty: any = {
    name: 'id',
    in: 'path',
    description: 'infraItemId',
    schema: {type: 'integer', minimum: 1}
}
export const commandHistoryIdPathProperty: any = {
    name: 'commandHistoryId',
    in: 'path',
    description: 'commandHistoryId',
    schema: {type: 'integer', minimum: 1}
}
export const isAdminQueryProperty: any = {
    name: 'isAdmin',
    in: 'query',
    required: false,
    description: 'isAdmin',
    schema: {type: 'boolean', default: false}
}

export const base64EncodedQueryProperty: any = {
    name: 'base64Encoded',
    in: 'query',
    required: false,
    description: 'base64Encoded',
    schema: {type: 'boolean', default: false,}
}
export const scriptTimeoutQueryProperty: any = {
    name: 'scriptTimeout',
    in: 'query',
    required: false,
    description: 'scriptTimeout in seconds',
    schema: {type: 'integer', minimum: 1, default: 28}
}

export const macAddressPathProperty: any = {
    name: 'id',
    in: 'path',
    description: 'macAddress',
    schema: {type: 'string'}
}

export const startdateQueryProperty: any = {
    name: 'startdate',
    in: 'query',
    required: true,
    description: 'startdate',
    schema: {type: 'integer'}
}

export const enddateQueryProperty: any = {
    name: 'enddate',
    in: 'query',
    required: true,
    description: 'enddate',
    schema: {type: 'integer'}
}

export const venueIdPathProperty: any = {
    name: 'venueId',
    in: 'path',
    description: 'venueId',
    schema: {type: 'integer'}
}
export const venueIdRQueryProperty: any = {
    name: 'venueId',
    in: 'query',
    required: true,
    description: 'venueId',
    schema: {type: 'integer'}
}
export const orgIdPathProperty: any = {
    name: 'orgId',
    in: 'path',
    description: 'orgId',
    schema: {type: 'integer'}
}

export const venueIdQueryProperty: any = {
    name: 'venueId',
    in: 'query',
    description: 'venueId',
    schema: {type: 'integer'}
}

export const offsetProperty: any = {
    name: 'offset',
    in: 'query',
    description: 'Offset',
    schema: {type: 'integer', minimum: 0, default: 0}
}
export const orderByProperty: any = {
    name: 'orderBy',
    in: 'query',
    description: 'Sort data by infraItemId, infraDisplayName macAddress, infraTypeId, category, status, and venueName',
    schema: {
        type: 'string',
        default: 'infraItemId',
        maxLength: 100,
        enum: ['infraItemId', 'infraDisplayName', 'macAddress', 'venueName', 'category', 'infraTypeId', 'status']
    }
}
export const orderByForVenueProperty: any = {
    name: 'orderBy',
    in: 'query',
    description: 'Sort data by infraItemId, infraDisplayName macAddress, category, status, and infraTypeId',
    schema: {
        type: 'string',
        default: 'infraItemId',
        maxLength: 100,
        enum: ['infraItemId', 'infraDisplayName', 'macAddress', 'category', 'infraTypeId', 'status']
    }
}
export const customConfigQueryProperty: any = {
    name: 'customConfig',
    in: 'query',
    description: 'Flag to indicate if custom configuration should be applied',
    required: false,
    schema: {
        type: 'boolean'
    }
}

export const reSyncQueryProperty: any = {
    name: 'reSync',
    in: 'query',
    description: 'Flag to indicate if resync should be applied',
    required: false,
    schema: {
        type: 'boolean',
        default: false
    }
}

export const orderByForUnassignProperty: any = {
    name: 'orderBy',
    in: 'query',
    description: 'Sort data by infraItemId, infraDisplayName macAddress, and infraTypeId',
    schema: {
        type: 'string',
        default: 'infraItemId',
        maxLength: 100,
        enum: ['infraItemId', 'infraDisplayName', 'macAddress', 'infraTypeId']
    }
}
export const infraRealProperty: any = {
    name: 'infraTag',
    in: 'query',
    description: 'Get infra list by real or fake',
    schema: {
        type: 'string',
        default: ALL_INFRA,
        maxLength: 100,
        enum: [REAL_INFRA, FAKE_INFRA, ALL_INFRA]
    }
}
export const orderProperty: any = {
    name: 'order',
    in: 'query',
    description: 'Order in which data return',
    schema: {
        type: 'string',
        default: 'DESC',
        maxLength: 100,
        enum: ['ASC', 'DESC']
    }
}

export const limitProperty: any = {
    name: 'limit',
    in: 'query',
    description: 'Limit max infrastructures',
    schema: {type: 'integer', minimum: 1, default: 10}
}

export const bandwidthProperty: any = {
    type: 'integer',
    default: 20,
    enum: [20, 40, 80, 160],
    description: 'This field is required only for wifi scan'
}

export const cablePortsProperty: any = {
    type: "array",
    minItems: 1,
    items: {
        type: "string",
    }
}

export const powerCyclePortsProperty: any = {
    type: "array",
    minItems: 1,
    items: {
        type: "object",
        additionalProperties: false,
        required: ["name", "cycle"],
        properties: {
            "name": {type: "string"},
            "cycle": {type: "integer", default: 10000}
        }
    }
}

export const commandProperty: any = {
    description: 'command',
    type: 'string',
    default: 'reboot',
    enum: ['reboot', 'blink', 'reset', 'wifi-scan', 'powercycle', 'cable-diagnostics']
}

export const triggerProperty: any = {
    description: 'trigger',
    type: 'string',
    default: 'ping',
    enum: ['ping', 'traceroute', 'nslookup', 'iperf3']
}

export const durationProperty = {
    type: 'integer',
    minimum: 0
}

export const keywordsProperty = {
    type: 'string',
}

export const debugProperty: any = {
    ipAddress: ipAddressProperty,
    macAddress: macAddressProperty,
    duration: durationProperty,
    keywords: keywordsProperty
}

export const iesProperty: any = {
    type: 'array',
    items: {
        type: 'integer',
        default: 2,
        enum: [0, 1, 2, 3, 4, 5, 6]
    },
    //default: [2, 3],
    //enum: [[20, 40]],
    description: 'This field is required only for wifi scan'
}
export const infraTypeQueryProperty: any = {
    name: 'infraType',
    in: 'query',
    required: false,
    description: 'InfraTypeId must be comma seperated',
    schema: {type: 'string', maxLength: 100}
}
export const statusQueryProperty: any = {
    name: 'status',
    in: 'query',
    required: false,
    description: 'status must be comma seperated',
    schema: {type: 'string', maxLength: 100}
}
export const venueIdsQueryProperty: any = {
    name: 'venueId',
    in: 'query',
    required: false,
    description: 'VenueId must be comma seperated',
    schema: {type: 'string'}
}

export const deleteQueryProperty: any = {
    name: "deleteInfra",
    in: "query",
    required: false,
    description: "Delete Infrastructure",
    schema: {type: "boolean", default: false},
};
