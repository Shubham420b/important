import exp from "constants"
import { on } from "events"

export const typeNumber = {
  type:"number"
}

export const typeBoolean = {
  type:"boolean"
}

export const typeString = {
  type:"string"
}

export const typeArray = {
  type: "array"
}

export const typeObject = {
  type: "object"
}

export const networkIdPath:any = {
    name: 'id',
    in: 'path',
    required: true,
    description: 'Network Id',
    schema: {type: 'number', minimum: 1}
}

export const panIdPath:any = {
    name: 'panId',
    in: 'path',
    required: true,
    description: 'PAN Id',
    schema: {type: 'number', minimum: 1}
}

export const passphraseIdPath:any = {
    name: 'passphraseId',
    in: 'path',
    required: true,
    description: 'Passphrase Id',
    schema: {type: 'number', minimum: 1}
}

export const limitQueryParam:any = {
    name: 'limit',
    in: 'query',
    required: false,
    description: 'Limit',
    schema: {type: 'number', minimum: 1, default: 10}
}

export const offsetQueryParam:any = { 
    name: 'offset',
    in: 'query',
    required: false,
    description: 'Offset',
    schema: {type: 'number', minimum: 0, default: 0}
}

export const includePassphrasesQuery:any = {
    name: 'includePassphrases',
    in: 'query',
    required: false,
    description: 'Include Passphrases',
    schema: {type: 'boolean', default: false}
}

export const panListFilter: any = {
    name: 'filter',
    in: 'query',
    required: false,
    description: 'Filter for PAN list',
    schema: { type: 'string', enum: ['All', 'Active', 'Expired', 'Disabled'], default: 'All' },
}

export const searchQueryParam:any = {
    name: 'search',
    in: 'query',
    required: false,
    description: 'Search term',
    schema: {type: 'string'}
}

export const panListColumnsQueryParam:any = {
    name: 'columns',
    in: 'query',
    description: 'Comma seperated list of Columns [Pan, VLAN, Expires On, Status, Contact, Phone Number, Friendly Name, Unit Name, Upload Rate, Download Rate, Last Login, Passphrase]',
    schema: { type: 'string' },
}   

export const panCountColumnsQueryParam:any = {
    name: 'columns',
    in: 'query',
    description: 'Comma seperated list of Columns [Pan, VLAN, Contact, Phone Number, Friendly Name, Unit Name]',
    schema: { type: 'string' },
}  

export const panListOrderByQueryParam:any = {
    name: 'orderBy',
    in: 'query',
    description: 'Sort by the following Columns: [Pan, VLAN, Expires On, Contact, Phone Number, Status, Friendly Name, Unit Name, Upload Rate, Download Rate, Last Login]',
    schema: { type: 'string', enum: ['Pan', 'VLAN', 'Expires On', 'Contact', 'Phone Number', 'Status', 'Friendly Name', 'Unit Name', 'Upload Rate', 'Download Rate', 'Last Login'] }
}

export const orderQueryParam:any = {
    name: 'order',
    in: 'query',
    description: 'Sorting order',
    schema: { type: 'string', enum: ['DESC', 'ASC'] },
}

export const clientMacPath: any = {
    name: 'mac',
    in: 'path',
    required: true,
    description: 'Client MAC address (format: xx:xx:xx:xx:xx:xx)',
    schema: { type: 'string', pattern: '^([0-9A-Fa-f]{2}:){5}[0-9A-Fa-f]{2}$' }
}

export const qrPassphraseMapping = {
    "WPA2": "WPA",
    "WPA3": "WPA3",
    "WPA3-Transition": "WPA3",
};