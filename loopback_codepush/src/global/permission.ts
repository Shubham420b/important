const ORG: any = {
    MANAGE: '4:organization',
    VIEW: '1:organization',
    NONE: '0:organization',
    TAG: 'organization'
}
const VENUE: any = {
    MANAGE: '4:venue',
    VIEW: '1:venue',
    NONE: '0:venue',
    TAG: 'venue'
}
const INFRA: any = {
    MANAGE: '4:infra',
    VIEW: '1:infra',
    NONE: '0:infra',
    TAG: 'infra'
}
const SCAN: any = {
    MANAGE: '4:scan',
    VIEW: '1:scan',
    NONE: '0:scan',
    TAG: 'scan'
}
const NETWORK: any = {
    MANAGE: '4:network',
    VIEW: '1:network',
    NONE: '0:network',
    TAG: 'network'
}
const RF: any = {
    MANAGE: '4:rf',
    VIEW: '1:rf',
    NONE: '0:rf',
    TAG: 'rf'
}
const AP: any = {
    MANAGE: '4:ap',
    VIEW: '1:ap',
    NONE: '0:ap',
    TAG: 'ap'
}
const TICKET: any = {
    MANAGE: '4:ticket',
    VIEW: '1:ticket',
    NONE: '0:ticket',
    TAG: 'ticket'
}
const FIRMWARE: any = {
    MANAGE: '4:firmware',
    VIEW: '1:firmware',
    NONE: '0:firmware',
    TAG: 'firmware'
}
const QUOTE: any = {
    MANAGE: '4:quote',
    VIEW: '1:quote',
    NONE: '0:quote',
    TAG: 'quote',
}
const CART: any = {
    MANAGE: '4:cart',
    VIEW: '1:cart',
    NONE: '0:cart',
    TAG: 'cart'
}
const ORDER: any = {
    MANAGE: '4:order',
    VIEW: '1:order',
    NONE: '0:order',
    TAG: 'order'
}
const PAYMENT: any = {
    MANAGE: '4:payment',
    VIEW: '1:payment',
    NONE: '0:payment',
    TAG: 'payment'
}
const INVOICE: any = {
    MANAGE: '4:invoice',
    VIEW: '1:invoice',
    NONE: '0:invoice',
    TAG: 'invoice'
}
const DEVICE: any = {
    MANAGE: '4:device',
    VIEW: '1:device',
    NONE: '0:device',
    TAG: 'device'
}
const IDENTITY: any = {
    MANAGE: '4:identity',
    VIEW: '1:identity',
    NONE: '0:identity',
    SELF_MANAGE: '2:identity',
    TAG: 'identity'
}

const ORG_STATS: any = {
    VIEW: '1:orgstats',
    NONE: '0:orgstats',
    TAG: 'orgstats'
}

const VENUE_STATS: any = {
    VIEW: '1:venuestats',
    NONE: '0:venuestats',
    TAG: 'venuestats'
}
const INFRA_STATS: any = {
    VIEW: '1:infrastats',
    NONE: '0:infrastats',
    TAG: 'infrastats'
}
const LEVEL: LEVEL = {
    SHASTA: 'level:shasta',
    MSP: 'level:msp',
    BUSINESS: 'level:business',
    TAG: 'level'
}
const INTEGRATION: any = {
    MANAGE: '4:integration',
    VIEW: '1:integration',
    NONE: '0:integration',
    TAG: 'integration'
}
export const PLATFORM: any = {
    MANAGE: '4:platform',
    DELETE: '3:platform',
    UPDATE: '2:platform',
    VIEW: '1:platform',
    NONE: '0:platform',
    TAG: 'platform'
}
export const VSTACK: any = {
    MANAGE: '4:vstack',
    DELETE: '3:vstack',
    UPDATE: '2:vstack',
    VIEW: '1:vstack',
    NONE: '0:vstack',
    TAG: 'vstack'
}
export const TROUBLESHOOT: any = {
    MANAGE: '4:troubleshoot',
    DELETE: '3:troubleshoot',
    UPDATE: '2:troubleshoot',
    VIEW: '1:troubleshoot',
    NONE: '0:troubleshoot',
    TAG: 'troubleshoot'
}
export const PERMISSION: any = {
    ORG: ORG,
    VENUE: VENUE,
    INFRA: INFRA,
    SCAN: SCAN,
    NETWORK: NETWORK,
    RF: RF,
    AP: AP,
    TICKET: TICKET,
    FIRMWARE: FIRMWARE,
    QUOTE: QUOTE,
    CART: CART,
    ORDER: ORDER,
    PAYMENT: PAYMENT,
    INVOICE: INVOICE,
    DEVICE: DEVICE,
    IDENTITY: IDENTITY,
    ORG_STATS: ORG_STATS,
    VENUE_STATS: VENUE_STATS,
    INFRA_STATS: INFRA_STATS,
    LEVEL: LEVEL,
    INTEGRATION: INTEGRATION,
    PLATFORM: PLATFORM,
    VSTACK: VSTACK,
    TROUBLESHOOT: TROUBLESHOOT
}