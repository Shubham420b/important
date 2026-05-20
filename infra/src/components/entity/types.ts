import { CGWRequestOptions } from "../cgw/types";

export type EntityRequestOptions = CGWRequestOptions & {
    ignoreInfraUpdate?: boolean;
    commandHistoryId?: number,
    factoryResetInfra?: boolean;
}

export type EntityResponsePayload = {
    commandHistoryId?: string | number;
    data?: {id: string | number, [key: string]: any} | null;
    error?: any | null;
}
export type EntityRequestPayload = {
    id?: string | number;
    parent?: string;
    name?: string;
    venueType?: number
    siteId?: number
    orgId?: number
    entity?: string
}

export type InfrastructureResponsePayload = {
    data?: any | null;
    error?: any | null;
}
export type InfrastructureRequestPayload = {
    macAddress: string,
    serialNumber: string,
    name: string,
    deviceType: string,
    devClass: string,
    venue: string
    siteId?: number
    previousSiteId?: number
    venueId?: number
    infraItemId?: number
    infraCategory?: number

    configuration: any,
    identityId: any;
    createdAt: string;
    completedAt: string;
    executedAt: string;
    orgId:  any;
    updatePending?: boolean
}


export type CommandRequestPayload = {
    macAddress: string,
    endpoint: string,
    data: any,
    command: string,
    siteId?: number,
    status: string,
    infraItemId: number;
    payload?: any;
    result?:any;
    statusDetails?: any;
    email: any;
    userName: any;
    identityId: any;
    topMspId?: any;
    createdAt: string;
    uuid?: string;
    completedAt: string;
    executedAt: string;
    orgId:  any;
    venueId: any;
}

export type ScriptRequestPayload = {
    macAddress: string,
    script: any,
    siteId?: number
}
