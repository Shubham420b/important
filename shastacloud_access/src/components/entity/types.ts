import { CGWRequestOptions } from "../cgw/types";

export type EntityRequestOptions = CGWRequestOptions & {
    ignoreInfraUpdate?: boolean;
}

export type EntityResponsePayload = {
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

export type ScriptRequestPayload = {
    macAddress: string,
    script: any,
    siteId?: number,
    identityId?: any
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
