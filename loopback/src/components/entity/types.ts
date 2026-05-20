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
