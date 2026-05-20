import { CGWRequestOptions } from "../cgw/types";

export type EntityRequestOptions = CGWRequestOptions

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
}

export type InfrastructureResponsePayload = {
    data?: any | null;
    error?: any | null;
}
export type InfrastructureRequestPayload = {
    macAddress: string,
    configuration: any,
    siteId?: number
    infraItemId: number;
    identityId: any;
    createdAt: string;
    completedAt: string;
    executedAt: string;
    orgId:  any;
    venueId: any;
    updatePending?: boolean
}
