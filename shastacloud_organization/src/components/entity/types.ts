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
    orgId?: number
    "cloud-header"?:{
        "shasta-org": number,
        "shasta-site-venue": number,
    }
}