import { RequestHandler } from "express-jwt"
import { ManagmentAPI } from "./services"

export interface UserData{
    email: string,
    name: string,
    connection: string,
    password: string,
    app_metadata:{
    }
}

export type Auth0Tenant = {
    audience: string,
    domain: string,
    issuer: string,
    connection: string,
    connectionId: string,
    mgmtClientId: string,
    mgmtClientSecret: string,
    rootOrg: {
        orgId: number,
        orgName: string,
        orgTypeId: number,
    },
    webHost: string,
    sourceEmail: string,
    supportEmail: string,
    salesEmail: string,
    quoteBccEmail: string,
    commonText: string,
    commonImageUrlString: string,
    isShasta: boolean,
}

export type JWTRequestHandler = {instance: (issuer?: string) => RequestHandler}

export type Auth0RequestPayload = {
    id?: string,

    [field: string]: any
}

export type Auth0RequestOptions = {
    topMspId?: number,
    requestTimeoutMS?: number,
}

