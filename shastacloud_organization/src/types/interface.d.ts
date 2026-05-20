
export declare global{
    interface MAPI {
        data?: any,
        error?: any
    }

    interface customErrorBody {
        statusCode: number
        message: string
        code: number
    }

    interface SocketMessage {
        id: string
        message: SocketPayload
    }
    interface IdentityContext{
        identityId: string
        auth0IdentityId: string
        email?: string
        userName?: string
        defaultOrgId: number
        allVenues?: boolean
        venues?: {venueId: number, permissions: string[]}[]
        orgLevel?: boolean
        scope?: string
        roles?: object[]
        roleName?: string
        isCustomRole?: boolean
        orgTypeId?: number
        systemPermission?: string[]
        customPermission?: string[]
        systemJsonView?: object[]
        customJsonView?: object[]
        orgs: {orgId: number, allVenues?: boolean, children?: number[]}[]
        isShasta?: boolean
        isMSP?: boolean
        isBusiness?: boolean
        isShastaAdmin?: boolean
        isMSPAdmin?: boolean
        isBusinessAdmin?: boolean
        isAdmin?: boolean
        sessionId?: number
        permissionId: number
        exp?: number
        iat?: number
        method?: string
        url?: string
        os?: string
        tokenType?: 'API_KEY' | 'JWT'
        browser?; string
        [attribute: string]: any
        validateSession(sessionId: number | undefined): number | void
        getPermissionId(sessionId: number | undefined): number | void
 
    }
    interface CAPABILITIES{
        sso?:{
            ok: boolean,
            restrict_permissions: string[]
        },
        lidar_scan?:_DEFAULT_CAP
        mfa?:_DEFAULT_CAP
        lidar_scan?:_DEFAULT_CAP
        third_party_model?:_DEFAULT_CAPconst 
        vxlan?:_DEFAULT_CAP
        ols?:_DEFAULT_CAP
        marketplace?:_DEFAULT_CAPconst 
        notifications?:_DEFAULT_CAP
        vwh?:_DEFAULT_CAP
        tos?:_DEFAULT_CAP
        passpoint?:_DEFAULT_CAP
        advanced_passpoint?:_DEFAULT_CAP
        ucentral_tools?:_DEFAULT_CAP
         ssh?: {
            ap: boolean,
            switch: boolean
        }
    }
}