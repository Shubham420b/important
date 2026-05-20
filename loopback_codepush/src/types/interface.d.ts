export declare global {
    interface customErrorBody {
        statusCode: number;
        message: string;
        code: number;
    }
    interface CustomError {
        statusCode: number;
        message: string;
    }
    interface MAPI {
        data: any;
        error: any;
    }
    interface ENV{
        PORT: string,
        AUDIENCE: string,
        DOMAIN:                 string,
        SESSION_EXPIRY:         string,
        TIP_AUTH_URL:                string,
        REGION:                 string,
        ENABLED_HTTPS:          string,
        BASE_URL:               string,
        BUCKET:                 string,
        TIP_GATEWAY_URL:        string,
        KAFKA_GROUP_ID:         string,
        ORG_URL:            string,
        ISSUER:                 string,
        SWAGGER_USER:           string,
        CACHE_TYPE:             string,
        INFRA_URL:         string,
        SUPPORT_URL:        string,
        BILLING_URL:       string,
        INFRA_FOLDER:           string,
        FIRMWARE_URL:      string,
        NETWORK_URL:       string,
        KAFKA_TYPE: string,

        DEBUG_LOG: string,
        INFO_LOG: string,
        ERROR_LOG: string,
        
        TIMESCALE_DB: string,
    }
    
    interface IdentityContext{
        identityId?: string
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
        tokenType?: 'API_KEY' | 'JWT'
        level?: number
        method?: string
        url?: string
        os?: string
        browser?; string
        [attribute: string]: any

        validateSession(sessionId: number | undefined): number | void
        getPermissionId(sessionId: number | undefined): number | void
 
    }
    
}