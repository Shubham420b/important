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
  interface ENV {
    PORT: string;

    AUDIENCE: string;
    DOMAIN: string;
    ISSUER: string;

    TIP_AUTH_URL: string;
    TIP_PROV_URL: string;
    TIP_GATEWAY_URL: string;

    ENABLED_HTTPS: string;

    KAFKA_GROUP_ID: string;

    BASE_URL: string;
    ORG_URL: string;
    ORG_URL: string;
    TELEMETRY_URL: string;

    REGION: string;

    SWAGGER_USER: string;
    KAFKA_TYPE: string;

    DEBUG_LOG: string,
    INFO_LOG: string,
    ERROR_LOG: string,
  }

  interface IdentityContext {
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
    browser?: string
    tokenType?: 'API_KEY' | 'JWT'
    [attribute: string]: any

    validateSession(sessionId: number | undefined): number | void
    getPermissionId(sessionId: number | undefined): number | void

  }
}
