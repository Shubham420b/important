export declare global {
  interface MAPI {
    data: any,
    error: any
  }

  interface customErrorBody {
    statusCode: number
    message: string
    code: number
  }
  interface CustomError {
    statusCode: number,
    message: string
  }

  interface IdentityContext {
    identityId: string
    auth0IdentityId: string
    email?: string
    userName?: string
    defaultOrgId: number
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
    browser?; string
    [attribute: string]: any

    validateSession(sessionId: number | undefined): number | void
    getPermissionId(sessionId: number | undefined): number | void

    tokenType?: 'API_KEY' | 'JWT'

  }
}
