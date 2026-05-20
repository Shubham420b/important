
/**
 * Represents a map of token to their respective session profile information.
 *
 * @typedef {Map<string, IdentitySession>} SessionMap
 */
export type SessionMap = Map<string, IdentitySession>

export interface IdentitySession{
    identityId?: string
    userName?: string
    email?: string
    auth0IdentityId: string
    orgs: {orgId: number, allVenues?: boolean, children?: number[]}[]
    defaultOrgId: number
    exp?: number
    iat?: number
    sessionId?: number


    validateSession(sessionId:number | undefined): number | void
    getPermissionId(sessionId: number | undefined): number | number[] | void
    
    [orgId: string]: OrgInfo | any
    
}

interface OrgInfo {
        allVenues?: boolean
        venues?: {venueId: number, permissions: string[]}[]
        roleName?: string
        roles?: { role: string, custom: boolean, roleId: number, tags: string[] }[]
        orgTypeId?: number
        isCustomRole?: boolean
        customPermission?: string[]
        systemPermission?: string[]
        permissionId?: number
        isShasta?: boolean
        isMSP?: boolean
        isBusiness?: boolean
        isShastaAdmin?: boolean
        isMSPAdmin?: boolean
        isBusinessAdmin?: boolean
        isAdmin?: boolean
}