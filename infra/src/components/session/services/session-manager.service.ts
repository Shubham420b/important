
import { BindingScope, ContextTags, inject, injectable } from "@loopback/core";
import { SessionBindings } from "../keys";
import { SessionMap, IdentitySession } from "../types";
import { CacheBindings, OrgCache } from "../../cache";
import { BaseLogger } from "../../../logging/base-logger";


const setOfKeys: string[] = ['identityId', 'userName', 'email','phone', 'auth0IdentityId', 'orgs', 'defaultOrgId', 'exp', 'iat', 'validateSession', 'getPermissionId', 'sessionId', 'tokenType', 'topMspId',]
const setOfInnerKeys: string[] = ['roleName', 'roles', 'orgTypeId','allVenues', 'venues', 'isCustomRole', 'customPermission', 'systemPermission',
    'permissionId', 'isShasta', 'isMSP', 'isBusiness', 'isShastaAdmin', 'isMSPAdmin', 'isBusinessAdmin', 'isAdmin','level']

/**
 * Manages user sessions and provides methods to interact with session data.
 */
@injectable({
    scope: BindingScope.SINGLETON,
    tags: {[ContextTags.KEY]: SessionBindings.SESSION_MANAGER},
})
export class SessionManager extends BaseLogger{
    private interval: NodeJS.Timeout
    constructor(
        @inject(SessionBindings.SESSION_MAP) private sessionMap: SessionMap,
        @inject(CacheBindings.ORG_CACHE)
        private orgCache: OrgCache,
    ) {
        super({identifier: 'SessionManager'})
        this.interval = setInterval(this.clearExipredEntry, Math.min(82800,(parseInt(process.env.SESSION_EXPIRY || '') || 1800)) * 1000)
    }
    /**
     * Checks if a session token has expired.
     *
     * @param token - The session token to validate.
     * @param profile - The user's session profile.
     * @param unix - The current Unix timestamp (optional, defaults to the current time).
     *
     * @returns True if the session token is expired, false otherwise.
     *
     * @remarks
     * This function compares the expiration timestamp of the session token with the current time.
     * If the token has expired, it deletes the session and returns true. Otherwise, it returns false.
     */
    private isExpired(token: string, profile: IdentitySession, unix: number = parseInt((new Date().getTime() / 1000) as any)): boolean {
        const tokenExpiry = profile?.exp;
        if (!tokenExpiry || tokenExpiry < unix) {
            this.del(token)
            return true
        }
        return false;
    }
    private clearExipredEntry = () => {
        try {
            const unix: number = parseInt((new Date().getTime() / 1000) as any)
            for(const [key, value] of this.sessionMap){
                this.isExpired(key, value, unix)
            }
        } catch (e) {
            console.log(e)
        }
    }

     /**
     * Retrieves the identity ID and token type associated with the provided session token.
     *
     * @param token - The session token to identify the user.
     *
     * @returns An object containing the identity ID and token type if the token is valid, or void if the token is invalid.
     */
     getTokenIdInfo(token: string): Pick<IdentitySession, 'identityId' | 'tokenType'> | void {
        let sp: IdentitySession | void = this.sessionMap.get(token)
        if (!sp) {
            return;
        }
        return {
            identityId: sp.identityId,
            tokenType: sp.tokenType
        }
    }
    /**
     * Retrieves user session data based on the provided token and session ID.
     *
     * @param token - The session token to identify the user.
     * @param sessionId - The ID of the session to retrieve data for. If not provided, the defaultOrgId from the session profile is used.
     *
     * @returns The user's session data if the token is valid and the session exists, or void if the token is invalid or the session does not exist.
     *
     * @remarks
     * This function performs the following tasks:
     * 1. Validates the session token and checks if it has expired.
     * 2. Retrieves the session profile from the session map using the token.
     * 3. Determines the session ID to use based on the provided parameter or the defaultOrgId from the session profile.
     * 4. Constructs and returns the user's session data by merging the session profile and the specific session data.
     * 5. If the session ID is not found in the session profile, it searches for a matching organization ID.
     * 6. If no matching session data is found, it returns void.
     */
    async get(token: string, sessionId: number = 0, logPrefix: string = ''): Promise<IdentitySession | void> {
        if (!token) {
            return;
        }
        let sp: IdentitySession | void = this.sessionMap.get(token)
        if (!sp) {
            this.errorWithPrefix(logPrefix, `Error: No session found for token`)
            return;
        }
        if (sp?.exp && this.isExpired(token, sp,parseInt((new Date().getTime() / 1000) as any))) {
            this.errorWithPrefix(logPrefix, `Error: Token has expired at ${sp.exp}`)
            Util.throwCustomError(401, ErrorMessage.INVALID_ACCESS, ErrorCode.INVALID_ACCESS)
            return;
        }
        sessionId = sessionId || sp.defaultOrgId

        let subSession = sp[sessionId] || {}
        if (Object.keys(subSession).length) {
            return {
                ...Util._objectWithProperties(sp, setOfKeys),
                ...subSession, sessionId
            }
        }
        const sub = sp.orgs.find((it: { orgId: number }) => it.orgId == sessionId)
        if (sub) {
            if(sp.tokenType == 'API_KEY'){
                this.errorWithPrefix(logPrefix, `Error: API Key cannot be part of multiple organizations, sessionId: ${sessionId}`)
                Util.throwCustomError(403, ErrorMessage.NOT_AUTHORIZED, ErrorCode.NOT_AUTHORIZED)
                return
            }
            return { ...Util._objectWithProperties(sp, setOfKeys), sessionId, permissionId: sub.orgId }
        }
        const h = sp.orgs.find((it: { orgId: number, children?: number[] }) => it.children?.includes(sessionId) /*|| it.orgId == OrgMeta.shastaOrgId*/)
        if (h) {
            subSession = sp[h.orgId] || {}
            if (Object.keys(subSession).length) {
                return {
                    ...Util._objectWithProperties(sp, setOfKeys),
                    ...subSession, sessionId
                }
            }
            if(sp.tokenType == 'API_KEY'){
                this.errorWithPrefix(logPrefix, `Error: No session found for ${sessionId} with permissionOrgId ${h.orgId}, but ${sessionId} is found in children of ${h.orgId}`)
                Util.throwCustomError(403, ErrorMessage.NOT_AUTHORIZED, ErrorCode.NOT_AUTHORIZED)
                return
            }
            return { ...Util._objectWithProperties(sp, setOfKeys), sessionId, permissionId: h.orgId }
        }
        if(sp.orgs?.length){
            const res = await this.orgCache.get(sessionId)
            if (!res) {
                this.errorWithPrefix(logPrefix, `Error: No organization found for ${sessionId}`)
                Util.throwCustomError(403, ErrorMessage.NOT_AUTHORIZED, ErrorCode.NOT_AUTHORIZED)
                return
            }
            const orgIds = sp.orgs.map((it: { orgId: number }) => it.orgId)
            this.infoWithPrefix(logPrefix, `get: res: ${JSON.stringify(res)}`);
            const permissionId = (res.parentPath || []).reverse().find((orgId: number) => orgIds.includes(orgId));
            if (!permissionId) {
                this.errorWithPrefix(logPrefix, `Error: Invalid organization access, sessionId: ${sessionId}, permissionOrgIds: ${orgIds?.join(',')}`)
                Util.throwCustomError(403, ErrorMessage.NOT_AUTHORIZED, ErrorCode.NOT_AUTHORIZED)
                return
            }
            subSession = sp[permissionId] || {}
            if (Object.keys(subSession).length) {
                sp.orgs = sp.orgs.map((it: { orgId: number, children?: number[] }) => {
                    if (it.orgId == permissionId) {
                        if (Array.isArray(it.children)) {
                            it.children.push(sessionId)
                        } else
                            it.children = [sessionId]
                    }
                    return it
                })
                return {
                    ...Util._objectWithProperties(sp, setOfKeys),
                    ...subSession, sessionId
                }
            }
            if(sp.tokenType == 'API_KEY'){
                this.errorWithPrefix(logPrefix, `Error: No session found for ${sessionId} with permissionOrgId ${permissionId}`)
                Util.throwCustomError(403, ErrorMessage.NOT_AUTHORIZED, ErrorCode.NOT_AUTHORIZED)
                return
            }
        }
        return;
    }

    /**
     * Deletes the session associated with the given token from the session map.
     *
     * @param token - The session token to identify the user's session.
     *
     * @remarks
     * This function checks if the provided token is valid. If the token is not provided, it returns without performing any action.
     * It then deletes the session associated with the given token from the session map.
     */
    del(token: string): void {
        if (!token) {
            return;
        }
        this.sessionMap.delete(token)
    }
    /**
     * Deletes sessions associated with the given identity IDs from the session map.
     *
     * @param identityId - The identity ID(s) to identify the user's sessions.
     * If a single string is provided, it will delete the session associated with that identity ID.
     * If an array of strings is provided, it will delete sessions associated with all the identity IDs in the array.
     *
     * @remarks
     * This function checks if the provided identity ID(s) are valid. If the identity ID(s) are not provided, it returns without performing any action.
     * It then iterates through the session map and deletes the sessions associated with the given identity ID(s).
     */
    delAll(identityId: string | string[]): void {
        if (!identityId) {
            return;
        }
        let isArray: boolean = false
        if(Array.isArray(identityId)){
            if(!identityId.length){
                return;
            }
            isArray = true
        }
        for(const [key, value] of this.sessionMap){
            if ((!isArray && value?.identityId == identityId) || (isArray && identityId.includes(value?.identityId!)))
                this.sessionMap.delete(key)
        }
    }
    /**
     * Deletes sessions associated with the given organization ID from the session map.
     *
     * @param orgId - The organization ID to identify the user's sessions.
     *
     * @remarks
     * This function checks if the provided organization ID is valid. If the organization ID is not provided, it returns without performing any action.
     * It then iterates through the session map and deletes the sessions associated with the given organization ID.
     * If the organization ID is found in the user's session profile, it removes the organization from the session profile and deletes the corresponding session data.
     */
    delByOrg(orgId: number): void {
        if (!orgId) {
            return;
        }
        for(const [key, value] of this.sessionMap){
            let context:IdentitySession = value
            let orgs = context.orgs || []
            if(orgs.some((_it:any) => _it.orgId == orgId)){
                context.orgs = orgs.filter((_it:any) => _it.orgId != orgId)
                delete context[orgId]
                this.sessionMap.set(key, context)
            }
        }
    }
    /**
     * Attaches a venue to the user's session data based on the provided identity ID and organization ID.
     *
     * @param identityId - The identity ID of the user.
     * @param data - The data containing the organization ID, venue ID, and optional permissions.
     * @param data.identityId - The identity ID of the user.
     * @param data.orgId - The organization ID to which the venue is being attached.
     * @param data.venueId - The ID of the venue to be attached.
     * @param data.permissions - Optional permissions associated with the venue.
     *
     * @remarks
     * This function iterates through the session map to find the user's session based on the provided identity ID.
     * If the user's session is found, it checks if the organization ID exists in the session data.
     * If the organization ID exists, it retrieves the venue data associated with the organization ID.
     * It then checks if the venue ID already exists in the venue data.
     * If the venue ID exists, it updates the permissions associated with the venue.
     * If the venue ID does not exist, it adds a new entry for the venue with the provided venue ID and permissions.
     * Finally, it updates the session map with the modified session data.
     */
    attachVenue(identityId: string, data: {identityId: string, orgId: number, venueId: number, permissions?: string[]}){
        if (!identityId) {
            return;
        }
        for(const [key, value] of this.sessionMap){
            if (value?.identityId == identityId){
                    let context:IdentitySession = value
                    if(context[data.orgId]){
                        let subContext = context[data.orgId]
                        let venues = subContext?.venues || []
                        if(venues.some((_it:any) => _it.venueId == data.venueId)){
                            venues = venues.filter((_it:any) => _it.venueId != data.venueId).concat([{venueId: data.venueId, permissions: data.permissions || []}])
                        }else{
                            venues.push({venueId: data.venueId, permissions: data.permissions || []})
                        }
                        subContext.venues = venues
                        context[data.orgId] = subContext
                    }
                    this.sessionMap.set(key, context)
                }
        }
    }
    /**
     * Detaches a venue from a user's session data based on the provided identity ID and organization ID.
     *
     * @param identityId - The identity ID of the user.
     * @param data - The data containing the organization ID and venue ID to be detached.
     * @param data.identityId - The identity ID of the user.
     * @param data.orgId - The organization ID from which the venue is being detached.
     * @param data.venueId - The ID of the venue to be detached.
     *
     * @remarks
     * This function iterates through the session map to find the user's session based on the provided identity ID.
     * If the user's session is found, it checks if the organization ID exists in the session data.
     * If the organization ID exists, it retrieves the venue data associated with the organization ID.
     * It then filters out the venue with the provided venue ID from the venue data.
     * Finally, it updates the session map with the modified session data.
     */
    detachVenue(identityId: string, data: {identityId: string, orgId: number, venueId: number}): void {
        if (!identityId) {
            return;
        }
        for(const [key, value] of this.sessionMap){
            if (value?.identityId == identityId){
                    let context = value
                    if(context[data.orgId]){
                        let subContext = context[data.orgId]
                        let venues = subContext?.venues || []
                        subContext.venues = venues.filter((_it:any) => _it.venueId != data.venueId)
                        context[data.orgId] = subContext
                    }
                    this.sessionMap.set(key, context)
                }
        }
    }
    /**
     * Deletes sessions associated with a specific venue from the session map.
     *
     * @param venueId - The ID of the venue to be deleted from the user's sessions.
     * @param orgId - The ID of the organization associated with the venue.
     *
     * @remarks
     * This function iterates through the session map to find the user's sessions.
     * For each session, it checks if the organization ID exists in the session data.
     * If the organization ID exists, it retrieves the venue data associated with the organization ID.
     * It then filters out the venue with the provided venue ID from the venue data.
     * Finally, it updates the session map with the modified session data.
     * If the venue ID is not found in any of the user's sessions, no action is taken.
     */
    delOnVenue(venueId: number, orgId: number){
        if (!venueId) {
            return;
        }
        for(const [key, value] of this.sessionMap){
            let context = value
                    if(context[orgId]){
                        let subContext = context[orgId]
                        let venues = subContext?.venues || []
                        subContext.venues = venues.filter((_it:any) => _it.venueId != venueId)
                        context[orgId] = subContext
                    }
                    this.sessionMap.set(key, context)
        }
    }
    /**
     * Updates session data for a given identity ID and organization ID.
     *
     * @param identityId - The identity ID of the user.
     * @param data - The data containing the organization ID, user name, default organization ID, and all venues flag.
     * @param data.orgId - The organization ID to which the user's data is being updated.
     * @param data.name - The updated user name.
     * @param data.defaultOrgId - The updated default organization ID.
     * @param data.allVenues - A flag indicating whether the user has access to all venues in the organization.
     * @param data.profile - Optional profile data associated with the organization.
     *
     * @remarks
     * This function iterates through the session map to find the user's session based on the provided identity ID.
     * If the user's session is found, it checks if the organization ID exists in the session data.
     * If the organization ID exists, it updates the user's data with the provided information.
     * If the organization ID does not exist, it adds a new entry for the organization with the provided information.
     * Finally, it updates the session map with the modified session data.
     */
    setOn(identityId: string, data: {orgId: number, name?: string, defaultOrgId?: number, allVenues?: boolean, profile?: any}){
        if (!identityId) {
            return;
        }
        for(const [key, value] of this.sessionMap){
            if (value?.identityId == identityId){
                    let context:IdentitySession = value
                    let orgs = context.orgs || []
                    const newOrgInfo = [{orgId: data.orgId,allVenues: data?.allVenues}]
                    if(orgs.some((_it:any) => _it.orgId == data.orgId)){
                        context.orgs = orgs.filter((_it:any) => _it.orgId != data.orgId).concat(newOrgInfo)
                    }else{
                        context.orgs = orgs.concat(newOrgInfo)
                    }
                    context.userName = data?.name || context.userName
                    context.defaultOrgId = data?.defaultOrgId || context.defaultOrgId
                    if(data.profile){
                        context[data.orgId]= {...data.profile}
                    }
                    this.sessionMap.set(key, context)
                }
        }
    }

    /**
     * Deletes sessions associated with the given organization ID from the session map.
     *
     * @param identityId - The identity ID to identify the user's sessions.
     *
     * @remarks
     * This function checks if the provided identityId is valid. If the identity ID is not provided, it returns without performing any action.
     * It then iterates through the session map and deletes the sessions associated with the given organization ID.
     * If the organization ID is found in the user's session profile, it removes the organization from the session profile and deletes the corresponding session data.
     */
    delOn(identityId: string, data: {orgId: number, defaultOrgId?: number}): void {
        if (!identityId) {
            return;
        }
        for(const [key, value] of this.sessionMap){
            if (value?.identityId == identityId){
                    let context = value
                    let orgs = context.orgs || []
                    if(orgs.some((_it:any) => _it.orgId == data.orgId)){
                        context.orgs = orgs.filter((_it:any) => _it.orgId != data.orgId)
                        context.defaultOrgId = data?.defaultOrgId || context.defaultOrgId
                        delete context[data.orgId]
                        this.sessionMap.set(key, context)
                    }
                }
        }
    }
    /**
     * Sets session data for a given token, permission ID, and profile.
     *
     * @param token - The session token to identify the user.
     * @param permissionId - The ID of the permission associated with the session. Defaults to 0.
     * @param profile - The user's session profile.
     *
     * @remarks
     * This function performs the following tasks:
     * 1. Validates the provided token. If the token is not provided, it returns without performing any action.
     * 2. If the profile is provided, it merges the profile with additional properties (validateSession, getPermissionId).
     * 3. Retrieves the existing session data from the session map using the token.
     * 4. If no existing session data is found, it creates a new session object and sets the permission ID and profile properties.
     * 5. If existing session data is found, it updates the permission ID and profile properties.
     * 6. If the organization data in the profile is provided, it merges the existing organization data with the new organization data.
     * 7. It then updates the session map with the modified session data.
     */
    set(token: string, permissionId: number = 0, profile: IdentitySession): void {
        if (!token) {
            return;
        }
        if(profile){
            profile = {...profile,  validateSession: Util.vfunForSession,
                getPermissionId: Util.vfunForPermission,
            } as any
        }
        let _item:IdentitySession = this.sessionMap.get(token) || {} as IdentitySession;
        permissionId = permissionId || profile.defaultOrgId
        if (!Object.keys(_item).length) {
            _item[permissionId] = Util._objectWithProperties(profile, setOfInnerKeys)
            this.sessionMap.set(token, { ..._item, ...Util._objectWithProperties(profile, setOfKeys) })
            return
        }
        let _orgs = JSON.parse(JSON.stringify(profile?.orgs || []))
        _orgs = _orgs.map((it: {orgId: number, allVenues?: boolean, children?: number[]}) => {
            const _its = _item?.orgs?.find((_it: {orgId: number, allVenues?: boolean, children?: number[]}) => it.orgId == _it.orgId && _it.children?.length)
            if(_its){
                if(it.children?.length && _its.children){
                    it.children = Array.from(new Set( _its.children.concat(it.children)))
                }else{
                    it.children = _its.children
                }
            }
            return it
        })
        _item.orgs = _orgs
        _item[permissionId] = Util._objectWithProperties(profile, setOfInnerKeys)
        this.sessionMap.set(token, _item)
    }
}
