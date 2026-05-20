import {
    AuthenticationBindings,
    AuthenticationMetadata,
    AuthenticationStrategy,
} from "@loopback/authentication";
import { inject } from "@loopback/core";
import {
    Request,
    Response,
} from "@loopback/rest";
import { UserProfile } from "@loopback/security";
import { BaseLogger } from "../logging";
import { jwtAuthz } from './jwtauthz';
import { APIKey } from "../models";
import { SessionBindings, SessionManager, IdentitySession, APIClientBindings, APIHeaders, APIInfo, Auth0Bindings, JWTRequestInstances, UtilBindings, CipherHandler, IdentityAccessUtil } from "../components";
import { CacheBindings, RoleCache } from "../components/cache";
var jwt = require('jsonwebtoken');

export class JWTAuthenticationStrategy extends BaseLogger implements AuthenticationStrategy {
    name = "auth0-jwt";

    constructor(
        @inject(Auth0Bindings.JWT_INSTANCES)
        private jwtRequestInstances: JWTRequestInstances,
        @inject(UtilBindings.IDENTITY_ACCESS_UTIL) private identityAccessUtil: IdentityAccessUtil,
        @inject(SessionBindings.SESSION_MANAGER)
        private sessionManager: SessionManager,
        @inject(UtilBindings.CIPHER_HANDLER)
        private cipher: CipherHandler,
        @inject(AuthenticationBindings.METADATA)
        private metadata: AuthenticationMetadata,
        @inject(CacheBindings.ROLE_CACHE) private roleCache: RoleCache,
        @inject(APIClientBindings.HEADERS, { optional: true }) public headers: APIHeaders = {},
        @inject(APIClientBindings.API_INFO, { optional: true }) public apiInfo: APIInfo = {}

    ) {
        super({ identifier: 'Auth0', ...apiInfo })
    }

    validateAPIKey = async (token: string) => {

        return new Promise<APIKey>(async (resolve, reject) => {

            try {

                const encryptedToken = this.cipher.encrypt(token);
                const currentDate = new Date();
                const keyData: any = (await this.identityAccessUtil.execute(`SELECT api_id as "apiId", name, token, description, enabled, created_at as "createdAt", updated_at as "updatedAt", expired_at as "expiredAt", org_id as "orgId" FROM public."APIKey" where token = $1 and enabled = $2 and is_active = true`, [encryptedToken, true]))[0];
                if (!keyData) {
                    this.debug(`Error: API Key not found`);
                    let err = {
                        code: ErrorCode.APIKEY_NOT_FOUND,
                        message: ErrorMessage.APIKEY_NOT_FOUND,
                        statusCode: 403,
                    }
                    return reject(err);
                }

                this.setIdentifier(`API_KEY user:${keyData?.apiId}`)

                if (currentDate > keyData?.expiredAt) {
                    this.debug(`Error: API Key is expired`);
                    let err = {
                        code: ErrorCode.APIKEY_EXPIRED,
                        message: ErrorMessage.APIKEY_EXPIRED,
                        statusCode: 403,
                    }
                    return reject(err);
                }

                resolve(keyData);

            } catch (e) {
                this.error(`validateAPIKey Error: `, e)
                reject(e);

            }
        });
    }

    async authenticate(request: Request): Promise<UserProfile | undefined> {

        return new Promise<UserProfile | undefined>(async (resolve, reject) => {
            try {
                const token = this.headers?.token!;
                let session_id = this.headers?.sessionId!;
                var isAPIKey = false;
                if (!token) {
                    this.error(`Error: No authorization token was found`);
                    const err = {
                        code: "credentials_required",
                        message: "No authorization token was found",
                        statusCode: 401,
                    };
                    reject(err);
                    return;
                }

                if (CONSTANT.API_KEY_LENGTH === token.length) {
                    isAPIKey = true;
                }
                const tokenIdInfo = this.sessionManager.getTokenIdInfo(token);
                if (tokenIdInfo) {
                    this.setIdentifier(`${tokenIdInfo.tokenType} user:${tokenIdInfo?.identityId}`);
                }

                const user: IdentitySession | void = await this.sessionManager.get(token, session_id, this.toString());
                if (user) {
                    session_id = session_id || user.defaultOrgId
                    if (user.roles) {
                        let identityContext: any = { ...user }
                        if (
                            Array.isArray(this.metadata) &&
                            this.metadata.length &&
                            this.metadata[0].options &&
                            this.metadata[0].options.scopes
                        ) {

                            let err2 = jwtAuthz(identityContext, this.metadata[0].options?.scopes, {
                                failWithError: true,
                                customScopeKey: 'systemPermission',
                                checkAllScopes: this.metadata[0].options?.checkAllScopes || false
                            })
                            if (this.metadata[0].options?.checkForVenue) {
                                if (err2) {
                                    this.warn(`bypassing due to checkForVenue flag Validate scope: Error: `, err2)
                                    identityContext.orgLevel = false
                                } else {
                                    identityContext.orgLevel = true
                                }
                                identityContext.scope = this.metadata[0].options.scopes[0]
                            } else {
                                if (err2) {
                                    this.error(`Validate scope: Error: `, err2)
                                    reject({
                                        statusCode: 403,
                                        message: ErrorMessage.NOT_AUTHORIZED,
                                        code: ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
                                    })
                                    return;
                                }
                            }
                            resolve({ ...identityContext, ...this.apiInfo } as any)
                        } else {
                            resolve({ ...identityContext, ...this.apiInfo } as any)
                        }
                    } else if(user.permissionId){
                        let permission_session_id = user.permissionId;
                            this.identityAccessUtil.getContextUser(user.auth0IdentityId, permission_session_id)
                            .then(async (session: any) => {
                                if (!session || (Array.isArray(session) && !session.length)) {
                                    this.error(`Error: Invalid identity - context user not found for permission_session_id ${permission_session_id}`);
                                    reject({ statusCode: 404, message: ErrorMessage.INVALID_IDENTITY, code: ErrorCode.INVALID_IDENTITY });
                                    return;
                                }
                                session = session.length ? session[0] : null
                                if (!session || !session?.systemPermission) {
                                    this.error(`Error: Invalid identity - systemPermission not found for permission_session_id ${permission_session_id}`);
                                    reject({ statusCode: 404, message: ErrorMessage.INVALID_IDENTITY, code: ErrorCode.INVALID_IDENTITY });
                                    return;
                                }

                                let systemPermission = session.systemPermission || []
                                let adminChecks = {
                                    isShastaAdmin: false,
                                    isMSPAdmin: false,
                                    isBusinessAdmin: false,
                                    isAdmin: false,
                                    isShasta: false,
                                    isMSP: false,
                                    isBusiness: false,
                                }
                                const isAdmin = await this.roleCache.isAdminRole(session.roles.map((it: any) => it.roleId))
                                adminChecks.isAdmin = isAdmin
                                if (session.orgTypeId == CONSTANT.LEVEL_TYPE.SHASTA.ID) {
                                    adminChecks.isShastaAdmin = isAdmin
                                    adminChecks.isShasta = true
                                } else if (session.orgTypeId == CONSTANT.LEVEL_TYPE.MSP.ID) {
                                    adminChecks.isMSPAdmin = isAdmin
                                    adminChecks.isMSP = true
                                } else if (session.orgTypeId == CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
                                    adminChecks.isBusinessAdmin = isAdmin
                                    adminChecks.isBusiness = true
                                }

                                if (Array.isArray(user.orgs) && permission_session_id != session_id) {
                                    user.orgs = user.orgs.map((it: { orgId: number, children?: number[] }) => {
                                        if (it.orgId == permission_session_id) {
                                            if (Array.isArray(it.children)) {
                                                it.children.push(session_id)
                                            } else
                                                it.children = [session_id]
                                        }
                                        return it
                                    })
                                }
                                let identityContext = {
                                    ...Util._objectWithoutProperties(session, ['orgId']),

                                    auth0IdentityId: user.auth0IdentityId,
                                    sessionId: session_id,
                                    allVenues: user.orgs.find((org: any) => org.orgId == permission_session_id)?.allVenues || false,
                                    venues: await this.identityAccessUtil.getVenues(session_id, session?.identityId),
                                    orgs: user.orgs || [],
                                    defaultOrgId: user.defaultOrgId,
                                    exp: user.exp,
                                    iat: user.iat,
                                    permissionId: permission_session_id,
                                    tokenType: isAPIKey ? "API_KEY" : "JWT",
                                    ...adminChecks,
                                    validateSession: user.validateSession,
                                }
                                if (
                                    Array.isArray(this.metadata) &&
                                    this.metadata.length &&
                                    this.metadata[0].options &&
                                    this.metadata[0].options.scopes
                                ) {
                                    let err2 = jwtAuthz({ systemPermission }, this.metadata[0].options!.scopes, {
                                        failWithError: true,
                                        customScopeKey: 'systemPermission',
                                        checkAllScopes: this.metadata[0].options?.checkAllScopes || false
                                    })

                                    if (this.metadata[0].options?.checkForVenue) {
                                        if (err2) {
                                            this.warn(`bypassing due to checkForVenue flag Validate scope: Error: `, err2)
                                            identityContext.orgLevel = false
                                        } else {
                                            identityContext.orgLevel = true
                                        }
                                        identityContext.scope = this.metadata[0].options.scopes[0]
                                    } else {
                                        if (err2) {
                                            this.error(`Validate scope: Error: `, err2)
                                            reject({
                                                statusCode: 403,
                                                message: ErrorMessage.NOT_AUTHORIZED,
                                                code: ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
                                            })
                                            return;
                                        }

                                    }
                                    this.sessionManager.set(token, permission_session_id as number, identityContext)

                                    resolve({ ...identityContext, ...this.apiInfo });

                                } else {
                                    this.sessionManager.set(token, permission_session_id as number, identityContext)
                                    resolve({ ...identityContext, ...this.apiInfo });
                                    return
                                }
                            }).catch(e => {
                                this.error(`getContextUser Error: `, e)
                                reject(Util.getAuth0Error(e))

                            })
                         
                    }else{
                        this.error(`No user.roles & user.permissionsId found`);
                        return reject({
                            statusCode: 403,
                            message: ErrorMessage.NOT_AUTHORIZED,
                            code: ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
                        })
                    }

                    return;
                } else {
                    let decodedToken = {} as any;

                    if (!isAPIKey) {
                        try {
                            decodedToken = jwt.decode(token) || {};
                            if (decodedToken?.sub)
                                this.setIdentifier(`JWT user:${decodedToken?.sub}`);

                        } catch (err) {
                            this.error(`Error while decoding token`)
                            return reject({
                                statusCode: 401,
                                message: err?.message,
                                code: 'invalid_token'
                            })
                        }
                    }


                    if (isAPIKey) {
                        const tokenData: APIKey & { token: string } = await this.validateAPIKey(token)
                        tokenData.token = token;

                        let identityContext: any = {};
                        let orgs: any = [
                            {
                                "orgId": tokenData.orgId,
                                "allVenues": true
                            }
                        ]
                        session_id = tokenData.orgId;
                        let permission_session_id = tokenData.orgId

                        if (!permission_session_id) {
                            this.error(`Error: permission_session_id not found`);
                            reject({
                                statusCode: 403,
                                message: ErrorMessage.NOT_AUTHORIZED,
                                code: ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
                            })
                            return
                        }
                        if (Array.isArray(orgs) && permission_session_id != session_id) {
                            orgs = orgs.map((it: { orgId: number, children?: number[] }) => {
                                if (it.orgId == permission_session_id) {
                                    it.children = [session_id]
                                }
                                return it
                            })
                        }

                        this.identityAccessUtil.getAdminContext(permission_session_id)
                            .then(async (session: any) => {

                                session = session.length ? session[0] : null;
                                if(!session) {
                                    this.error(`Error: Invalid identity - context user not found for permission_session_id ${permission_session_id}`);
                                    return reject({
                                        statusCode: 403,
                                        message: ErrorMessage.NOT_AUTHORIZED,
                                        code: ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
                                    });
                                }

                                let systemPermission = session.systemPermission || []
                                let adminChecks = {
                                    isShastaAdmin: false,
                                    isMSPAdmin: false,
                                    isBusinessAdmin: false,
                                    isAdmin: false,
                                    isShasta: false,
                                    isMSP: false,
                                    isBusiness: false,
                                }
                                const roles = await this.roleCache.getRolesByOrg(session.orgTypeId, { tag: 'admin', excludeFields:['description','org_type_id'] })
                                const isAdmin = await this.roleCache.isAdminRole(roles.map((it: any) => it.roleId))
                                adminChecks.isAdmin = isAdmin
                                if (session.orgTypeId == CONSTANT.LEVEL_TYPE.SHASTA.ID) {
                                    adminChecks.isShastaAdmin = isAdmin
                                    adminChecks.isShasta = true
                                } else if (session.orgTypeId == CONSTANT.LEVEL_TYPE.MSP.ID) {
                                    adminChecks.isMSPAdmin = isAdmin
                                    adminChecks.isMSP = true
                                } else if (session.orgTypeId == CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
                                    adminChecks.isBusinessAdmin = isAdmin
                                    adminChecks.isBusiness = true
                                }

                                identityContext = {
                                    identityId: tokenData.apiId + "",
                                    userName: tokenData.name,
                                    email: "",
                                    phone: null,
                                    roles: [roles[0]],
                                    isCustomRole: false,
                                    customPermission: null,
                                    auth0IdentityId: "",
                                    sessionId: session_id,
                                    allVenues: true,
                                    orgs: orgs || [],
                                    venues: [],
                                    defaultOrgId: tokenData.orgId,
                                    exp: Math.floor(new Date(tokenData.expiredAt!).getTime() / 1000),
                                    iat: Math.floor(new Date(tokenData.createdAt!).getTime() / 1000),
                                    permissionId: permission_session_id,
                                    ...adminChecks,
                                    tokenType: 'API_KEY',
                                    ...session,
                                    validateSession: Util.vfunForSession,
                                }

                                if (
                                    Array.isArray(this.metadata) &&
                                    this.metadata.length &&
                                    this.metadata[0].options &&
                                    this.metadata[0].options.scopes
                                ) {


                                    let err2 = jwtAuthz({ systemPermission }, this.metadata[0].options!.scopes, {
                                        failWithError: true,
                                        customScopeKey: 'systemPermission',
                                        checkAllScopes: this.metadata[0].options?.checkAllScopes || false
                                    })
                                    if (this.metadata[0].options?.checkForVenue) {
                                        if (err2) {
                                            this.warn(`bypassing due to checkForVenue flag Validate scope: Error: `, err2)
                                            identityContext.orgLevel = false
                                        } else {
                                            identityContext.orgLevel = true
                                        }
                                        identityContext.scope = this.metadata[0].options.scopes[0]
                                    } else {
                                        if (err2) {
                                            this.error(`Validate scope: Error: `, err2)
                                            reject({
                                                statusCode: 403,
                                                message: ErrorMessage.NOT_AUTHORIZED,
                                                code: ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
                                            })
                                            return;
                                        }

                                    }
                                    this.sessionManager.set(token, permission_session_id as number, identityContext)
                                    resolve({ ...identityContext, ...this.apiInfo });

                                } else {

                                    this.sessionManager.set(token, permission_session_id as number, identityContext)
                                    resolve({ ...identityContext, ...this.apiInfo });
                                    return
                                }
                            }).catch(e => {
                                this.error(`getAdminContext Error: `, e)
                                reject(Util.getAuth0Error(e))
                            })


                    } else {
                        this.jwtRequestInstances.instance(decodedToken?.iss)(request, {} as unknown as Response, (err: any) => {
                            if (err) {
                                this.error(`jwtCheck `, err)
                                reject(Util.getAuth0Error(err))
                                return;
                            }
                            let identityContext: any = (request as any).user;
                            this.identityAccessUtil.getAccessLevel(identityContext.sub)
                                .then(async (info: any) => {
                                    if (!info || (Array.isArray(info) && !info.length)) {
                                        this.error(`Error: Invalid identity - access level info not found`);
                                        reject({ statusCode: 404, message: ErrorMessage.INVALID_IDENTITY, code: ErrorCode.INVALID_IDENTITY });
                                        return;
                                    }
                                    info = info[0]
                                    info.orgs = info.orgs.filter((it: any) => it.orgId != null)
                                        .map((it: any) => { return { orgId: it.orgId, allVenues: it?.allVenues } })

                                    session_id = session_id || info.default_org_id
                                    let permission_session_id: number | number[] | void;
                                    if (info.orgs.some((it: { orgId: number }) => it.orgId == session_id)) {
                                        permission_session_id = session_id
                                    }else{
                                        permission_session_id = info.orgs.map((it: { orgId: number }) => it.orgId)
                                    }
                                    
                                    if (permission_session_id && Array.isArray(permission_session_id)) {
                                        permission_session_id = await this.identityAccessUtil.getPermissionId(session_id, permission_session_id)
                                    }
                                    if (!permission_session_id) {
                                        this.error(`Error: permission_session_id not found`);
                                        reject({
                                            statusCode: 403,
                                            message: ErrorMessage.NOT_AUTHORIZED,
                                            code: ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
                                        })
                                        return
                                    }
                                    if (Array.isArray(info.orgs) && permission_session_id != session_id) {
                                        info.orgs = info.orgs.map((it: { orgId: number, children?: number[] }) => {
                                            if (it.orgId == permission_session_id) {
                                                it.children = [session_id]
                                            }
                                            return it
                                        })
                                    }
                                    this.identityAccessUtil.getContextUser(identityContext.sub, permission_session_id)
                                        .then(async (session: any) => {
                                            if (!session || (Array.isArray(session) && !session.length)) {
                                                this.error(`Error: Invalid identity - context user not found for permission_session_id ${permission_session_id}`);
                                                reject({ statusCode: 404, message: ErrorMessage.INVALID_IDENTITY, code: ErrorCode.INVALID_IDENTITY });
                                                return;
                                            }
                                            session = session.length ? session[0] : null
                                            if (!session || !session?.systemPermission) {
                                                this.error(`Error: Invalid identity - systemPermission not found for permission_session_id ${permission_session_id}`);
                                                reject({ statusCode: 404, message: ErrorMessage.INVALID_IDENTITY, code: ErrorCode.INVALID_IDENTITY });
                                                return;
                                            }
                                            let adminChecks = {
                                                isShastaAdmin: false,
                                                isMSPAdmin: false,
                                                isBusinessAdmin: false,
                                                isAdmin: false,
                                                isShasta: false,
                                                isMSP: false,
                                                isBusiness: false,
                                            }
                                            const isAdmin = await this.roleCache.isAdminRole(session.roles.map((it: any) => it.roleId))

                                            adminChecks.isAdmin = isAdmin
                                            if (session.orgTypeId == CONSTANT.LEVEL_TYPE.SHASTA.ID) {
                                                adminChecks.isShastaAdmin = isAdmin
                                                adminChecks.isShasta = true
                                            } else if (session.orgTypeId == CONSTANT.LEVEL_TYPE.MSP.ID) {
                                                adminChecks.isMSPAdmin = isAdmin
                                                adminChecks.isMSP = true
                                            } else if (session.orgTypeId == CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
                                                adminChecks.isBusinessAdmin = isAdmin
                                                adminChecks.isBusiness = true
                                            }

                                            let systemPermission = session.systemPermission || []
                                            identityContext = {
                                                ...Util._objectWithoutProperties(session, ['orgId']),

                                                auth0IdentityId: identityContext.sub,
                                                sessionId: session_id,
                                                allVenues: info.orgs.find((org: any) => org.orgId == permission_session_id)?.allVenues || false,
                                                orgs: info.orgs || [],
                                                venues: await this.identityAccessUtil.getVenues(session_id, session?.identityId),
                                                defaultOrgId: info.default_org_id,
                                                exp: identityContext.exp,
                                                iat: identityContext.iat,
                                                permissionId: permission_session_id,
                                                ...adminChecks,
                                                tokenType: 'JWT',
                                                validateSession: Util.vfunForSession,

                                            }

                                            if (
                                                Array.isArray(this.metadata) &&
                                                this.metadata.length &&
                                                this.metadata[0].options &&
                                                this.metadata[0].options.scopes
                                            ) {


                                                let err2 = jwtAuthz({ systemPermission }, this.metadata[0].options!.scopes, {
                                                    failWithError: true,
                                                    customScopeKey: 'systemPermission',
                                                    checkAllScopes: this.metadata[0].options?.checkAllScopes || false
                                                })
                                                if (this.metadata[0].options?.checkForVenue) {
                                                    if (err2) {
                                                        this.warn(`bypassing due to checkForVenue flag Validate scope: Error: `, err2)
                                                        identityContext.orgLevel = false
                                                    } else {
                                                        identityContext.orgLevel = true
                                                    }
                                                    identityContext.scope = this.metadata[0].options.scopes[0]
                                                } else {
                                                    if (err2) {
                                                        this.error(`Validate scope: Error: `, err2)
                                                        reject({
                                                            statusCode: 403,
                                                            message: ErrorMessage.NOT_AUTHORIZED,
                                                            code: ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
                                                        })
                                                        return;
                                                    }

                                                }
                                                this.sessionManager.set(token, permission_session_id as number, identityContext)
                                                resolve({ ...identityContext, ...this.apiInfo });

                                            } else {

                                                this.sessionManager.set(token, permission_session_id as number, identityContext)
                                                resolve({ ...identityContext, ...this.apiInfo });
                                                return
                                            }
                                        }).catch(e => {
                                            this.error(`getContextUser Error: `, e)
                                            reject(Util.getAuth0Error(e))
                                        })
                                }).catch(e => {
                                    this.error(`getAccessLevel Error: `, e)
                                    reject(Util.getAuth0Error(e))
                                })


                        });

                    }

                }
            } catch (e) {
                this.error(`authenticate Error: `, e)
                reject(Util.getAuth0Error(e))
            }
        });
    }
}