import {
    AuthenticationBindings,
    AuthenticationMetadata,
    AuthenticationStrategy,
} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {
    Request,
} from "@loopback/rest";
import {UserProfile} from "@loopback/security";
import {BaseLogger} from "../logging";
import {jwtAuthz} from './jwtauthz';
import { APIBaseClient, APIClientBindings, APIHeaders, APIInfo, IdentitySession, SessionBindings, SessionManager } from "../components";


export class JWTAuthenticationStrategy extends BaseLogger implements AuthenticationStrategy {
    name = "auth0-jwt";

    constructor(
        @inject(AuthenticationBindings.METADATA)
        private metadata: AuthenticationMetadata,
        @inject(SessionBindings.SESSION_MANAGER)
        private sessionManager: SessionManager,
        @inject(APIClientBindings.BASE_CLIENT) private apiClient: APIBaseClient,
        @inject(APIClientBindings.HEADERS, { optional: true }) public headers: APIHeaders = {},
        @inject(APIClientBindings.API_INFO, { optional: true }) public apiInfo: APIInfo = {}

    ) {
        super( {identifier: 'Auth0', ...apiInfo})
    }

    async authenticate(request: Request): Promise<UserProfile | undefined> {

        return new Promise<UserProfile | undefined>(async (resolve, reject) => {
            try {

                const token = this.headers?.token!;
                let session_id = this.headers?.sessionId!;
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
                const tokenIdInfo = this.sessionManager.getTokenIdInfo(token);
                if (tokenIdInfo) {
                    this.setIdentifier(`${tokenIdInfo.tokenType} user:${tokenIdInfo?.identityId}`);
                }
                const user: IdentitySession | any= await this.sessionManager.get(token, session_id, this.toString());
                if (user && user.roles) {
                    session_id = session_id || user.defaultOrgId
                    let identityContext = { ...user, ...this.apiInfo }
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
                                this.error(`Validate scope: Error: `,err2)
                                reject({
                                    statusCode: 403,
                                    message: ErrorMessage.NOT_AUTHORIZED,
                                    code: ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
                                })
                                return;
                            }

                        }
                        resolve(identityContext as any)
                    } else {
                        resolve(identityContext as any)
                    }
                    return;
                } else {
                    const startTime = Date.now();
                    let res = await this.apiClient.invokeSingleFlight({method:'POST', url:`${process.env.ORG_URL}/identity/authorize`,headers: { authorization: `Bearer ${this.headers.token}`, 'session-id': this.headers.sessionId} })
                    const endTime = Date.now();
                    this.inspect(`authentication: for ${this.headers.sessionId} took ${endTime - startTime}ms`)
                    if (res.error) {
                        this.error(`Error: received error from org service `,res.error)
                        reject({ ...Util.getOrgError(res.error) })
                        return;
                    }
                    let identityContext: IdentityContext = {
                        ...res.data,
                        validateSession: Util.vfunForSession,
                        getPermissionId: Util.vfunForPermission,
                    }
                    this.setIdentifier(`${identityContext?.tokenType} user:${identityContext?.identityId}`)
                    
                    if (
                        Array.isArray(this.metadata) &&
                        this.metadata.length &&
                        this.metadata[0].options &&
                        this.metadata[0].options.scopes
                    ) {
                        let err2 = jwtAuthz({systemPermission: identityContext.systemPermission}, this.metadata[0].options!.scopes, {
                            failWithError: true,
                            customScopeKey: 'systemPermission',
                        })
                        if (this.metadata[0].options?.checkForVenue) {
                            if (err2) {
                                this.warn(`bypassing due to checkForVenue flag Validate scope: Error: `,err2)
                                identityContext.orgLevel = false
                            } else {
                                identityContext.orgLevel = true
                            }
                            identityContext.scope = this.metadata[0].options.scopes[0]
                        } else {
                            if (err2) {
                                this.error(`Validate scope: Error: `,err2)
                                reject({
                                    statusCode: 403,
                                    message: ErrorMessage.NOT_AUTHORIZED,
                                    code: ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET
                                })
                                return;
                            }

                        }
                        this.sessionManager.set(token, identityContext.permissionId as number, identityContext)
                        resolve({...identityContext, ...this.apiInfo} as any);

                    } else {
                        this.sessionManager.set(token, identityContext.permissionId as number, identityContext)
                        resolve({...identityContext, ...this.apiInfo} as any);
                        return
                    }
                }
            } catch (e) {
                this.error(`authenticate Error: `, e)
                reject(Util.getInternalError(e))
            }
        });
    }
}