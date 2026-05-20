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
        super({ identifier: 'Auth0', ...apiInfo })
    }

    // Validates scopes and mutates identityContext with orgLevel/scope; throws 403 on failure.
    // scopeSource is the object passed to jwtAuthz (may differ from identityContext on fresh auth).
    // Business orgs bypass venue-level scope errors (orgLevel=false); non-business orgs get 403.
    private validateScope(identityContext: any, scopeSource: any, opts: any): void {
        const err = jwtAuthz(scopeSource, opts.scopes, {
            failWithError: true,
            customScopeKey: 'systemPermission',
            checkAllScopes: opts.checkAllScopes || false,
        });
        if (opts.checkForVenue) {
            if (identityContext.isBusiness) {
                if (err) {
                    if (identityContext.isAdmin || (identityContext.allVenues && !identityContext.venues?.length)) {
                        this.error(`Validate scope: Error: `, err);
                        throw { statusCode: 403, message: ErrorMessage.NOT_AUTHORIZED, code: ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET };
                    }
                    this.warn(`bypassing due to checkForVenue flag Validate scope: Error: `, err);
                }
                identityContext.orgLevel = !err;
                if (!identityContext.isAdmin && !(identityContext.allVenues && !identityContext.venues?.length)) {
                    identityContext.scope = opts.scopes[0];
                }
                return;
            }
            if (!err) {
                identityContext.orgLevel = true;
                identityContext.scope = opts.scopes[0];
                return;
            }
        }
        if (err) {
            this.error(`Validate scope: Error: `, err);
            throw { statusCode: 403, message: ErrorMessage.NOT_AUTHORIZED, code: ErrorCode.NOT_AUTHORIZED + ErrorCode.AUTH0_OFFSET };
        }
    }

    async authenticate(request: Request): Promise<UserProfile | undefined> {
        try {
            const token = this.headers.token;
            let session_id = this.headers.sessionId;

            if (!token) {
                this.error(`Error: No authorization token was found`);
                throw { code: "credentials_required", message: "No authorization token was found", statusCode: 401 };
            }

            const tokenIdInfo = this.sessionManager.getTokenIdInfo(token);
            if (tokenIdInfo) {
                this.setIdentifier(`${tokenIdInfo.tokenType} user:${tokenIdInfo?.identityId}`);
            }

            const user: IdentitySession | any = await this.sessionManager.get(token, session_id, this.toString());
            const opts = Array.isArray(this.metadata) && this.metadata.length && this.metadata[0].options;

            if (user?.roles) {
                session_id = session_id || user.defaultOrgId;
                const identityContext = { ...user, ...this.apiInfo };
                if (opts?.scopes) {
                    this.validateScope(identityContext, identityContext, opts);
                }
                return identityContext as any;
            }

            const startTime = Date.now();
            const res = await this.apiClient.invokeSingleFlight({
                method: 'POST',
                url: `${process.env.ORG_URL}/identity/authorize`,
                headers: { authorization: `Bearer ${token}`, 'session-id': session_id },
            });
            this.inspect(`authentication: for ${session_id} took ${Date.now() - startTime}ms`);

            if (res.error) {
                this.error(`Error: received error from org service `, res.error);
                throw { ...Util.getOrgError(res.error) };
            }

            const identityContext: IdentityContext = {
                ...res.data,
                validateSession: Util.vfunForSession,
                getPermissionId: Util.vfunForPermission,
            };
            this.setIdentifier(`${identityContext?.tokenType} user:${identityContext?.identityId}`);

            if (opts?.scopes) {
                this.validateScope(identityContext, { systemPermission: identityContext.systemPermission }, opts);
            }

            this.sessionManager.set(token, identityContext.permissionId as number, identityContext);
            return { ...identityContext, ...this.apiInfo } as any;
        } catch (e: any) {
            if (e?.statusCode) throw e;
            this.error(`authenticate Error: `, e);
            throw Util.getInternalError(e);
        }
    }
}
