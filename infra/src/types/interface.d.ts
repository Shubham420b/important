import {infraDisplayNameProperty} from '../models';

export declare global {

  interface dynamicErrorBody {
    statusCode: number;
    message: string;
    code: number;
    infraItemId?: number;
    infraDisplayName?: string;
    portId?: number;
    details?: any;
  }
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

    TIPAUTH: string;
    TIP_PROV: string;
    TIP_GATEWAY: string;
    TIP_FMS: string;

    ENABLED_HTTPS: string;

    KAFKA_GROUP_ID: string;

    BASE_URL: string;
    ORG_URL: string;

    REGION: string;
    BUCKET: string;
    PUBLIC_BUCKET: string;
    THUMBNAIL_FOLDER: string;
    INFRA_FOLDER: string;

    SWAGGER_USER: string;
    KAFKA_TYPE: string;

    DEBUG_LOG: string;
    INFO_LOG: string;
    ERROR_LOG: string;
  }

  interface IdentityContext {
    identityId: string;
    auth0IdentityId: string;
    email?: string;
    userName?: string;
    defaultOrgId: number;
    allVenues?: boolean;
    venues?: { venueId: number; permissions: string[] }[];
    orgLevel?: boolean;
    scope?: string;
    roles?: object[];
    roleName?: string;
    isCustomRole?: boolean;
    orgTypeId?: number;
    systemPermission?: string[];
    customPermission?: string[];
    systemJsonView?: object[];
    customJsonView?: object[];
    orgs: {
      orgId: number;
      allVenues?: boolean;
      children?: number[];
    }[];
    isShasta?: boolean;
    isMSP?: boolean;
    isBusiness?: boolean;
    isShastaAdmin?: boolean;
    isMSPAdmin?: boolean;
    isBusinessAdmin?: boolean;
    isAdmin?: boolean;
    sessionId?: number;
    permissionId: number;
    exp?: number;
    iat?: number;

    method?: string;
    url?: string;
    os?: string;
    tokenType?: "API_KEY" | "JWT";
    browser?;
    string;
    [attribute: string]: any;

    validateSession(sessionId: number | undefined): number | void;
    getPermissionId(sessionId: number | undefined): number | void;
  }
}
