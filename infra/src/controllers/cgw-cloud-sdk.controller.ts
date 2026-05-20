import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {
    get,
    param,
    post,
    requestBody,
    response,
} from "@loopback/rest";

import {BaseLogger} from "../logging";
import {CGWBindings} from '../components/cgw/keys';
import {DbDataSource} from '../datasources';
import {UtilBindings, SDKMigrationUtil, CSDKMigrationUtil} from '../components/util';

export class CGWCloudSDKController extends BaseLogger {
    constructor(
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
        @inject('datasources.db')
        private db: DbDataSource,
        @inject(AuthenticationBindings.CURRENT_USER, {optional: true})
        private currentUser: IdentityContext = {} as IdentityContext
    ) {
        super({method: currentUser.method, identifier: `${currentUser.tokenType} user:${currentUser?.identityId || "unknown"}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser});
    }

    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.PLATFORM.MANAGE]}})
    @post("/v1/audit-sdk-migration", {
        responses: {
            '200': {
                content: {
                    "application/json": {
                        schema: {
                            title: "AuditSDKMigrationResponse",
                            description: "Audit SDK Migration Response",
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                asm_id: {type: "number"},
                                title: {type: "string"},
                                description: {type: "string"},
                                status: {type: "string"},
                                created_at: {type: "string"},
                                updated_at: {type: "string"},
                                executed_by: {type: "object"},
                            },
                        },
                    },
                },
            },
        },
        summary: "Create and start SDK migration audit process",
        description: `Creates an audit record for SDK migration and initiates the migration process in the background.

**Key Validations:**
- SDK type must match currently deployed SDK (\`CGW_SDK\` or \`Controller_SDK\`)
- No ongoing migration must exist for the specified SDK type
- Request body must be provided

**Required Fields:** \`sdkType\`, \`title\`
- \`sdkType\`: Either \`"CGW_SDK"\` or \`"Controller_SDK"\`
- \`title\`: Migration title (max 255 characters)

**Optional Fields:**
- \`description\`: Migration description (max 255 characters)
- \`abortMigration\`: Boolean flag to abort migration (default: \`false\`)

**Auto-populated Fields:**
- \`asm_id\`: Auto-generated audit record ID
- \`status\`: Set to \`"ongoing"\` on creation
- \`created_at\`: Current timestamp
- \`updated_at\`: Current timestamp
- \`executed_by\`: Current user details (\`name\`, \`email\`, \`identity_id\`)

**Response:**
Returns the created audit record with all fields populated.

**Behavior:**
- Starts asynchronous migration process in background
- Process completion updates the audit record with final status (\`completed\`/\`failed\`)
- Migration result includes processed entities, venues, and infrastructure

**Error Responses:**
- \`400\`: Body not sent, SDK type mismatch, or migration already in progress
- \`500\`: Internal server error during processing`,
    })
    async create(
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        type: "object",
                        required: ["sdkType", "title"],
                        properties: {
                            sdkType: {type: "string", enum: ["CGW_SDK", "Controller_SDK"]},
                            title: {type: "string", maxLength: 255},
                            description: {type: "string", maxLength: 255},
                            abortMigration: {type: "boolean", default: false},

                        },
                    },
                },
            },
        })
        data: any,
        @inject(UtilBindings.SDK_MIGRATION_UTIL) sdkMigrationUtil: SDKMigrationUtil,

        @inject(UtilBindings.CSDK_MIGRATION_UTIL) cSdkMigrationUtil: CSDKMigrationUtil,
    ): Promise<any> {
        const identId = this.currentUser?.identityId;
        try {
            this.info(`Request Body: ${JSON.stringify(data)}`);
            if (!data) {
                this.error(`Error: No body sent by user ${identId}`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                );
            }
            const _cgwEnabled = data.sdkType === "CGW_SDK";
            if (_cgwEnabled != this.CGW_ENABLED) {
                this.error(`Error: SDK Type Mismatched by user ${identId}`);
                Util.throwCustomError(
                    400,
                    'SDK Type Mismatched',
                    400
                );
            }

            const existingAuditSDK = await this.db.execute(`select * from "audit_sdk_migration" where is_active = true and status = 'ongoing' and sdk_type = $1`, [data.sdkType]);
            if (existingAuditSDK.length > 0) {
                this.error(`Error: SDK Migration already in progress by user ${identId}`);
                Util.throwCustomError(
                    400,
                    'SDK Migration already in progress',
                    400
                );
            }
            const insertQuery = `
            INSERT INTO public.audit_sdk_migration(
                 sdk_type, title, description, status, created_at, updated_at, executed_by)
                VALUES ( $1, $2, $3, $4, $5::TIMESTAMP WITHOUT TIME ZONE, $6::TIMESTAMP WITHOUT TIME ZONE, $7)
                RETURNING *
                ;
            `
            const insertValues = [
                data.sdkType,
                data.title,
                data.description,
                "ongoing",
                new Date().toJSON(),
                new Date().toJSON(),
                JSON.stringify({name: this.currentUser?.userName, email: this.currentUser?.email, identity_id: this.currentUser?.identityId}),
            ]
            this.info(`Inserting audit SDK migration: ${JSON.stringify(insertValues)}`);
             const auditSDK =
             //[{
            //     "asm_id": 43,
            //     "sdk_type": "Controller_SDK",
            //     "title": "First dry run on dev",
            //     "description": "Processed venue data",
            //     "status": "ongoing",
            //     "created_at": "2025-07-31T09:39:42.002Z",
            //     "updated_at": "2025-07-31T09:40:16.082Z",
            //     "is_active": true,
            //     "executed_by": {
            //       "name": "Ajay",
            //       "email": "ajay.kumawat@truminds.com",
            //       "identity_id": "f025cc40-027a-11f0-9da8-f3bb89c43680"
            //     }
            //   }]//
              await this.db.execute(insertQuery, insertValues);
            const startedAt = new Date();

            const finalUpdate = async (res: any) => {
                try {
                    this.info(`[${data.sdkType}] Process completed in ${new Date().getTime() - startedAt.getTime()}ms, message: ${res.message}, error:`, res.error);
                    const status = (() => {
                        if (res.error) {
                            return 'failed';
                        } else if(res?.data?.entity?.failed_entity?.length > 0 || res?.data?.venue?.failed_venue?.length > 0 || res?.data?.infra?.failed_infra?.length > 0) {
                            return 'failed';
                        } else {
                            return 'completed';
                        }
                    })();
                    await this.db.execute(`update "audit_sdk_migration" set status = $1, description = $2, updated_at = $3, completed_at = $4, result = $5 where asm_id = $6`, [status, res.message, JSON.stringify(new Date()), JSON.stringify(new Date()), JSON.stringify(res.data ?? {}), auditSDK[0].asm_id]);
                    return res;
                } catch (error) {
                    this.error(`Error: `, error);
                }
            }
            if (data.sdkType === "CGW_SDK") {
                sdkMigrationUtil.processStart(auditSDK[0],data.sdkType, identId, null,{abortMigration: data.abortMigration ?? false, abortOnFail: data.abortOnFail ?? true})
                .then(finalUpdate)
                .catch((err) => {
                    this.error(`Error: `, err);
                });
            } else {
                cSdkMigrationUtil.processStart(auditSDK[0],data.sdkType, identId, null)
                .then(finalUpdate)
                .catch((err) => {
                    this.error(`Error: `, err);
                });
            }

            return auditSDK[0];
        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }

    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.PLATFORM.MANAGE]}})
    @get("/v1/audit-sdk-migration", {
        responses: {
            '200': {
                content: {
                    "application/json": {
                        schema: {
                            title: "AuditSDKMigrationResponse",
                            description: "Audit SDK Migration Response",
                            type: "array",
                            items: {
                                type: "object",
                                properties: {
                                    asm_id: {type: "number"},
                                    title: {type: "string"},
                                    description: {type: "string"},
                                    status: {type: "string"},
                                    created_at: {type: "string"},
                                    updated_at: {type: "string"},
                                    completed_at: {type: "string"},
                                    executed_by: {type: "object"},
                                },
                            },
                        },
                    },
                },
            },
        },
        summary: "List SDK migration audit records by status",
        description: `Retrieves a list of SDK migration audit records filtered by status and SDK type.

**Key Validations:**
- SDK type must match currently deployed SDK (\`CGW_SDK\` or \`Controller_SDK\`)

**Query Parameters:**
- \`status\`: Filter by migration status (default: \`"ongoing"\`)
  - Values: \`"ongoing"\`, \`"completed"\`, \`"failed"\`, \`"abort"\`
- \`sdkType\`: SDK type to filter by (default: auto-detected from deployment)
  - Values: \`"CGW_SDK"\`, \`"Controller_SDK"\`

**Response:**
Returns an array of up to 1000 audit records ordered by creation date (newest first). Each record includes:
- \`asm_id\`: Unique audit record identifier
- \`title\`: Migration title
- \`description\`: Migration description
- \`status\`: Current migration status
- \`created_at\`: Record creation timestamp
- \`updated_at\`: Last update timestamp
- \`completed_at\`: Completion timestamp (if applicable)
- \`executed_by\`: User who initiated the migration

**Behavior:**
- Only returns active (non-deleted) audit records
- Results are limited to 1000 records
- SDK type defaults to currently deployed SDK if not specified

**Error Responses:**
- \`400\`: SDK type mismatch with deployment
- \`500\`: Internal server error during query`,
    })
    async getAuditSDKMigration(
        @param({
            name: "status",
            in: "query",
            description: "status",
            schema: {type: "string", default: "ongoing", enum: ["ongoing", "completed", "failed", "abort"]},
        })
        status: string,
        @param({
            name: "sdkType",
            in: "query",
            description: "sdkType",
            schema: {type: "string", enum: ["CGW_SDK", "Controller_SDK"]},
        })
        sdkType: string,

    ): Promise<any> {
        const identId = this.currentUser?.identityId;
        try {
            sdkType = sdkType ?? (this.CGW_ENABLED ? "CGW_SDK" : "Controller_SDK");
            status = status ?? "ongoing";
            const _cgwEnabled = sdkType === "CGW_SDK";
            if (_cgwEnabled != this.CGW_ENABLED) {
                this.error(`Error: SDK Type Mismatched by user ${identId}`);
                Util.throwCustomError(
                    400,
                    'SDK Type Mismatched',
                    400
                );
            }
            return this.db.execute(`select * from "audit_sdk_migration" where is_active = true and status = $1 and sdk_type = $2 order by created_at desc limit 1000`, [status, sdkType]);
        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }


    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.PLATFORM.MANAGE]}})
    @get("/v1/audit-sdk-migration/{asmId}", {
        responses: {
            '200': {
                content: {
                    "application/json": {
                        schema: {
                            title: "AuditSDKMigrationResponse",
                            description: "Audit SDK Migration Response",
                            type: "object",
                            properties: {
                                asm_id: {type: "number"},
                                title: {type: "string"},
                                description: {type: "string"},
                                status: {type: "string"},
                                created_at: {type: "string"},
                                updated_at: {type: "string"},
                                completed_at: {type: "string"},
                                executed_by: {type: "object"},
                            },
                        },
                    },
                },
            },
        },
        summary: "Get SDK migration audit record by ID",
        description: `Retrieves a specific SDK migration audit record by its unique identifier.

**Path Parameters:**
- \`asmId\`: Audit SDK Migration ID (number)

**Response:**
Returns a single audit record object containing:
- \`asm_id\`: Unique audit record identifier
- \`title\`: Migration title
- \`description\`: Migration description
- \`status\`: Current migration status (\`ongoing\`/\`completed\`/\`failed\`/\`abort\`)
- \`created_at\`: Record creation timestamp
- \`updated_at\`: Last update timestamp
- \`completed_at\`: Completion timestamp (\`null\` if still ongoing)
- \`executed_by\`: User details who initiated the migration (\`name\`, \`email\`, \`identity_id\`)

**Behavior:**
- Only retrieves active (non-deleted) audit records
- Returns full record details including migration results if completed

**Error Responses:**
- \`404\`: ASM ID not found or record is inactive
- \`500\`: Internal server error during query`,
    })
    async getAuditSDKMigrationById(
        @param({
            name: "asmId",
            in: "path",
            description: "asmId",
            schema: {type: "number"},
        })
        asmId: number,

    ): Promise<any> {
        const identId = this.currentUser?.identityId;
        try {

            const res = await this.db.execute(`select * from "audit_sdk_migration" where is_active = true and asm_id = $1`, [asmId]);
            if (!res || res.length === 0) {
                this.error(`Error: ASM ID ${asmId} not found by user ${identId}`);
                Util.throwCustomError(
                    404,
                    'ASM ID not found',
                    404
                );
            }
            return res[0];
        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    }





    @authenticate({strategy: "auth0-jwt", options: {scopes: [PERMISSION.PLATFORM.MANAGE]}})
    @get("/v1/current-sdk-deployed", {
        responses: {
            '200': {
                content: {
                    "application/json": {
                        schema: {
                            title: "Current SDK Deployed",
                            description: "Current SDK Deployed",
                            type: "string",
                        },
                    },
                },
            },
        },
        summary: "Get currently deployed SDK type",
        description: `Returns the type of SDK currently deployed in the infrastructure service.

**Response:**
Returns a string indicating which SDK version is active:
- \`"CGW_SDK"\`: Cloud Gateway SDK is deployed
- \`"Controller_SDK"\`: Controller Cloud SDK is deployed

**Behavior:**
- Determined by the \`CGW_ENABLED\` environment variable/configuration
- Used to validate SDK migration requests and filter audit records
- No side effects, read-only operation`,
    })
    async getCurrentSDKDeployed(): Promise<string> {
        return this.CGW_ENABLED ? "CGW_SDK" : "Controller_SDK";
    }









}
