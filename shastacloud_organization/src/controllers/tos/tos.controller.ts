import { param, patch, post, get, requestBody, response, del, tags } from "@loopback/rest";
import { BaseLogger } from "../../logging";
import { authenticate, AuthenticationBindings } from '@loopback/authentication';
import { inject } from "@loopback/core";
import { Auth0Bindings, Auth0Tenant, CacheBindings, OrgCache, OrgCacheItem } from "../../components";
import { repository } from "@loopback/repository";
import { UserRepository } from "../../repositories";
import { parse as parseHTML } from 'node-html-parser';
import { Permission } from "@aws-sdk/client-s3";
import { auth } from "firebase-admin";
import { version } from "os";
import { OrgUtility } from "../../services";

 
export enum ContentType {
  TEXT = "text",
  HTML = "html",
  LINK = "link"
}

export enum DeviceType {
    WEBUI = "webui",
    ANDROID = "android",
    IOS = "ios",
}
 
export class ToSController extends BaseLogger {
    constructor(
        @repository(UserRepository) public userRepository: UserRepository,
        @inject(Auth0Bindings.TENANTS) private tenants: Auth0Tenant[],
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true })
        private currentUser: IdentityContext  = {} as IdentityContext,
        @inject(CacheBindings.ORG_CACHE) private orgCache: OrgCache,
        @inject('services.org-utility') private orgUtility: OrgUtility
    ) {
        super({ method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser });
    }

    
    // Helper method to validate HTML content
    private isValidHTML(content: string): boolean {
        if (!content || content.trim() === '') {
            this.error('Empty HTML content provided');
            return false;
        }

        try {
            // Basic checks for HTML structure
            const trimmedContent = content.trim();
            
            // Check for basic HTML structure
            if (!trimmedContent.startsWith('<') || !trimmedContent.endsWith('>')) {
                this.debug('Content missing opening/closing tags');
                return false;
            }
            
            // Try to parse the HTML
            const root = parseHTML(content);
            
            // Check if parsing was successful
            if (!root) {
                this.debug('HTML parsing returned null result');
                return false;
            }
            
            // Check for required DOM functions
            if (typeof root.querySelector !== 'function') {
                this.debug('Parsed HTML missing DOM functions');
                return false;
            }
            
            // Optional: Check for minimum HTML structure
            // For example, requiring at least one HTML element:
            const hasElements = root.childNodes.length > 0;
            if (!hasElements) {
                this.debug('HTML has no child nodes');
                return false;
            }
            
            // Optional: Check for balanced tags
            const openingTags = (content.match(/<[^\/][^>]*>/g) || []).length;
            const closingTags = (content.match(/<\/[^>]+>/g) || []).length;
            if (openingTags !== closingTags) {
                this.debug('HTML has unbalanced tags', { openingTags, closingTags });
                return false;
            }
            
            return true;
        } catch (error) {
            this.error('HTML parsing failed', error);
            return false;
        }
    }

    // JSON schema for ToS response
    static tosResponseSchema = {
        type: 'object',
        properties: {
            content: { 
                type: 'string', 
                default: 'By using this service, you agree to our full terms and conditions. Violations may result in immediate account termination and legal action.' 
            },
            tosVersionId: { 
                type: 'number', 
                default: 18 
            },
            versionNumber: { 
                type: 'string', 
                default: '1.5' 
            },
            mspId: { 
                type: 'number', 
                default: 1232 
            },
            contentType: { 
                type: 'string',
                enum: Object.values(ContentType),
                description: 'Type of content (text, html, or link)',
                default: ContentType.TEXT
            }
        }
    };
 
    // POST /tos
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.TOS.MANAGE] } })
    @post('/tos', {
        responses: {
            '201': {
                description: 'Terms of Service Response',
                content: {
                    'application/json': {
                        schema: ToSController.tosResponseSchema
                    }
                }
            }   
        },
        summary: 'Create Terms of Service',
        description: 'Creates a new Terms of Service (ToS) version for a specified MSP organization. The version Number is text. The contentType must be one of: text, html, link.'
    })
    async create(
        @requestBody({
            content: {
                'text/plain': {
                    schema:  {
                        type: 'string',
                        default: 'By using this service, you agree to our full terms and conditions. Violations may result in immediate account termination and legal action.'
                    },
                },
            },
        })
        tosContent: string,
        @param({
            name: 'versionNumber',
            in: 'query',
            required: true,
            schema: {
                type: 'string'
            },
            description: 'Version number for the Terms of Service'
        }) versionNumber: string,
        @param({
            name: 'mspId',
            in: 'query',
            required: true,
            schema: {
                type: 'number'
            },
            description: 'ID of the MSP organization'
        })
        mspId: number,
        @param({
            name: 'contentType',
            in: 'query',
            required: true,
            schema: {
                type: 'string',
                enum: Object.values(ContentType),
                default: ContentType.TEXT
            },
            description: 'Type of content provided. Possible values: text, html, link'
        })
        contentType: string
    ): Promise<object> {

        
        try {
            this.info(`REQUEST BODY -> Content - ${tosContent}`);
            this.info(`REQUEST QUERY -> Version - ${versionNumber}, MSP ID - ${mspId}, Content Type - ${contentType}`);

            // Handle empty/null request body string
            if (!tosContent || tosContent.trim() === '') {
                this.error('Empty or null ToS content provided');
                Util.throwCustomError(
                    400,
                    ErrorMessage.EMPTY_BODY,
                    ErrorCode.EMPTY_BODY,
                );
            }

            // Validate contentType
            if (!Object.values(ContentType).includes(contentType as ContentType)) {
                this.error('Invalid contentType. Must be one of: text, html, link');
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_CONTENT_TYPE,
                    ErrorCode.INVALID_CONTENT_TYPE,
                )
            }

            // Validate HTML content when contentType is HTML
            if (contentType === ContentType.HTML && !this.isValidHTML(tosContent)) {
                this.error('Invalid HTML content provided');
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_HTML_CONTENT,
                    ErrorCode.INVALID_HTML_CONTENT,
                );
            }

            // Validate URL content when contentType is LINK
            if (contentType === ContentType.LINK) {
                try {
                    new URL(tosContent);
                } catch (e) {
                    this.error('Invalid URL content provided');
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INVALID_URL_CONTENT,
                        ErrorCode.INVALID_URL_CONTENT,
                    );
                }
            }

            // Validate mspId against valid MSP or Shasta orgs
            let resFromCache = await this.orgCache.get(mspId);
            if (!(resFromCache?.orgTypeId === CONSTANT.LEVEL_TYPE.SHASTA.ID || resFromCache?.orgTypeId === CONSTANT.LEVEL_TYPE.MSP.ID)) {
                this.error(`Invalid mspId: ${mspId}. No matching MSP or Shasta organization found.`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_MSP_ID,
                    ErrorCode.INVALID_MSP_ID,
                );
            }
            
            // Check for existing version for the same mspId
            let queryForSameVersionForMSP = `SELECT * FROM public.tos_versions WHERE version_number = $1 AND msp_id = $2`;
            let resForSameVersionForMSP = await this.userRepository.execute(queryForSameVersionForMSP, [versionNumber, mspId]);
            if (resForSameVersionForMSP && resForSameVersionForMSP.length > 0) {
                this.error(`TOS version ${versionNumber} already exists for mspId ${mspId}`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.TOS_VERSION_ALREADY_EXISTS,
                    ErrorCode.TOS_VERSION_ALREADY_EXISTS
                );
            }

            // Begin a transaction to ensure atomicity of operations
            const transaction = await this.userRepository.dataSource.beginTransaction({
                isolationLevel: "READ COMMITTED",
                timeout: 30000
            });

            try {
                // Deactivate any previous ToS entries for this MSP
                const deactivateQuery = `
                    UPDATE public.tos_versions 
                    SET is_active = false, updated_at = NOW() 
                    WHERE msp_id = $1 AND is_active = true
                `;
                await this.userRepository.execute(deactivateQuery, [mspId], { transaction });
                this.info(`Deactivated previous ToS entries for MSP ${mspId}`);
                
                let insertQuery: string;
                let queryParams: any[] = [versionNumber, contentType, tosContent, mspId];

                // Determine if this should be the default ToS based on org type
                if (resFromCache?.orgTypeId === CONSTANT.LEVEL_TYPE.SHASTA.ID) {
                    this.info(`mspId ${mspId} corresponds to Shasta organization, setting as default ToS`);
                    insertQuery = `INSERT INTO public.tos_versions (version_number, content_type, content, msp_id, updated_at, "default", is_active) 
                            VALUES ($1, $2, $3, $4, NOW(), true, true) RETURNING *`;
                } else {
                    // Regular MSP - use default schema value (false) for default, but ensure is_active is true
                    insertQuery = `INSERT INTO public.tos_versions (version_number, content_type, content, msp_id, updated_at, is_active) 
                            VALUES ($1, $2, $3, $4, NOW(), true) RETURNING *`;
                }

                // Insert new TOS version
                let res = await this.userRepository.execute(insertQuery, queryParams, { transaction });
                
                // Commit the transaction
                await transaction.commit();

                const insertedRow = res[0];

                // Log the received data
                this.info('Received TOS request', {
                    tosVersionId: insertedRow.tos_version_id,
                    requestBody: tosContent,
                    versionNumber,
                    mspId,
                    contentType
                });

                return {
                    content: insertedRow.content,
                    tosVersionId: insertedRow.tos_version_id,
                    versionNumber: insertedRow.version_number,
                    mspId: insertedRow.msp_id,
                    contentType: insertedRow.content_type
                };
            } catch (error) {
                // Rollback the transaction on error
                await transaction.rollback();
                throw error;
            }
            
        } catch (e) {
            this.error(`Error: `,e);
            Util.throwInternalError(e);
        }
    }

    // PATCH /tos/{tosVersionId}
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.TOS.MANAGE] } })
    @patch('/tos/{id}', {
        responses: {
            '200': {
                description: 'Terms of Service Update Response',
                content: {
                    'application/json': {
                        schema: ToSController.tosResponseSchema
                    }
                }
            }
        },
        summary: 'Update Terms of Service by ID',
        description: 'Updates the content of an existing Terms of Service (ToS) version identified by its ID. The content type (text, html, link) is validated based on the existing entry. HTML content is checked for valid structure, and link content is validated as a proper URL.'
    })
    async updateToSbyId(
        @param({
            name: 'id',
            in: 'path',
            required: true,
            schema: {
                type: 'number'
            },
            description: 'ID of the ToS version to update'
        }) tosVersionId: number,
        @requestBody({
            content: {
                'text/plain': {
                    schema:  {
                        type: 'string',
                        default: 'By using this service, you agree to our full terms and conditions. Violations may result in immediate account termination and legal action.'
                    },
                },
            },
        })
        tosContent: string

    ): Promise<object> {
        try {
            this.info(`REQUEST BODY -> Content - ${tosContent}`);
            this.info(`REQUEST PARAM -> ToS ID - ${tosVersionId}`);

            // Check if content is empty
            //const hasContent = tosContent !== undefined && tosContent !== null && (typeof tosContent === 'string' ? tosContent.trim() !== '' : true);


            // Check if both content and versionNumber are empty
            if (!tosContent || tosContent.trim() === '') {
                this.error('ToS content is empty, nothing to update');
                Util.throwCustomError(
                    400,
                    ErrorMessage.EMPTY_BODY,
                    ErrorCode.EMPTY_BODY,
                );
            }

            // this query retrieves the current ToS entry and checks for existing version conflicts
            let query = `SELECT * FROM public.tos_versions WHERE tos_version_id = $1`;

            let queryResult = await this.userRepository.execute(query, [tosVersionId]);
            this.info(`Query Result: ${JSON.stringify(queryResult)}`);

            // Handle case where ToS doesn't exist
            if (!queryResult || queryResult.length === 0) {
                this.error(`Terms of Service with ID ${tosVersionId} not found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.TOS_NOT_FOUND,
                    ErrorCode.TOS_NOT_FOUND,
                );
            }

            const currentTos = queryResult[0];

            if (tosContent) {
                const contentType = currentTos.content_type;
                
                // Validate HTML content when contentType is HTML
                if (contentType === ContentType.HTML && !this.isValidHTML(tosContent)) {
                    this.error('Invalid HTML content provided for HTML content type');
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INVALID_HTML_CONTENT_IN_REQUEST,
                        ErrorCode.INVALID_HTML_CONTENT_IN_REQUEST,
                    );
                }

                // Validate URL content when contentType is LINK
                if (contentType === ContentType.LINK) {
                    try {
                        new URL(tosContent);
                    } catch (e) {
                        this.error('Invalid URL content provided for LINK content type');
                        Util.throwCustomError(
                            400,
                            ErrorMessage.INVALID_URL_CONTENT_IN_REQUEST,
                            ErrorCode.INVALID_URL_CONTENT_IN_REQUEST,
                        );
                    }
                }
            }

            const updateQuery = `UPDATE public.tos_versions 
                SET content = $1, updated_at = NOW() 
                WHERE tos_version_id = $2 
                RETURNING *`;
        
            this.info(`Update Query: ${updateQuery}, Parameters: [${tosContent}, ${tosVersionId}]`);

            let res = await this.userRepository.execute(updateQuery, [tosContent, tosVersionId]);
            this.info(`Update query response: ${JSON.stringify(res)}`);
            const updatedRow = res.rows[0];

            this.info('Updated TOS', {
                tosVersionId: updatedRow.tos_version_id,
                requestBody: updatedRow.content,
                versionNumber: updatedRow.version_number,
                mspId: updatedRow.msp_id,
                contentType: updatedRow.content_type
            }); 
            
            return {
                content: updatedRow.content,
                tosVersionId: updatedRow.tos_version_id,
                versionNumber: updatedRow.version_number,
                mspId: updatedRow.msp_id,
                contentType: updatedRow.content_type
            };

        } catch (e) {
            this.error(`Error: `,e);
            Util.throwInternalError(e);
        }
    }

    // POST /tos/accept
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.TOS.VIEW] } })
    @tags("APIs")
    @post('/tos/accept', {
        responses: {
            '201': {
                description: 'Accept Terms of Service Response',
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            properties: {
                                tosVersionId: { type: 'number', default: 18 },
                                identityId: { type: 'string', default: '4a3d3g90-eaaa-9588ec509792' },
                                acceptedAt: { type: 'string', default: "2025-07-31T23:59:59Z" },
                                device: { type: 'string', default: DeviceType.WEBUI }
                            }
                        }
                    }
                }
            }
        },
        summary: 'Accept Terms of Service',
        description: 'Records the acceptance of a specific Terms of Service (ToS) version by the authenticated user. Validates that the ToS version exists, is applicable to the user\'s organization, and has not already been accepted by the user. The device parameter indicates the platform from which the ToS was accepted (webui, android, ios).'
    })
    async acceptToS(
        @requestBody({
            content: {
                'application/json': {
                    schema: {
                        type: 'object',
                        properties: {
                            tosVersionId: { type: 'number', default: 18 },
                            device: { type: 'string',
                                enum: Object.values(DeviceType),
                                default: DeviceType.WEBUI,
                                description: 'Device from which the ToS was accepted (webui, android, ios)',
                                example: DeviceType.WEBUI

                            }
                        },
                        required: ['tosVersionId']
                    }
                }
            }
        }) acceptanceRequestBody: { tosVersionId: number, device: DeviceType }
    ): Promise<object> {

        try {
            this.info(`REQUEST BODY -> ToS Version ID - ${acceptanceRequestBody.tosVersionId}, Device - ${acceptanceRequestBody.device}`);
            
            const identityId = this.currentUser.identityId;
            const tosVersionId = acceptanceRequestBody.tosVersionId;
            const device = acceptanceRequestBody.device;
            const orgId = this.currentUser.defaultOrgId;

            if (this.currentUser.isShasta) {
                this.error(`Shasta employees do not need to accept ToS`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.TOS_ACCEPTANCE_NOT_REQUIRED,
                    ErrorCode.TOS_ACCEPTANCE_NOT_REQUIRED
                );
            }

            const queryForTosCapability = `select * from public."Organization" where (capabilities->'tos'->>'ok')::boolean = true AND org_id = $1 AND is_active = true;`
            const resForTosCapability = await this.userRepository.execute(queryForTosCapability, [orgId]);
            if (!resForTosCapability || resForTosCapability.length === 0) {
                this.error(`Organization with ID ${orgId} does not have ToS capability enabled`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.TOS_CAPABILITY_NOT_ENABLED,
                    ErrorCode.TOS_CAPABILITY_NOT_ENABLED
                );
            }

            // Verify if tosVersionId already exists in acceptance table
            const checkExistingQuery = `SELECT * FROM public.identity_tos_acceptance WHERE tos_version_id = $1 AND identity_id = $2 AND is_active = true`;
            const existingAcceptance = await this.userRepository.execute(checkExistingQuery, [tosVersionId, identityId]);
            if (existingAcceptance && existingAcceptance.length > 0) {
                this.error(`User ${identityId} has already accepted ToS version ${tosVersionId}`);
                Util.throwCustomError(
                    409, // 409 conflict error
                    ErrorMessage.TOS_ALREADY_ACCEPTED,
                    ErrorCode.TOS_ALREADY_ACCEPTED
                );
            }


            // Verify that the ToS version exists
            const tosQuery = `SELECT * FROM public.tos_versions WHERE tos_version_id = $1 AND is_active = true`;
            const tosResult = await this.userRepository.execute(tosQuery, [tosVersionId]);
            
            if (!tosResult || tosResult.length === 0) {
                this.error(`Terms of Service with ID ${tosVersionId} not found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.TOS_NOT_FOUND,
                    ErrorCode.TOS_NOT_FOUND
                );
            }

            // Get the MSP ID from the ToS version
            const tosMspId = tosResult[0].msp_id;

            const userMspId = resForTosCapability[0].msp_id;
            const userTopMspId = resForTosCapability[0].top_msp_id;
            const isDirectMspToS = tosMspId === userMspId;
            const isTopMspToS = tosMspId === userTopMspId;
            const isDefaultToS = tosResult[0].default === true;
            
            if (!isDirectMspToS && !isTopMspToS && !isDefaultToS) {
                this.error(`ToS version ${tosVersionId} (MSP: ${tosMspId}) is not applicable to user with MSP ${userMspId} and top MSP ${userTopMspId}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.TOS_NOT_APPLICABLE,
                    ErrorCode.TOS_NOT_APPLICABLE
                );
            }

            // Insert new acceptance record
            const insertQuery = `
                INSERT INTO public.identity_tos_acceptance (tos_version_id, identity_id, device, accepted_at, is_active)
                VALUES ($1, $2, $3, NOW(), true)
                RETURNING *
            `;
            // Use the device value if provided, otherwise use DEFAULT keyword to let DB handle default value
            const deviceParam = acceptanceRequestBody.device || null; // ensuring undefined becomes null

            this.info(`Insert Query for POST /tos/accept: ${insertQuery}, Parameters: [${tosVersionId}, ${identityId}, ${deviceParam}]`);

            const insertResult = await this.userRepository.execute(insertQuery, [tosVersionId, identityId, deviceParam]);
            
            this.info(`New ToS acceptance recorded for user ${identityId}`);
            this.info('Acceptance Details', {
                tosVersionId: insertResult[0].tos_version_id,
                identityId: insertResult[0].identity_id,
                acceptedAt: insertResult[0].accepted_at,
                device: insertResult[0].device
            });
            
            return {
                tosVersionId: insertResult[0].tos_version_id,
                identityId: insertResult[0].identity_id,
                acceptedAt: insertResult[0].accepted_at,
                device: insertResult[0].device
            };  

        } catch (e) {
            this.error(`Error: `,e);
            Util.throwInternalError(e);
        }
    }

    
    // GET /tos
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.TOS.VIEW] } })
    //@authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.IDENTITY.MANAGE] } })
    @tags("APIs")
    @get('/tos', {
        responses: {
            '200': {
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            properties: {
                                accepted: { type: 'boolean', default: false },
                                acceptedAt: { type: 'string', nullable: true, default: null },
                                device: { type: 'string', nullable: true, default: null },
                                tos: {
                                    type: 'object',
                                    nullable: true,
                                    properties: {
                                        tosVersionId: { type: 'number', default: 51 },
                                        versionNumber: { type: 'string', default: '1.2' },
                                        contentType: { 
                                            type: 'string',
                                            enum: Object.values(ContentType),
                                            default: ContentType.TEXT
                                        },
                                        content: { type: 'string', default: 'Terms of service content here' },
                                        createdAt: { type: 'string', default: '2025-07-31T23:59:59Z' },
                                        updatedAt: { type: 'string', default: '2025-07-31T23:59:59Z' },
                                        mspId: { type: 'number', nullable: true, default: null },
                                        default: { type: 'boolean', default: false }
                                    }
                                }
                            }
                        }

                    }
                },
                description: 'Get Terms of Service Status'
            }
        },
        summary: 'Get Terms of Service Status',
        description: `Retrieves the current Terms of Service (ToS) acceptance status for the authenticated user. This includes information about whether the user has accepted the ToS, when they accepted it, the device they used, and the details of the ToS document itself.`
    })
    async getToSStatus(): Promise<object> {
        try {

            const identityId = this.currentUser.identityId;
            const orgId = this.currentUser.defaultOrgId;
            const orgTypeId = this.currentUser.orgTypeId;

            this.info(`Getting ToS status for identity ${identityId} in organization ${orgId}`);

            // If user is a Shasta employee, ToS acceptance is not required
            if (this.currentUser.isShasta) {
                this.info(`User ${identityId} is a Shasta employee, ToS acceptance not required`);
                return {
                    accepted: true,
                    acceptedAt: null,
                    device: null,
                    tos: null
                };
            }

            // Getting details of the organization and then checking if the organization has ToS capability enabled
            const orgQuery = `SELECT org_id, capabilities, msp_id AS "mspId", top_msp_id AS "topMspId", is_active FROM public."Organization" WHERE org_id = $1 AND is_active = true`;
            const orgResult = await this.userRepository.execute(orgQuery, [orgId]);
            
            if (!orgResult || orgResult.length === 0) {
                this.error(`Organization ${orgId} not found or not active`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND
                );
            }
            const org = orgResult[0];
            const tosEnabled = org.capabilities?.tos?.ok === true;


            // If ToS is not enabled for the organization, return accepted: true with null details
            if (!tosEnabled) { 
                this.info(`Organization ${orgId} does not have ToS capability enabled`);
                return {
                    accepted: true,
                    acceptedAt: null,
                    device: null,
                    tos: null
                };
            }

            // Get the MSPId and topMSPId from the organization
            const mspId = org.mspId;
            const topMspId = org.topMspId;

            // Find the applicable ToS version
            // Priority order: direct MSP -> top MSP -> default (Shasta)
            const tosQuery = `
                SELECT * FROM public.tos_versions 
                WHERE (msp_id = $1 OR msp_id = $2 OR "default" = true)
                AND is_active = true
                ORDER BY 
                    CASE 
                        WHEN msp_id = $1 THEN 1 
                        WHEN msp_id = $2 THEN 2 
                        ELSE 3 
                    END,
                    created_at DESC
                LIMIT 1
            `;

            const tosResult = await this.userRepository.execute(tosQuery, [mspId, topMspId]);

            this.info(`queryResult for applicable ToS: ${JSON.stringify(tosResult)}`);

            // No applicable ToS found
            if (!tosResult || tosResult.length === 0) {
                this.error(`No active ToS version found for user's MSP ${mspId} or top MSP ${topMspId}`);
                return {
                    accepted: true,
                    acceptedAt: null,
                    device: null,
                    tos: null
                };
            }

            const applicableToS = tosResult[0];
        
            // Check if user has already accepted this version of ToS
            const acceptanceQuery = `
                SELECT * FROM public.identity_tos_acceptance 
                WHERE tos_version_id = $1 AND identity_id = $2 AND is_active = true
                ORDER BY accepted_at DESC
                LIMIT 1
            `;

            const acceptanceResult = await this.userRepository.execute(
                acceptanceQuery, 
                [applicableToS.tos_version_id, identityId]
            );
            this.info(`Acceptance query result: ${JSON.stringify(acceptanceResult)}`);

            if (acceptanceResult && acceptanceResult.length > 0) {
                const acceptance = acceptanceResult[0];
                this.info(`User ${identityId} has already accepted ToS version ${applicableToS.tos_version_id}`);
                return {
                    accepted: true,
                    acceptedAt: acceptance.accepted_at,
                    device: acceptance.device,
                    tos: {
                        tosVersionId: applicableToS.tos_version_id,
                        versionNumber: applicableToS.version_number,
                        contentType: applicableToS.content_type,
                        content: applicableToS.content,
                        createdAt: applicableToS.created_at,
                        updatedAt: applicableToS.updated_at,
                        mspId: applicableToS.msp_id,
                        default: applicableToS.default
                    }
                };
            } else {
                // User needs to accept the ToS - return false with ToS details
                this.info(`User ${identityId} has NOT accepted ToS version ${applicableToS.tos_version_id}`);
                this.info(`RETURNING ToS details for acceptance`, {
                    tosVersionId: applicableToS.tos_version_id,
                    versionNumber: applicableToS.version_number,
                    contentType: applicableToS.content_type,
                    content: applicableToS.content,
                    createdAt: applicableToS.created_at,
                    updatedAt: applicableToS.updated_at,
                    mspId: applicableToS.msp_id,
                    default: applicableToS.default
                });
                return {
                    accepted: false,
                    acceptedAt: null,
                    device: null,
                    tos: {
                        tosVersionId: applicableToS.tos_version_id,
                        versionNumber: applicableToS.version_number,
                        contentType: applicableToS.content_type,
                        content: applicableToS.content,
                        createdAt: applicableToS.created_at,
                        updatedAt: applicableToS.updated_at,
                        mspId: applicableToS.msp_id,
                        default: applicableToS.default
                    }
                };
            }

        } catch(e) {
            this.error(`Error: `,e);
            Util.throwInternalError(e);
        }
    }
      
    // GET /organization/{id}/tos
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.TOS.VIEW] } })
    @tags("APIs")
    @get('/organization/{id}/tos', {
        responses: {
            '200': {
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            properties: {
                                tosVersionId: { type: 'number', default: 51 },
                                versionNumber: { type: 'string', default: '1.2' },
                                contentType: { 
                                    type: 'string',
                                    enum: Object.values(ContentType),
                                    default: ContentType.TEXT
                                },
                                content: { type: 'string', default: 'Terms of service content here' },
                                createdAt: { type: 'string', default: '2025-07-31T23:59:59Z' },
                                mspId: { type: 'number', nullable: true, default: null },
                                default: { type: 'boolean', default: false }
                            }
                        }
                    }
                },
                description: 'Get Terms of Service for Organization by ID'
            }
        },
        summary: 'Get Terms of Service for Organization by ID',
        description: `Retrieves the applicable Terms of Service (ToS) for a specified organization by its ID. The ToS is determined based on the organization's MSP affiliation and follows a priority order: direct MSP ToS, top-level MSP ToS, and finally the default Shasta ToS. If the organization does not have the ToS capability enabled, null values are returned for all ToS fields.`
    })
    async getToSForOrganization(
        @param({
            name: 'id',
            in: 'path',
            required: true,
            schema: {
                type: 'number'
            },
            description: 'ID of the organization'
        }) orgId: number
    ): Promise<object> {
        try {
            this.info(`Getting ToS for organization ${orgId}`);

            // Verify user has access to this organization
            await this.orgUtility.verifyParent(orgId, false);

            // Get the organization details to check ToS capability
            const orgQuery = `SELECT org_id, capabilities, msp_id AS "mspId", top_msp_id AS "topMspId", is_active FROM public."Organization" WHERE org_id = $1 AND is_active = true`;
            const orgResult = await this.userRepository.execute(orgQuery, [orgId]);
            
            if (!orgResult || orgResult.length === 0) {
                this.error(`Organization ${orgId} not found or not active`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND
                );
            }
            const org = orgResult[0];
            const tosEnabled = org.capabilities?.tos?.ok === true;

            // If ToS is not enabled for the organization, return null ToS
            if (!tosEnabled) { 
                this.info(`Organization ${orgId} does not have ToS capability enabled`);
                return {
                    tosVersionId: null,
                    versionNumber: null,
                    contentType: null,
                    content: null,
                    createdAt: null,
                    mspId: null,
                    default: null
                };
            }

            // Get the MSPId and topMSPId from the organization
            const mspId = org.mspId;
            const topMspId = org.topMspId;

            // Find the applicable ToS version using the priority order:
            // direct MSP -> top MSP -> default (Shasta)
            const tosQuery = `
                SELECT tos_version_id, version_number, content_type, content, created_at, msp_id, "default"
                FROM public.tos_versions 
                WHERE (msp_id = $1 OR msp_id = $2 OR "default" = true)
                AND is_active = true
                ORDER BY 
                    CASE 
                        WHEN msp_id = $1 THEN 1 
                        WHEN msp_id = $2 THEN 2 
                        ELSE 3 
                    END,
                    created_at DESC
                LIMIT 1
            `;

            const tosResult = await this.userRepository.execute(tosQuery, [mspId, topMspId]);
            
            this.info(`queryResult for applicable ToS: ${JSON.stringify(tosResult)}`);  

            // No applicable ToS found
            if (!tosResult || tosResult.length === 0) {
                this.error(`No active ToS version found for organization's MSP ${mspId} or top MSP ${topMspId}`);
                return {
                    tosVersionId: null,
                    versionNumber: null,
                    contentType: null,
                    content: null,
                    createdAt: null,
                    mspId: null,
                    default: null
                };
            }

            const applicableToS = tosResult[0];

            this.info(`RETURNING ToS details for organization ${orgId}`, {
                tosVersionId: applicableToS.tos_version_id,
                versionNumber: applicableToS.version_number,
                contentType: applicableToS.content_type,
                content: applicableToS.content,
                createdAt: applicableToS.created_at,
                mspId: applicableToS.msp_id,
                default: applicableToS.default
            });

            return {
                tosVersionId: applicableToS.tos_version_id,
                versionNumber: applicableToS.version_number,
                contentType: applicableToS.content_type,
                content: applicableToS.content,
                createdAt: applicableToS.created_at,
                mspId: applicableToS.msp_id,
                default: applicableToS.default
            };

        } catch(e) {
            this.error(`Error: `,e);
            Util.throwInternalError(e);
        }
    }

    // DELETE /tos/{tosVersionId}
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.TOS.MANAGE] } })
    @del('/tos/{id}', {
        responses: {
            '204': {
                description: 'Terms of Service Deletion Response - No Content'
            }
        },
        summary: 'Delete Terms of Service by ID',
        description: 'Performs a soft delete of a specific Terms of Service (ToS) version identified by its ID.'
    })
    async deleteToSbyId(
        @param({
            name: 'id',
            in: 'path',
            required: true,
            schema: {
                type: 'number'
            },
            description: 'ID of the Terms of Service to deactivate'
        }) tosVersionId: number
    ): Promise<void> {
        try {
            this.info(`Request Param -> ToS ID - ${tosVersionId}`);

            // Retrieve the ToS entry to check its details
            const tosInfoQuery = `SELECT * from public.tos_versions WHERE tos_version_id = $1 AND is_active = true`;
            this.info(`ToS Info Query: ${tosInfoQuery}, Parameters: [${tosVersionId}]`);

            const tosInfo = await this.userRepository.execute(tosInfoQuery, [tosVersionId]);
        
            if (!tosInfo || tosInfo.length === 0) {
                this.error(`Terms of Service with ID ${tosVersionId} not found or already inactive`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.TOS_NOT_FOUND,
                    ErrorCode.TOS_NOT_FOUND
                );
            }

            const tosData = tosInfo[0];
            console.log(`TOS Data: ${JSON.stringify(tosData)}`);
            const orgId = tosData.msp_id;

            // Verify user has access to this organization
            await this.orgUtility.verifyParent(orgId, false);

            // Begin a transaction to ensure atomicity of operations
            const transaction = await this.userRepository.dataSource.beginTransaction({
                isolationLevel: "READ COMMITTED",
                timeout: 30000
            });

            try {
                // Perform the soft delete by marking the ToS as inactive
                const deactivateQuery = `UPDATE public.tos_versions SET is_active = false, updated_at = NOW() WHERE tos_version_id = $1`;
                this.info(`Deactivate Query: ${deactivateQuery}, Parameters: [${tosVersionId}]`);
                await this.userRepository.execute(deactivateQuery, [tosVersionId], { transaction });

                // Perform soft delete on all related acceptance records
                const deactivateAcceptanceQuery = `UPDATE public.identity_tos_acceptance SET is_active = false WHERE tos_version_id = $1 AND is_active = true`;
                this.info(`Deactivate Acceptance Query: ${deactivateAcceptanceQuery}, Parameters: [${tosVersionId}]`);
                await this.userRepository.execute(deactivateAcceptanceQuery, [tosVersionId], { transaction });

                // Commit the transaction after both queries succeed
                await transaction.commit();

                this.info(`Successfully deactivated Terms of Service with ID ${tosVersionId}`);

            
            } catch (error) {
                // Rollback the transaction on error
                await transaction.rollback();
                throw error;
            }
        

        } catch (e) {
            this.error(`Error: `,e);
            Util.throwInternalError(e);
        }
    }
}