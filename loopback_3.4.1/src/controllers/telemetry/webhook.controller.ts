import { authenticate, AuthenticationBindings } from "@loopback/authentication"
import { inject } from "@loopback/core"
import { repository } from "@loopback/repository"
import { get, post, put, param, Request, response, RestBindings, requestBody, tags } from '@loopback/rest';
import { DbDataSource } from "../../datasources"
import { BaseLogger } from "../../logging"
import { OrganizationRepository } from "../../repositories"
import { OrgUtility } from "../../services"
import { WebhookMasterDBRepository } from "../../repositories/webhook.repository";
import { Webhook, webhookProperty, webhooktrendProperty } from "../../models";
import { freqOneDay, freqMultiDay } from "../../constants";
import { restrictURLs } from "../../global";
import { OrgGraphQueryBuilder } from "../../services/datagrid/graph-queries";
import { APIBaseClient, APIClientBindings, KafkaBindings, KafkaProducerHandler, RedisBindings, RedisClientHandler, WebhookBindings, WebhookManager } from "../../components";
import { TEST_API_TIMEOUT } from "../../util/error";

export class WebhookController extends BaseLogger {
    constructor(
        @repository(WebhookMasterDBRepository) public webhookRepository: WebhookMasterDBRepository,
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject(APIClientBindings.BASE_CLIENT) private apiClient: APIBaseClient,
        @inject('services.org-graph-query-builder') private orgGraphQuery: OrgGraphQueryBuilder,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
        @inject(RedisBindings.CLIENT_HANDLER) private RedisClient: RedisClientHandler,
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }


    isValidHttpUrl = (string: string) => {
        try {
            
            const newUrl = new URL(string);
            if(string){
                let givenUrl = string.toLocaleLowerCase();
                const _urls = restrictURLs.filter((it: string) => givenUrl.includes(it));
                //console.log(_urls);
                for(let i = 0; i < _urls.length; i++){
                    givenUrl =  givenUrl.replace('https://','')
                    givenUrl = givenUrl.replace('http://','')
                    //console.log(givenUrl);
                    if(givenUrl.indexOf(_urls[i]) == 0){
                        return false;
                    }
                }
                
            }
            return newUrl.protocol === 'http:' || newUrl.protocol === 'https:';
        } catch (err) {
            
            return false;
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INTEGRATION.VIEW] }
    })
    @get('/webhook', {
        summary: 'Get webhook configuration for organization',
        description: `Returns the active webhook configuration for the organization's MSP, including endpoint URL, request type, headers, and event subscriptions.

**Purpose:**
- Retrieve webhook integration settings for the organization
- Display current webhook configuration in admin dashboards
- Verify webhook setup and event preferences
- Support webhook management workflows

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization or parent organization
- Business admin users are not permitted to access webhook configurations
- Webhook is retrieved from the MSP level (not directly from child organizations)

**Query Parameters:**
- \`orgId\` (number, required): Organization ID (minimum: 1)

**Response:**
- Returns webhook configuration object with properties defined by \`webhookProperty\` schema
- Fields include: \`webhookId\`, \`orgId\`, \`enabled\`, \`requestType\`, \`url\`, \`headers\`, \`portEvents\`, \`rateLimit\`
- Returns \`null\` if no webhook configured and organization is MSP, Business, or Virtual Warehouse type

**Behavior:**
- Organization validation: queries \`Organization\` table for \`orgId\`, \`isActive\`, \`orgTypeId\`, \`mspId\`
- Access validated through \`verifyParent\` check
- Business admin restriction: throws error if \`currentUser.isBusinessAdmin\` is \`true\`
- Webhook retrieval:
  - Searches for webhook by \`orgRes.mspId\` (MSP organization ID)
  - Returns \`null\` for MSP/Business/Virtual Warehouse orgs without webhook (not an error)
  - Throws error for other organization types without webhook
- Webhook configurations are stored at MSP level and inherited by child organizations

**Error Responses:**
- \`404\`: Organization not found or webhook not found (for non-MSP/Business/VirtualWarehouse orgs)
- \`403\`: Business admin access denied
- \`500\`: Internal server error`,
        responses: {
            '200': {
                description: 'get webhook for organization',
                content: {
                    'application/json': {
                        schema: {
                            title: 'Webhook',
                            description: 'Webhook details for organization',
                            type: 'object',
                            properties: webhookProperty
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
    async getWebhook(
        @param({
            name: 'orgId',
            in: 'query',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        orgId: number,

    ): Promise<any | null> {
        try {

            const orgRes = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true }, fields:['orgId','orgTypeId','mspId'] });
            if (!orgRes) {
                this.error(`getWebhook: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }
            if(this.currentUser.isBusinessAdmin){
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            const validateOrg = await this.orgUtil.verifyParent(orgId);

            const res: any = await this.webhookRepository.findOne({ where: { orgId: orgRes?.mspId } });
            if (!res) {
                if([CONSTANT.LEVEL_TYPE.MSP.ID, CONSTANT.LEVEL_TYPE.BUSINESS.ID, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes(orgRes?.orgTypeId!)){
                    return null;
                }
                this.error(`getWebhook: orgID: ${orgId}, ${ErrorMessage.WEBHOOK_NOT_FOUND}`);
                Util.throwCustomError(404, ErrorMessage.WEBHOOK_NOT_FOUND, ErrorCode.WEBHOOK_NOT_FOUND);
                return;
            }
            return res;

        } catch (error: any) {
            this.error(` getWebhook: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INTEGRATION.MANAGE] }
    })
    @post('/webhook', {
        summary: 'Create webhook configuration for organization',
        description: `Creates a new webhook integration for an organization to receive real-time event notifications via HTTP callbacks.

**Purpose:**
- Register webhook endpoint to receive event notifications
- Configure HTTP request method, headers, and event subscriptions
- Enable real-time integration with external systems
- Initialize webhook consumer for Kafka event processing

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization or parent organization
- Business admin users are not permitted to create webhooks
- Shasta-level organizations cannot have webhooks configured
- \`requestType\` must be \`POST\` or \`PUT\` (case-insensitive)
- \`url\` must be a valid HTTP/HTTPS URL
- URL cannot point to restricted internal domains (localhost, private IPs, etc.)
- Webhook must not already exist for the MSP organization

**Auto-populated Fields:**
- \`rateLimit\`: Automatically set to \`CONSTANT.WEBHOOK.RATE_LIMIT\` (cannot be provided in request)
- \`orgId\`: Automatically set to MSP organization ID (\`orgRes.mspId\`) regardless of input

**Required Fields:**
- \`enabled\` (boolean): Whether webhook is active
- \`requestType\` (string): HTTP method (\`POST\` or \`PUT\`)
- \`url\` (string): Webhook endpoint URL
- \`headers\` (object): HTTP headers to include in webhook requests
- \`orgId\` (number): Organization ID (will be converted to MSP ID)
- \`portEvents\` (array): Event types to subscribe to

**Response:**
- Returns created webhook object with all fields including auto-populated \`webhookId\` and \`rateLimit\`
- Properties defined by \`webhookProperty\` schema

**Behavior:**
- Organization validation: queries \`Organization\` table for \`orgId\`, \`isActive\`, \`orgTypeId\`, \`mspId\`
- Access validated through \`verifyParent\` check
- Business admin restriction: throws error if \`currentUser.isBusinessAdmin\` is \`true\`
- Request type normalization: converts \`requestType\` to lowercase
- URL validation:
  - Checks valid HTTP/HTTPS protocol using \`new URL()\`
  - Validates against \`restrictURLs\` list (blocks localhost, 127.0.0.1, 192.168.x.x, 10.x.x.x, etc.)
  - Strips protocol and checks if restricted URL appears at start of hostname
- Shasta org restriction: throws error if \`orgTypeId == CONSTANT.LEVEL_TYPE.SHASTA.ID\`
- MSP-level storage:
  - Replaces \`orgId\` with \`orgRes.mspId\` to store webhook at MSP level
  - Child organizations inherit webhook from MSP
- Duplicate check: queries for existing webhook by MSP \`orgId\`
- Rate limit initialization: sets \`rateLimit\` to system constant
- Post-creation actions:
  - Creates webhook record in database
  - Calls \`webhookManager.addNewConsumer(orgId)\` to initialize Kafka consumer
  - Consumer listens for events and triggers webhook callbacks
- Unique constraint handling: catches PostgreSQL error code \`23505\` and returns appropriate conflict error

**Error Responses:**
- \`400\`: Request body not sent, invalid request type, or invalid URL
- \`403\`: Business admin access denied or Shasta organization attempt
- \`404\`: Organization not found
- \`409\`: Webhook already exists for this organization
- \`500\`: Internal server error or database constraint violation`,
        responses: {
            '201': {
                description: 'create webhook for organization',
                content: {
                    'application/json': {
                        schema: {
                            title: 'Webhook',
                            description: 'Webhook details for organization',
                            type: 'object',
                            properties: webhookProperty
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
    async createWebhook(
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "WebhookRequest",
                        type: "object",
                        required: ["enabled", "requestType", "url", "headers", "orgId", "portEvents"],
                        properties: Util._objectWithoutProperties(webhookProperty, ['webhookId', 'rateLimit'])
                    },
                },
            },
        })
        data: Omit<Webhook, "orgId">,
        @inject(WebhookBindings.WEBHOOK_MANAGER) webhookManager: WebhookManager,

    ): Promise<any | null> {
        try {
            this.info(`createWebhook: Request Body: ${JSON.stringify(data)}`);

            if(this.currentUser.isBusinessAdmin){
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            if (!data) {
                this.error('createWebhook: Request body not sent');
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }
            data.requestType = data.requestType?.toLowerCase();
            if (data.requestType != 'put' && data.requestType != 'post') {
                this.error(`createWebhook: Request type not supported: ${data.requestType}`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.WEBHOOK_INVALID_REQUEST_TYPE,
                    ErrorCode.WEBHOOK_INVALID_REQUEST_TYPE,
                )
            }
            if (!this.isValidHttpUrl(data.url)) {
                this.error(`createWebhook: Invalid url received: ${data.url}`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.WEBHOOK_INVALID_URL,
                    ErrorCode.WEBHOOK_INVALID_URL,
                )
            }
            let orgId = data.orgId
            const orgRes = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true }, fields: ["orgId", "orgTypeId","mspId"] });
            if (!orgRes) {
                this.error(`createWebhook: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(orgId);
            this.debug(`createWebhook: orgID: ${orgId} ValidateOrg Result: ${JSON.stringify(validateOrg)}`)
            // if(this.currentUser.isMSPAdmin && this.currentUser.permissionId != orgId){
            //     Util.throwCustomError(403, ErrorMessage.WEBHOOK_NOT_CONFIGURED, ErrorCode.WEBHOOK_NOT_CONFIGURED)
            // }
            if (orgRes?.orgTypeId == CONSTANT.LEVEL_TYPE.SHASTA.ID) {
                this.error(`createWebhook: orgID: ${orgId}, ${ErrorMessage.WEBHOOK_CONFIGURED}`);
                Util.throwCustomError(403, ErrorMessage.WEBHOOK_CONFIGURED, ErrorCode.WEBHOOK_CONFIGURED);
            }
            data = {...data,orgId: orgRes?.mspId}
            orgId = orgRes?.mspId;
            const res: any = await this.webhookRepository.findOne({ where: { orgId: orgId } });
            if (res) {
                this.error(`createWebhook: orgID: ${orgId}, ${ErrorMessage.WEBHOOK_EXISTS}`);
                Util.throwCustomError(409, ErrorMessage.WEBHOOK_EXISTS, ErrorCode.WEBHOOK_EXISTS);
                return;
            }
            data.rateLimit = CONSTANT.WEBHOOK.RATE_LIMIT;
            try {
                const response = await this.webhookRepository.create(data);
                await webhookManager.addNewConsumer(orgId);
                return response;
            } catch (e) {
                this.error(`createWebhook: Error creating webhook: `,e);
                let code = Util.extractErrorCode(e)
                if (code == '23505') {
                    Util.throwCustomError(409, ErrorMessage.WEBHOOK_EXISTS, ErrorCode.WEBHOOK_EXISTS);
                }
                throw e;
            }


        } catch (error: any) {
            this.error(`createWebhook: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INTEGRATION.MANAGE] }
    })
    @put('/webhook/{id}', {
        summary: 'Update webhook configuration by ID',
        description: `Updates an existing webhook configuration's endpoint URL, request type, headers, enabled status, or event subscriptions.

**Purpose:**
- Modify webhook integration settings
- Enable or disable webhook without deleting configuration
- Update endpoint URL or authentication headers
- Change event subscriptions (\`portEvents\`)
- Clear webhook queue when re-enabling after being disabled

**Key Validations:**
- Webhook must exist with the specified ID
- User must have access to the webhook's organization
- Business admin users are not permitted to update webhooks
- At least one field must be provided in the request body
- \`requestType\` must be \`POST\` or \`PUT\` if provided (case-insensitive)
- \`url\` must be a valid HTTP/HTTPS URL if provided
- URL cannot point to restricted internal domains if provided

**Path Parameters:**
- \`id\` (number, required): Webhook ID (minimum: 1)

**Request Body Properties (all optional):**
- \`enabled\` (boolean): Enable or disable webhook
- \`requestType\` (string): HTTP method (\`POST\` or \`PUT\`)
- \`url\` (string): Webhook endpoint URL
- \`headers\` (object): HTTP headers for webhook requests
- \`portEvents\` (array): Event types to subscribe to

**Response:**
- Returns merged webhook object with updated fields
- Contains both existing and newly updated properties
- Properties defined by \`webhookProperty\` schema

**Behavior:**
- Business admin restriction: throws error if \`currentUser.isBusinessAdmin\` is \`true\`
- Empty body validation: throws error if request body is empty object
- Request type normalization: converts \`requestType\` to lowercase if provided
- URL validation (if provided):
  - Checks valid HTTP/HTTPS protocol using \`new URL()\`
  - Validates against \`restrictURLs\` list (blocks localhost, private IPs, etc.)
- Webhook existence check: queries by \`webhookId\`
- Access validated through \`verifyParent\` check on webhook's \`orgId\`
- Enabled status change handling:
  - Detects if \`enabled\` field is being changed (\`data.enabled != undefined && res.enabled != data.enabled\`)
  - When enabling webhook (\`data.enabled = true\`):
    - Deletes Redis key \`webhook_event_queue_{orgId}\` to clear queue limit tracking
    - Allows fresh start for event processing
  - When disabling webhook:
    - Queued events are preserved but not processed
- Update operation: calls \`webhookRepository.updateById(id, data)\` with partial update
- Kafka notification (when \`enabled\` status changes):
  - Sends message to \`KAFKA.TOPIC.SESSION\` topic
  - Message category: \`KAFKA.CATEGORY.WEBHOOK_ORG_SESSION\`
  - Payload includes \`orgId\` and new \`enabled\` status
  - Notifies other services/instances of webhook status change
- Returns merged object: \`{...res, ...data}\` combining existing and updated fields

**Error Responses:**
- \`400\`: Request body not sent, invalid request type, or invalid URL
- \`403\`: Business admin access denied or organization access denied
- \`404\`: Webhook not found
- \`422\`: Empty request body (no fields to update)
- \`500\`: Internal server error, Redis operation failure, or Kafka publish failure`,
        responses: {
            '201': {
                description: 'create webhook for organization',
                content: {
                    'application/json': {
                        schema: {
                            title: 'Webhook',
                            description: 'Webhook details for organization',
                            type: 'object',
                            properties: webhookProperty
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
    async updateWebhook(
        @param({
            name: 'id',
            in: 'path',
            description: 'webhookId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        }) id: number,

        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "WebhookUpdateRequest",
                        type: "object",
                        properties: Util._objectWithProperties(webhookProperty, ["enabled", "requestType", "url", "headers", "portEvents"])
                    },
                },
            },
        })
        data: Webhook,
        @inject(KafkaBindings.PRODUCER_HANDLER) producer: KafkaProducerHandler,

    ): Promise<any | null> {
        try {
            this.info(`updateWebhook: Request Body: ${JSON.stringify(data)}`);
            if(this.currentUser.isBusinessAdmin){
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            if (!data) {
                this.error('updateWebhook: Request body not sent');
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }
            if (Object.keys(data).length == 0) {
                this.error(`updateWebhook: Webhook details not found`);
                Util.throwCustomError(
                    422,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }
            if (data.requestType != undefined) {
                data.requestType = data.requestType?.toLowerCase();
                if (data.requestType != 'put' && data.requestType != 'post') {
                    this.error(`updateWebhook: Request type not supported: ${data.requestType}`);
                    Util.throwCustomError(
                        400,
                        ErrorMessage.WEBHOOK_INVALID_REQUEST_TYPE,
                        ErrorCode.WEBHOOK_INVALID_REQUEST_TYPE,
                    )
                }
            }
            if (data.url != undefined) {
                if (!this.isValidHttpUrl(data.url)) {
                    this.error(`updateWebhook: Invalid url received: ${data.url}`);
                    Util.throwCustomError(
                        400,
                        ErrorMessage.WEBHOOK_INVALID_URL,
                        ErrorCode.WEBHOOK_INVALID_URL,
                    )
                }
            }
            const res: any = await this.webhookRepository.findOne({ where: { webhookId: id } });
            if (!res) {
                this.error(`${ErrorMessage.WEBHOOK_NOT_FOUND}`);
                Util.throwCustomError(404, ErrorMessage.WEBHOOK_NOT_FOUND, ErrorCode.WEBHOOK_NOT_FOUND);
                return;
            }
            
            const orgId = res.orgId
            const validateOrg = await this.orgUtil.verifyParent(orgId);
            this.debug(`updateWebhook: orgID: ${orgId} ValidateOrg Result: ${JSON.stringify(validateOrg)}`)
            // if(this.currentUser.isMSPAdmin && this.currentUser.permissionId != orgId){
            //     Util.throwCustomError(403, ErrorMessage.WEBHOOK_NOT_CONFIGURED, ErrorCode.WEBHOOK_NOT_CONFIGURED)
            // }
            if(data.enabled != undefined && res.enabled != data.enabled){
                if (data.enabled) {
                    const webhookQueueLimitKey = `webhook_event_queue_${orgId}`;
                    await this.RedisClient.delKey(webhookQueueLimitKey);
                    this.info('Webhook queue limit key deleted successfully');
                }
            }
            await this.webhookRepository.updateById(id, data);
            if(data.enabled != undefined && res.enabled != data.enabled){
            
                await producer.send(KAFKA.TOPIC.SESSION,this.currentUser.identityId!,
                    [{
                        value: JSON.stringify({
                            id: this.currentUser.identityId!,
                            message:{
                                category: KAFKA.CATEGORY.WEBHOOK_ORG_SESSION,
                                data: {
                                    orgId: orgId,
                                    enabled: data.enabled
                                }
                            }
                        })
                    }]
                );
            }
            return { ...res, ...data };
        } catch (error: any) {
            this.error(`updateWebhook: Error: `,error)
            Util.throwInternalError(error)
        }
    }


    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INTEGRATION.VIEW] }
    })
    @get('/organization/{id}/webhook/trend', {
        summary: 'Get webhook delivery trend for organization',
        description: `Returns time-series trend data showing webhook delivery success or failure metrics for the organization with configurable date ranges and timezone support.

**Purpose:**
- Monitor webhook delivery performance over time
- Track success rates and failure patterns
- Analyze webhook reliability for troubleshooting
- Support webhook analytics dashboards with graph visualization
- Include child organizations for hierarchical monitoring

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization or parent organization
- Business admin users are not permitted to access webhook trends
- Date range validated and processed for graph queries
- \`trendType\` must be \`success\` or \`failure\`

**Path Parameters:**
- \`id\` (number, required): Organization ID (minimum: 1)

**Query Parameters:**
- \`startDate\` (string, required): Start date for data range (format: date)
- \`endDate\` (string, required): End date for data range (format: date)
- \`timezoneOffset\` (string, required): User's timezone offset in minutes for date formatting
- \`children\` (boolean, optional): Include child organizations (default: \`true\`, currently forced to \`true\`)
- \`trendType\` (string, optional): Trend type - \`success\` or \`failure\` (default: \`success\`)

**Response:**
- When \`trendType=success\`: Time-series array with \`success\` count property
  - \`success\` (number): Count of successful webhook deliveries per time bucket
- When \`trendType=failure\`: Time-series array with failure breakdown
  - \`series400\` (number): Count of 4xx client error responses
  - \`series500\` (number): Count of 5xx server error responses
  - \`rate_limit\` (number): Count of rate limit exceeded errors
- Each time-series object includes timestamp property
- Properties defined by \`webhooktrendProperty\` schema
- Returns empty array if \`trendType\` is invalid or no child organizations exist

**Behavior:**
- Organization validation: queries \`Organization\` table for \`orgId\`, \`isActive\`
- Access validated through \`verifyParent\` check
- Business admin restriction: throws error if \`currentUser.isBusinessAdmin\` is \`true\`
- Trend type normalization: converts to lowercase and trims whitespace (defaults to \`'success'\`)
- Children parameter: currently forced to \`true\` (always includes child organizations)
- Date processing:
  - Calls \`Util.processDatewithGraph\` to normalize date range
  - Calculates \`diffDays\` (difference between start and end dates)
  - Determines frequency: \`freqOneDay\` for same-day, \`freqMultiDay\` for multi-day ranges
- Organization hierarchy handling:
  - If \`orgRes.mspId\` exists and differs from \`id\`: queries children from MSP organization
  - Otherwise: uses \`orgRes.children\` array
  - Returns empty array if no children found
- Graph query construction:
  - Builds dynamic field lists based on \`trendType\`
  - Success type: queries \`sum(success)\` field
  - Failure type: queries \`sum(series400)\`, \`sum(series500)\`, \`sum(rate_limit)\` fields
  - Uses \`orgGraphQuery.getWebhookTrendForOrg\` query builder
  - Filters by organization array (MSP + all children)
- Same-day queries (\`diffDays == 0\`):
  - Applies \`add30minutesToLabel\` transformation for intra-day labeling
  - Enhances time granularity for current-day monitoring
  - Uses aggregated SUM in SELECT clause
- Multi-day queries:
  - Returns pre-aggregated data from graph database
  - Uses COALESCE to handle null values

**Error Responses:**
- \`404\`: Organization not found
- \`403\`: Business admin access denied or organization access denied
- \`500\`: Internal server error or graph database query failure`,
        responses: {
            '200': {
                description: 'get webhook trend for organization',
                content: {
                    'application/json': {
                        schema: {
                            title: 'Webhook',
                            description: 'Webhook graph data for organization',
                            type: 'object',
                            properties: {
                                ...webhooktrendProperty
                            }
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
    async getWebhookTrend(
        @param({
            name: 'id',
            in: 'path',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        id: number,
        @param({
            name: 'startDate',
            in: 'query',
            required: true,
            description: 'Start date for data',
            schema: { type: 'string', format: 'date' }
        })
        startDate: string,
        @param({
            name: 'endDate',
            in: 'query',
            required: true,
            description: 'End date for data',
            schema: { type: 'string', format: 'date' }
        })
        endDate: string,
        @param({
            name: 'timezoneOffset',
            in: 'query',
            required: true,
            description: 'Timezone offset of user',
            schema: { type: 'string' }
        })
        timezoneOffset: string,
        @param({
            name: 'children',
            in: 'query',
            description: 'Set if child organizations should be included or not',
            schema: { type: 'boolean', default: true }
        })
        children: boolean,

        @param({
            name: 'trendType',
            in: 'query',
            description: 'Trend type success or failure',
            schema: { type: 'string', default: 'success' }
        })
        trendType: string,
    ): Promise<any | null> {
        try {
            trendType = trendType ? trendType.toLowerCase().trim() : 'success';
            let diffDays;
            let responseObj;
            children = true;
            let result = Util.processDatewithGraph(startDate, endDate, parseInt(timezoneOffset) || 0, true)
            startDate = result.startDate
            endDate = result.endDate
            diffDays = result.diffDays

            const orgRes = await this.organizationRepository.findOne({ where: { orgId: id, isActive: true } });
            if (!orgRes) {
                this.error(`getWebhookTrend: orgID: ${id} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }
            if(this.currentUser.isBusinessAdmin){
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            const validateOrg = await this.orgUtil.verifyParent(id);

            let frequency = diffDays == 0 ? `${freqOneDay}` : `${freqMultiDay}`;

            var orgArray = [] as any;
            var mspId = null;
            if (orgRes?.mspId != undefined && id != orgRes?.mspId) {
               const childrenRes = await this.DataSource.execute(`select children from "Organization" where is_active = true and org_id = ${orgRes?.mspId}`)
               orgArray = childrenRes[0]?.children;
               mspId = orgRes?.mspId;
            } else {
               orgArray = orgRes?.children; 
               mspId = id;
            }

            if (orgArray?.length == 0) {
                return [];
            }

            // fetch virtual warehouse org id
            var virtualWarehouseOrgIdFetchRes = await this.DataSource.execute(`select org_id from "Organization" where is_active = true and msp_id = $1 and org_type_id = 4`, [mspId]);

            if (virtualWarehouseOrgIdFetchRes?.length > 0) {
                var virtualWarehouseOrgId = virtualWarehouseOrgIdFetchRes[0]?.org_id;
                orgArray.push(virtualWarehouseOrgId);
            }

            this.debug(`orgArray: ${JSON.stringify(orgArray)}`);

            const countFieldList: string[] = [];
            const returnFieldList: string[] = [];
            if(trendType == 'success') {
                countFieldList.push(`sum(success)::integer as success`)
                if(diffDays == 0){
                    returnFieldList.push(`coalesce(sum(success)::integer,0) as success`)
                }else{
                    returnFieldList.push(`coalesce(webhooks.success,0) as success`)
                }
                
            }else if(trendType == 'failure') {
                countFieldList.push(`sum(series400)::integer as series400`)
                countFieldList.push(`sum(series500)::integer as series500`)
                countFieldList.push(`sum(rate_limit)::integer as rate_limit`)
                
                if(diffDays == 0){
                    returnFieldList.push(`coalesce(sum(series400)::integer,0) as series400`)
                    returnFieldList.push(`coalesce(sum(series500),0)::integer as series500`)
                    returnFieldList.push(`coalesce(sum(rate_limit),0)::integer as rate_limit`)
                }else{
                    returnFieldList.push(`coalesce(webhooks.series400,0) as series400`)
                    returnFieldList.push(`coalesce(webhooks.series500,0) as series500`)
                    returnFieldList.push(`coalesce(webhooks.rate_limit,0) as rate_limit`)
                }
            }else{
                return [];
            }
            
            let graphDataQuery = this.orgGraphQuery.getWebhookTrendForOrg({diffDays, frequency, returnFieldList, orgArray, startDate, endDate, timezoneOffset, countFieldList})

            //console.log(graphDataQuery);
            let graphDataResponse = await this.DataSource.execute(graphDataQuery)
            responseObj = diffDays == 0 ? Util.add30minutesToLabel(graphDataResponse) : graphDataResponse
            return responseObj;

        } catch (error: any) {
            this.error(`getWebhookTrend: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INTEGRATION.MANAGE] }
    })
    @put('/webhook/test', {
        summary: 'Test webhook endpoint connectivity',
        description: `Sends a test HTTP request to the specified webhook endpoint to verify connectivity, authentication, and response handling before saving the configuration.

**Purpose:**
- Validate webhook endpoint accessibility
- Test authentication headers and credentials
- Verify endpoint accepts specified request method
- Identify connectivity issues before deployment
- Preview webhook response behavior

**Key Validations:**
- User is not a business admin
- Request body must be provided
- \`requestType\` must be \`POST\` or \`PUT\` (case-insensitive)
- \`url\` must be a valid HTTP/HTTPS URL
- URL cannot point to restricted internal domains (localhost, private IPs, etc.)

**Required Fields:**
- \`requestType\` (string): HTTP method (\`POST\` or \`PUT\`)
- \`url\` (string): Webhook endpoint URL to test
- \`headers\` (object): HTTP headers to include in test request

**Optional Fields:**
- \`data\` (object): Test payload to send in request body
- \`portEvents\` (array): Event types (not used in test, for configuration preview)

**Response:**
- Returns object with \`data\` and \`error\` properties
- Success case:
  - \`data\`: Response data from webhook endpoint
  - \`error\`: \`null\`
- Error case:
  - \`data\`: \`null\`
  - \`error\`: Object with error details
    - \`message\` (string): Error description
    - \`statusCode\` (number): HTTP status code if available
    - \`errorCode\` (string): Error code if available (omitted if 999)
    - \`code\` (string): System error code (e.g., \`ETIMEDOUT\`, \`ECONNREFUSED\`)

**Behavior:**
- Business admin restriction: throws error if \`currentUser.isBusinessAdmin\` is \`true\`
- Request type normalization: converts \`requestType\` to lowercase
- URL validation:
  - Checks valid HTTP/HTTPS protocol using \`new URL()\`
  - Validates against \`restrictURLs\` list (blocks localhost, 127.0.0.1, 192.168.x.x, 10.x.x.x, etc.)
  - Strips protocol and checks if restricted URL appears at start of hostname
- API call execution:
  - Calls \`apiClient.callAPI\` with provided headers, method, URL, and data
  - Request timeout: \`TEST_API_TIMEOUT\` constant
  - No organization validation (test-only operation)
- Error handling and transformation:
  - Timeout errors (\`ERR_CANCELED\`):
    - Transforms to \`ETIMEDOUT\` error format
    - Message: \`connect ETIMEDOUT {url}\`
  - HTML redirect detection:
    - Regex pattern: \`/<([A-Za-z][A-Za-z0-9]*)\\b[^>]*>(.*?)<\\/\\1>/\`
    - If response contains HTML tags, sets error message: \`'Given url redirected to a html page'\`
    - Prevents HTML response data from being treated as valid JSON
  - Error normalization:
    - Extracts \`message\` using \`Util.extractErrorMessage\`
    - Extracts \`statusCode\` using \`Util.extractStatusCode\`
    - Extracts \`errorCode\` using \`Util.extractErrorCode\`
    - Removes \`errorCode\` if value is 999 (generic/unknown)
    - Removes \`stack\`, \`name\`, \`config\` fields for cleaner response
  - Success response HTML check:
    - Even successful responses checked for HTML content
    - If HTML detected, converts to error response
- Returns raw API call result with cleaned error object or response data

**Error Responses:**
- \`400\`: Request body not sent, invalid request type, or invalid URL
- \`403\`: Business admin access denied
- \`500\`: Internal server error
- Test endpoint errors returned in response object (not thrown as exceptions)`,
        responses: {
            '201': {
                description: 'test webhook for organization',
                content: {
                    'application/json': {
                        schema: {
                            title: 'Webhook',
                            description: 'Webhook details for organization',
                            type: 'object',
                            properties: webhookProperty
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
    async testWebhook(
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "WebhookTestRequest",
                        type: "object",
                        additionalProperties: false,
                        required: ["requestType", "url", "headers"],
                        properties: {...Util._objectWithoutProperties(webhookProperty, ['webhookId', 'rateLimit','orgId','enabled']),
                            data: {
                                type: "object",
                            }
                        }
                    },
                },
            },
        })
        data: Omit<Webhook, "orgId">

    ): Promise<any | null> {
        try {
            this.info(`testWebhook: Request Body: ${JSON.stringify(data)}`);
            if(this.currentUser.isBusinessAdmin){
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            if (!data) {
                this.error('testWebhook: Request body not sent');
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }
            data.requestType = data.requestType?.toLowerCase();
            if (data.requestType != 'put' && data.requestType != 'post') {
                this.error(`testWebhook: Request type not supported: ${data.requestType}`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.WEBHOOK_INVALID_REQUEST_TYPE,
                    ErrorCode.WEBHOOK_INVALID_REQUEST_TYPE,
                )
            }
            if (!this.isValidHttpUrl(data.url)) {
                this.error(`testWebhook: Invalid url received: ${data.url}`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.WEBHOOK_INVALID_URL,
                    ErrorCode.WEBHOOK_INVALID_URL,
                )
            }

            try {
                const response = await this.apiClient.callAPI({headers: data?.headers, method: data.requestType, url: data.url, data: data.data, requestTimeoutMS:TEST_API_TIMEOUT});
                if(response.error){
                    if(response?.error?.code == 'ERR_CANCELED'){
                        response.error = {
                        "message": `connect ETIMEDOUT ${data.url}`,
                        "name": "Error",
                        "code": "ETIMEDOUT",
                        "status": null
                      }
                    }
                    if(response?.error.response?.data && /<([A-Za-z][A-Za-z0-9]*)\b[^>]*>(.*?)<\/\1>/.test(response?.error.response?.data)){
                        let _err = {
                            message: 'Given url redirected to a html page',//response?.error.response?.data,
                            statusCode: Util.extractStatusCode(response.error),
                            errorCode: Util.extractErrorCode(response.error)
                        }
                        if(_err.errorCode == 999){
                            delete _err.errorCode
                        }
                        response.error = _err;
                        response.data = null;
                        return response;
                    }
                    let _err = response.error;
                    
                    _err.message = Util.extractErrorMessage(response.error)
                    _err.statusCode = Util.extractStatusCode(response.error)
                    _err.errorCode = Util.extractErrorCode(response.error);
                    if(_err.errorCode == 999){
                        delete _err.errorCode
                    }
                    delete _err.stack;
                    delete _err.name;
                    delete _err.config;
                    response.error = _err;
                }else if (/<([A-Za-z][A-Za-z0-9]*)\b[^>]*>(.*?)<\/\1>/.test(response.data) ){
                    let _err = {
                        message: 'Given url redirected to a html page'//response.data,
                    }
                    response.error = _err;
                    response.data = null;
                }
                return response;
            } catch (e) {
                throw e;
            }


        } catch (error: any) {
            this.error(`testWebhook: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INTEGRATION.VIEW] }
    })
    @get('/webhook/docs', {
        summary: 'Get webhook event schema documentation',
        description: `Returns comprehensive webhook event documentation including event types, descriptions, impact levels, payload schemas, and example payloads for integration development.

**Purpose:**
- Provide webhook event reference documentation
- Display available event types and their schemas
- Support webhook integration development and testing
- Document event payload structures and field meanings
- Enable developers to understand event categories and impacts

**Key Validations:**
- Organization must exist and be active
- User must have access to the organization or parent organization
- Business admin users are not permitted to access webhook documentation

**Query Parameters:**
- \`orgId\` (number, required): Organization ID (minimum: 1)

**Response:**
- Returns array of webhook event documentation objects
- Each object contains:
  - \`name\` (string): Event type name/identifier
  - \`description\` (string): Human-readable description of the event
  - \`impact\` (string): Event impact level (e.g., critical, major, minor)
  - \`affects\` (string): What entity the event affects (e.g., device, venue, organization)
  - \`type\` (string): Event category or classification
  - \`cause\` (string): What triggers this event
  - \`payload\` (object): Example payload structure showing expected fields and data types
- Results ordered by \`id\` ascending for consistent ordering

**Behavior:**
- Organization validation: queries \`Organization\` table for \`orgId\`, \`isActive\`
- Access validated through \`verifyParent\` check
- Business admin restriction: throws error if \`currentUser.isBusinessAdmin\` is \`true\`
- Documentation retrieval:
  - Queries \`webhook_docs\` table for all event documentation
  - Ordered by \`id ASC\` for consistent presentation
  - Returns all available event types without filtering
- No organization-specific customization: same documentation returned for all organizations
- Payload examples are generic templates, not organization-specific data

**Error Responses:**
- \`404\`: Organization not found
- \`403\`: Business admin access denied or organization access denied
- \`500\`: Internal server error or database query failure`,
        responses: {
            '200': {
                description: 'get webhook info for organization',
                content: {
                    'application/json': {
                        schema: {
                            title: 'Webhook',
                            description: 'Webhook info for organization',
                            type: 'object',
                            properties: {
                                name: { type: 'string' },
                                description: { type: 'string' },
                                impact: { type: 'string' },
                                affects: { type: 'string' },
                                type: { type: 'string' },
                                cause: { type: 'string' },
                                payload: { type: 'object' }
                            }
                        },
                    },
                }
            }
        }
    })
    @tags("APIs")
    async getWebhookInfo(
        @param({
            name: 'orgId',
            in: 'query',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        orgId: number,

    ): Promise<any | null> {
        try {
            
            const orgRes = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true }, fields:['orgId'] });
            if (!orgRes) {
                this.error(`getWebhookInfo: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }
            if(this.currentUser.isBusinessAdmin){
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            const validateOrg = await this.orgUtil.verifyParent(orgId);

            const res: any = await this.DataSource.execute(`select * from webhook_docs order by id asc;`);
            // for (let i = 0; i < res?.length; i++) {
            //     res[i]['payload']['body']['org_id'] = orgId;
            // }
            return res;

        } catch (error: any) {
            this.error(` getWebhookInfo: Error: `,error)
            Util.throwInternalError(error)
        }
    }

}