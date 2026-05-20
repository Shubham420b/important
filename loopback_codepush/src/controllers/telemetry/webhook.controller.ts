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
    @get('/webhook')
    @tags("APIs")
    @response(200, {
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
    )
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
    @post('/webhook')
    @tags("APIs")
    @response(201, {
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
    )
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
    @put('/webhook/{id}')
    @tags("APIs")
    @response(201, {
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
    )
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
    @get('/organization/{id}/webhook/trend')
    @tags("APIs")
    @response(200, {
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
    )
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
    @put('/webhook/test')
    @tags("APIs")
    @response(201, {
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
    )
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
    @get('/webhook/docs')
    @tags("APIs")
    @response(200, {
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
    )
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