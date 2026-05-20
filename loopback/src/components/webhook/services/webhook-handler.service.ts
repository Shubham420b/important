import { BindingScope, inject, injectable } from "@loopback/core";
import { BaseLogger } from "../../../logging";
import { RedisBindings, RedisClientHandler } from "../../redis";
import { APIBaseClient, APIClientBindings } from "../../api-client";
import { DbDataSourceMaster } from "../../../datasources";
import { RetryUtil, UtilBindings } from "../../util";
import { CacheBindings } from "../../cache/keys";
import { WebhookCache } from "../../cache/services/webhook-cache.service";
import { WebhookBindings } from "../keys";
import { ContextTags } from "@loopback/core";

@injectable({tags: {[ContextTags.KEY]: WebhookBindings.WEBHOOK_HANDLER}, scope: BindingScope.SINGLETON })
export class WebhookHandler extends BaseLogger {

    constructor(
        @inject('datasources.db_master') private DataSourceMaster: DbDataSourceMaster,
        @inject(RedisBindings.CLIENT_HANDLER) private RedisClient: RedisClientHandler,
        @inject(APIClientBindings.CLIENT) private apiBaseClient: APIBaseClient,
        @inject(UtilBindings.RETRY_UTIL) private retryUtil: RetryUtil,
        @inject(CacheBindings.WEBHOOK_CACHE) private webhookCache: WebhookCache,
    ) {
        super({ method: 'msgproc', identifier: 'WebhookHandler' })
    }

    async sendWebhook(data: any) {
        const startTime = Date.now();
        let mspOrgId: number | undefined;
        try {
            let org_id = data?.org_id;
            mspOrgId = data?.msp_id;
            let webhookJson = data?.webhook_json;
            let event_type = data?.event_type;
            if (!mspOrgId) {
                this.error(`sendWebhook: No msp_id found for org_id: ${org_id}`);
                return true;
            }
            const webhookDetails = await this.webhookCache.get(mspOrgId!);
            if(!webhookDetails){
                this.debug(`No webhook found for ${org_id} org`);
                return true;
            }
            if ((event_type === 'wired.carrier-up' || event_type === 'wired.carrier-down') && !webhookDetails?.portEvents) {
                this.debug('Port events are disabled for org_id:', webhookDetails?.mspOrgId);
                return true;
            }
            await this.webhookTrigger(org_id, webhookJson, event_type, webhookDetails);
        }
        catch (e) {
            this.error(`sendWebhook: Error sending webhook: `, e);
        } finally {
            this.debug(`sendWebhook: [${data?.id}] travel_time:${Date.now() - startTime}ms, org_id: ${data?.org_id}, event_type: ${data?.event_type}`);
            if(mspOrgId){
                await this.decrementEventQueue(mspOrgId!);
            }
        }
    }
    decrementEventQueue = async(mspOrgId: number) => {
        if(!mspOrgId){
            return;
        }
        const webhookQueueLimitKey = `webhook_event_queue_${mspOrgId}`;
        const keyValue = await this.RedisClient.getKeyValue(webhookQueueLimitKey);

        if (keyValue !== null && parseInt(keyValue) > 0) {
            await this.RedisClient.decrementKeyValue(webhookQueueLimitKey);
        }

        this.info('Webhook queue limit key decremented successfully');
    
    }
    async webhookTrigger(org_id: number, webhookJson: any, event_type = '', webhookDetails: any) {
        try {
            this.debug(`webhook trigger started for org_id: ${org_id}, with event_type: ${event_type}`);
            let { webhookId, requestType, url, headers, rateLimit, mspOrgId, portEvents } = webhookDetails;
            this.debug(`webhook_details: url: ${url}, requestType: ${requestType}, rateLimit: ${rateLimit}, mspOrgId: ${mspOrgId}, portEvents: ${portEvents}`);

            requestType = requestType.toLowerCase();


            const redisKey = `rate_limit_${mspOrgId}`;
            let result = await this.RedisClient.getSubKey(redisKey, 'count');
            result = result ? parseInt(result) : null;

            webhookJson.webhook_id = webhookId;
            let webhookJsonString = JSON.stringify(webhookJson);

            let statusCode = null;
            let error = null;
            let errorMessage = '';
            let errorCode = '';

            if (result === null || result < rateLimit) {
                this.info(`Incrementing webhook call counter for org_id: ${mspOrgId}`);
                await this.RedisClient.setSubKeyWithExpiry(`rate_limit_${mspOrgId}`, 'count', '1');
                this.info(`Webhook call counter incremented for org_id: ${mspOrgId}`);
                
                this.info('Triggering webhook');

                const response = await this.retryUtil.retry(
                    async() => {return this.hitUrl(url, requestType, headers, webhookJson)}, 
                    {
                        invokeErrorMode: 'wrapped',
                        tag: 'Webhook-msp-'+mspOrgId, 
                        waitingPeriodMS: [0, 3000, 5000],
                        maxRetry: 3
                    },
                );

                this.info('Webhook triggered successfully');

                if(response.data){
                    const { code, message, errCode } = response.data;
                    statusCode = code;
                    errorMessage = message;
                    errorCode = errCode;
                }
                else if(response.error){
                    const { code, message, errCode } = response.error;
                    statusCode = code;
                    errorMessage = message;
                    errorCode = errCode;
                }
                this.debug(`webhook trigger completed for org_id: ${org_id}, with event_type: ${event_type}, statusCode: ${statusCode}, errorCode:${errorCode}, errorMessage: ${errorMessage}`);

            } else {
                statusCode = 999;
                errorMessage = 'Rate limit exceeded';
                this.debug(`Rate limit exceeded for org_id: ${org_id}`);
            }

            if (statusCode && statusCode >= 300) {
                error = {
                    error: {
                        statusCode: statusCode,
                        message: errorMessage,
                        ...(errorCode && { errorCode: errorCode }),
                    },
                };
                error = JSON.stringify(error);
            }
            const insertQuery = `
                INSERT INTO webhook_events (timestamp, webhook_id, org_id, payload, status_code, category, error, url)
                VALUES ($1::timestamp, $2, $3, $4::jsonb, $5, $6, $7, $8)
                `;
            const insertQueryParams = [webhookJson.timestamp, webhookId, webhookJson.payload.org.id, webhookJsonString, statusCode, webhookJson.type, error, url];

            this.info('Inserting webhook event into database');
            await this.DataSourceMaster.execute(insertQuery, insertQueryParams);
            this.info('Webhook event inserted successfully');

           } catch (err) {
            this.error('An error occurred, unable to trigger webhook: ', err);
        }
    }

    async hitUrl(url: string, requestType: string, headers: any, webhookJson: any) {
        try {

            this.debug(`hitUrl: url: ${url}, requestType: ${requestType}, webhookJson: ${JSON.stringify(webhookJson)}`);
    
            let options = {
                method: requestType,
                url: url,
                data: webhookJson,
                headers: {
                    'Content-Type': 'application/json',
                    ...headers,
                },
                requestTimeoutMS: 15000,
            }
    
            let result = await this.apiBaseClient.callAPI(options)
    
            if (result.error) {
                let errorMessage = Util.extractErrorMessage(result.error)
                let statusCode = Util.extractStatusCode(result.error)
                let errorCode = Util.extractErrorCode(result.error)
                if(errorMessage && errorMessage === "canceled"){
                    statusCode = 504;
                    errorMessage = "Request timed out";
                }
                return {"error": { "code": statusCode, "message": errorMessage, "errCode": errorCode }, "data": null};
            }
            return {"data": { "code": 200, "message": "success", "errCode": "" }, "error": null};
        }
        catch (e) {
            this.error('Error in hitUrl:', e);
            return {"data":null, "error": { "code": 500, "message": e.message, "errCode": "" }};
        }
    }
      
}