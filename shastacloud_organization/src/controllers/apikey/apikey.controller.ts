/***
 * 
 * Controller class for API Key
 * @file apikey.controller.ts
 * @description To get API key.
 * @author Parth Patel
 * @since 22 July 2024
 */

import { AuthenticationBindings, authenticate } from '@loopback/authentication';
import { inject } from '@loopback/core';
import { repository } from '@loopback/repository';
import {
    del,
    get,
    param,
    post, put, Request, requestBody, response, RestBindings,
    tags
} from '@loopback/rest';
import { APIKeyRepository, OrganizationRepository, ReaderAPIKeyRepository } from '../../repositories';
import { BaseLogger } from '../../logging';
import { APIKey, apiKeyColumnsProperty, apiKeyIdPathProperty, apiKeyProperty, limitProperty, offsetProperty, orderByAPIKeyProperty, orderProperty, orgIdQueryProperty } from '../../models';
import { OrgUtility } from '../../services';
import { API_KEY_VALID_YEARS } from '../../constants';
import { CacheBindings, CipherHandler, KafkaBindings, KafkaProducerHandler, OrgCache, RedisBindings, RedisClientHandler, SessionBindings, SessionManager, UtilBindings } from '../../components';
import { ApiKeyFlatGrid } from '../../services/datagrid/apikey';



@tags('APIs')
export class APIKeyController extends BaseLogger {
    constructor(
        @repository(APIKeyRepository)
        public apiKeyRepository: APIKeyRepository,
        @repository(ReaderAPIKeyRepository)
        public readerApiKeyRepository: ReaderAPIKeyRepository,
        @inject(CacheBindings.ORG_CACHE)
        private orgCache: OrgCache,
        @inject("services.org-utility") private orgUtil: OrgUtility,
        @inject(UtilBindings.CIPHER_HANDLER) private cipher: CipherHandler,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject(SessionBindings.SESSION_MANAGER)
        private sessionManager: SessionManager,
        @inject(RedisBindings.CLIENT_HANDLER) private redisClientHandler: RedisClientHandler,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true })
        private currentUser: IdentityContext = {} as IdentityContext
    ) {
        super({ method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }

    async validateToken(createData: any, count: number, identId: string): Promise<any> {
        try {
            var response = await this.apiKeyRepository.create(createData);

            return response;
        } catch (e) {
            this.error(
                `user:${identId} making entry into db : token ${createData.token} Error : ${Util.stringifyError(e)}`
            );

            let err = Util.buildError(e, 'APIKey')

            if (err == ErrorMessage.APIKEY_ALREADY_EXISTS) {
                var newToken = this.cipher.generateApiKey(32, identId);

                createData.token = newToken;
                count++;

                if (count === 3) {
                    Util.throwCustomError(
                        409,
                        ErrorMessage.SOMETHING_WENT_WRONG,
                        ErrorCode.SOMETHING_WENT_WRONG,
                    )
                }

                return await this.validateToken(createData, count, identId);

            } else {
                throw (e)
            }
        }
    }

    async validateExpiryDate(dateToCheck: any, identId: any) {
        try {

            this.info(`validateExpiryDate user:${identId} date: ${JSON.stringify(dateToCheck)}`);

            // Get the current date
            const currentDate = new Date();

            const FurthureYearsFromNow = new Date();
            FurthureYearsFromNow.setFullYear(currentDate.getFullYear() + API_KEY_VALID_YEARS);

            // Convert the date to check to a Date object (if it's not already)
            const dateToCheckObj = new Date(dateToCheck);

            // Compare the dates
            this.info(`validateExpiryDate user:${identId} current date: ${JSON.stringify(dateToCheckObj)} further date :${JSON.stringify(FurthureYearsFromNow)}`);
            return (dateToCheckObj < FurthureYearsFromNow) && (dateToCheckObj > currentDate);

        } catch (err) {
            this.error(
                `validateExpiryDate user:${identId} Error : `,err
            );
            throw err;
        }
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.INTEGRATION.MANAGE] },
    })
    /**
     * Creates a new API key for MSP organizations
     * 
     * This endpoint creates a new API key with specified name, description,
     * expiration date, and organization ID. The token is automatically generated
     * and encrypted in the database but returned decrypted in the response.
     * 
     * Only MSP Admin and Shasta Admin users are authorized to create API keys.
     * The expiration date must be valid (current date < expiration date < current date + API_KEY_VALID_YEARS).
     */
    @post('/apikey', {
        responses: {
            '201': {
                description: 'API Key Response',
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            properties: Util._objectWithoutProperties(apiKeyProperty, [])
                        }
                    }
                }
            }
        },
        summary: 'Create a new API Key',
        description: 'Creates a new API key for MSP organizations. Requires ORG.MANAGE permission. Only MSP Admin and Shasta Admin users can create API keys. The expiration date must be valid.'
    })
    async createAPIKey(
        @requestBody({
            content: {
                'application/json': {
                    schema: {
                        title: 'APIKey',
                        type: 'object',
                        additionalProperties: false,
                        required: [
                            'name',
                            'description',
                            'expiredAt',
                            'orgId',
                        ],
                        properties: Util._objectWithoutProperties(apiKeyProperty, [
                            'apiId',
                            'token',
                            'createdAt',
                            'updatedAt',
                            'isActive',
                            'enabled'
                        ])
                    },
                },
            },
        })
        apikey: any
    ): Promise<APIKey | undefined> {

        const identId = this.currentUser?.identityId;

        try {
            this.info(`Request Body: ${JSON.stringify(apikey)}`);
            if (!apikey) {
                this.error('Request body not sent');
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }

            if (!this.currentUser.isMSPAdmin && !this.currentUser.isShastaAdmin) {
                this.error(`Other than MSP Admin is trying to create token`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.NOT_AUTHORIZED,
                    ErrorCode.NOT_AUTHORIZED,
                )
            }
            
            const orgData = await this.orgCache.get(apikey.orgId);
            if(!orgData || ![CONSTANT.LEVEL_TYPE.MSP.ID, CONSTANT.LEVEL_TYPE.SHASTA.ID].includes(orgData.orgTypeId)){
                this.debug(`API Keys are only supported for MSPs ${apikey.orgId}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.APIKEY_ORGANIZATION,
                    ErrorCode.APIKEY_ORGANIZATION,
                )
            }
            await this.orgUtil.verifyHierarchyOnly(this.currentUser.permissionId as number, apikey.orgId, true);
            apikey.expiredAt = new Date(apikey.expiredAt);
            apikey.expiredAt.setMilliseconds(0);
            const invalidateExpiration = await this.validateExpiryDate(apikey.expiredAt, identId);

            if (!invalidateExpiration) {
                this.error(`Invalid Expiration date set`);
                Util.throwCustomError(
                    409,
                    ErrorMessage.EXPIRATION_DATE_INVALID,
                    ErrorCode.EXPIRATION_DATE_INVALID,
                )
            }

            var token = this.cipher.generateApiKey(32, identId);

            let createData = {
                name: apikey.name,
                description: apikey.description,
                token: token,
                expiredAt: apikey.expiredAt,
                orgId: apikey.orgId
            }

            this.info(`API Key Create Body: ${JSON.stringify(createData)}`);
            var response: any = await this.validateToken(createData, 0, identId);
            this.info(`API Key Response: ${JSON.stringify(createData)}`);
            response.token = this.cipher.getDecryptedAPIKey(response.token, identId);

            try {
                this.info(`Caching api_key:${response.apiId} in Redis`);
                await this.redisClientHandler.hSet(`api_key:${response.apiId}`, {
                    user_name: apikey.name
                });
                this.info(`Successfully cached api_key:${response.apiId} in Redis`);
            } catch (redisErr) {
                this.error(`Failed to cache api_key:${response.apiId} in Redis: `, redisErr);
            }

            return response;
        } catch (e) {
            this.error(`Error: `,e)
            Util.throwInternalError(e);
        }
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.INTEGRATION.VIEW] },
    })
    @get("/apikey")
    @response(200, {
        description: "APIKeys",
        content: {
            "application/json": {
                schema: {
                    title: "APIKeyResponse",
                    description: "API Keys",
                    type: "array",
                    items: {
                        type: "object",
                        properties: Util._objectWithoutProperties(apiKeyProperty, ['isActive']),
                    }
                },
            },
        },
    })
    async findAPIKeys(
        @param(orgIdQueryProperty) orgId: number,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param(orderProperty) order: string,
        @param(orderByAPIKeyProperty) orderBy: string,
        @param(apiKeyColumnsProperty) columns: string,
        @inject('services.api-key-flat-grid') apiKeyFlatGrid: ApiKeyFlatGrid,
    ):
        Promise<APIKey | any | undefined> {
        const identId = this.currentUser?.identityId;

        try {
            columns = columns ? columns.trim() : columns;
            columns = Util.toArray(columns ?? `Name,Description,CreatedAt,UpdatedAt,ExpiredAt,Enabled,Token,Organization`,false)
            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            order = orderProperty.schema.enum.includes(order) ? order : orderProperty.schema.default
            orderBy = orderByAPIKeyProperty.schema.enum.includes(orderBy) ? orderBy : orderByAPIKeyProperty.schema.default

            let orgRes = await this.orgCache.get(orgId);

            if (!orgRes) {
                this.error(`Organization not found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            await this.orgUtil.verifyHierarchyOnly(this.currentUser.permissionId as number, orgId, true);
            
            return apiKeyFlatGrid.getApiKeys({
                orgId,
                offset,
                limit,
                order,
                orderBy,
                identityId: identId,
                mspId: orgRes.mspId,
                topMspId: orgRes.topMspId,
                columns
            })

        } catch (e) {
            this.error(`Error: `,e);
            Util.throwInternalError(e);
        }
    }


    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.INTEGRATION.VIEW] },
    })
    @get("/apikey/{id}")
    @response(200, {
        description: "APIKeys",
        content: {
            "application/json": {
                schema: {
                    title: "APIKeyResponse",
                    description: "API Keys",
                    type: "object",
                    properties: Util._objectWithoutProperties(apiKeyProperty, ['isActive']),
                },
            },
        },
    })
    async findAPIKey(
            @param(apiKeyIdPathProperty) id: number,
    ):
        Promise<APIKey | any | undefined> {

        const identId = this.currentUser?.identityId;

        try {

            this.info(`Request id: ${JSON.stringify(id)}`);
            var keyData: any = await this.readerApiKeyRepository.findOne({ where: { apiId: id, isActive: true } });

            if (!keyData) {
                this.error(
                    `Error: API Key not found`
                );
                Util.throwCustomError(
                    403,
                    ErrorMessage.APIKEY_NOT_FOUND,
                    ErrorCode.APIKEY_NOT_FOUND
                )
            }

            await this.orgUtil.verifyHierarchyOnly(this.currentUser.permissionId as number, keyData.orgId, true);;

            keyData.token = this.cipher.getDecryptedAPIKey(keyData.token, identId);

            return Util._objectWithoutProperties(keyData, ['isActive']);
        } catch (e) {
            this.error(`Error: `,e);
            Util.throwInternalError(e);
        }
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.INTEGRATION.UPDATE] },
    })
    @put('/apikey/{id}')
    @response(200, {
        description: "APIKeys",
        content: {
            "application/json": {
                schema: {
                    title: "APIKeyResponse",
                    description: "API Keys",
                    type: "array",
                    items: {
                        type: "object",
                        properties: Util._objectWithoutProperties(apiKeyProperty, ['isActive']),
                    }
                },
            },
    }})
    async updateAPIKey(
        @requestBody({
            content: {
                'application/json': {
                    schema: {
                        title: 'APIKey',
                        type: 'object',
                        additionalProperties: false,
                        properties: Util._objectWithProperties(apiKeyProperty, [
                            'name',
                            'description',
                            'expiredAt',
                            'orgId',
                            'enabled',
                        ])
                    },
                },
            },
        })
        apikey: any,
        @param(apiKeyIdPathProperty) id: number,
    ): Promise<APIKey | undefined> {

        const identId = this.currentUser?.identityId;

        try {
            this.info(`Request Body: ${JSON.stringify(apikey)} id: ${id}`);
            if (!apikey || Object.keys(apikey).length == 0) {
                this.error('Request body not sent');
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }

            if (!this.currentUser.isMSPAdmin && !this.currentUser.isShastaAdmin) {
                this.error(`Other than MSP Admin is trying to create token`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.NOT_AUTHORIZED,
                    ErrorCode.NOT_AUTHORIZED,
                )
            }


            var keyData: any = await this.apiKeyRepository.findOne({ where: { apiId: id, isActive: true } });

            if (!keyData) {
                this.error(
                    `Error: API Key not found`
                );
                Util.throwCustomError(
                    403,
                    ErrorMessage.APIKEY_NOT_FOUND,
                    ErrorCode.APIKEY_NOT_FOUND
                )
            }

       

            const orgData = await this.orgCache.get(keyData.orgId);

            if (!orgData) {
                this.debug(`Organization not found ${keyData.orgId}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }
            await this.orgUtil.verifyHierarchyOnly(this.currentUser.permissionId as number, orgData.orgId!, true);
            if (apikey?.orgId && keyData.orgId != apikey.orgId) {
                this.error(
                    `Error: Can't change organization`
                );
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_ORGANIZATION,
                    ErrorCode.INVALID_ORGANIZATION
                )
            }

            if (apikey.expiredAt) {
                apikey.expiredAt = new Date(apikey.expiredAt);
                apikey.expiredAt.setMilliseconds(0);
            }
            if((id as unknown as string) == identId && (
                (apikey.enabled !== undefined && apikey.enabled != keyData.enabled) ||
              (apikey.expiredAt && JSON.stringify(apikey.expiredAt) != JSON.stringify(keyData.expiredAt))
            )){
                this.error(`self update not allowed for enable / disable, and extend expiration${id}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.NOT_AUTHORIZED,
                    ErrorCode.NOT_AUTHORIZED,
                )
            }
            if (apikey.expiredAt) {
                const invalidateExpiration = await this.validateExpiryDate(apikey.expiredAt, identId);

                if (!invalidateExpiration) {
                    this.error(`Invalid Expiration date set`);
                    Util.throwCustomError(
                        409,
                        ErrorMessage.EXPIRATION_DATE_INVALID,
                        ErrorCode.EXPIRATION_DATE_INVALID,
                    )
                }
            }
            
            

            apikey.updatedAt = new Date();

            this.info(`API Key Update Body: ${JSON.stringify(apikey)}`);

            await this.apiKeyRepository.updateById(id, { ...apikey });
            if ((apikey.enabled !== undefined && apikey.enabled != keyData.enabled) ||
              (apikey.expiredAt && JSON.stringify(apikey.expiredAt) != JSON.stringify(keyData.expiredAt)) ||
              (apikey.name && apikey.name != keyData.name)   
         ){
                this.producer.send(KAFKA.TOPIC.SESSION,
                    identId,
                    [{
                        value: JSON.stringify({
                            id: identId,
                            message: {
                                category: KAFKA.CATEGORY.REMOVE_SESSION,
                                data: {
                                    identityId: id+''
                                }
                            }
                        })
                    }])
                this.sessionManager.delAll(JSON.stringify(id));
            }
            const res = { ...keyData, ...apikey}
            res.token = this.cipher.getDecryptedAPIKey(res.token, identId);

            // Update Redis cache only when the name is changed
            if (apikey.name && apikey.name !== keyData.name) {
                try {
                    this.info(`Updating api_key:${id} in Redis with new name`);
                    await this.redisClientHandler.hSet(`api_key:${id}`, {
                        user_name: res.name
                    });
                    this.info(`Successfully updated api_key:${id} in Redis`);
                } catch (redisErr) {
                    this.error(`Failed to update api_key:${id} in Redis: `, redisErr);
                }
            }

            return Util._objectWithoutProperties(res, ['isActive']);
        } catch (e) {
            this.error(`Error: `,e)
            Util.throwInternalError(e);
        }
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.INTEGRATION.DELETE] },
    })
    @del('/apikey/{id}')
    @response(204, {
        description: "API Key deleted",
    })
    async deleteAPIKey(
        @param(apiKeyIdPathProperty) id: number,
    ): Promise<APIKey | undefined> {

        const identId = this.currentUser?.identityId;

        try {
            this.info(`Request id: ${id}`);

            if (!this.currentUser.isMSPAdmin && !this.currentUser.isShastaAdmin) {
                this.error(`Other than MSP Admin is trying to create token`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.NOT_AUTHORIZED,
                    ErrorCode.NOT_AUTHORIZED,
                )
            }
            if((id as unknown as string) == identId){
                this.error(`self delete not allowed ${id}`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.NOT_AUTHORIZED,
                    ErrorCode.NOT_AUTHORIZED,
                )
            }
            var keyData: any = await this.apiKeyRepository.findOne({ where: { apiId: id, isActive: true } });

            if (!keyData) {
                this.error(
                    `Error: API Key not found`
                );
                Util.throwCustomError(
                    403,
                    ErrorMessage.APIKEY_NOT_FOUND,
                    ErrorCode.APIKEY_NOT_FOUND
                )
            }
            await this.orgUtil.verifyHierarchyOnly(this.currentUser.permissionId as number, keyData.orgId, true);

            this.producer.send(KAFKA.TOPIC.SESSION,
                identId,
                [{
                    value: JSON.stringify({
                        id: identId,
                        message: {
                            category: KAFKA.CATEGORY.REMOVE_SESSION,
                            data: {
                                identityId: id+''
                            }
                        }
                    })
                }])

            this.sessionManager.delAll(JSON.stringify(id));
            await this.apiKeyRepository.updateById(id, { isActive: false });

            try {
                this.info(`Deleting api_key:${id} from Redis`);
                await this.redisClientHandler.del([`api_key:${id}`]);
                this.info(`Successfully deleted api_key:${id} from Redis`);
            } catch (redisErr) {
                this.error(`Failed to delete api_key:${id} from Redis: `, redisErr);
            }

            return;


        } catch (e) {
            this.error(`Error: `,e)
            Util.throwInternalError(e);
        }
    }

}
