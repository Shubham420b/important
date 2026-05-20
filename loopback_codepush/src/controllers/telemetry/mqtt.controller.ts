import { authenticate, AuthenticationBindings } from "@loopback/authentication"
import { inject } from "@loopback/core"
import { repository } from "@loopback/repository"
import { get, post, put, param, Request, response, RestBindings, requestBody, tags } from '@loopback/rest';
import { DbDataSource } from "../../datasources"
import { BaseLogger } from "../../logging"
import { OrganizationRepository } from "../../repositories"
import { OrgUtility } from "../../services"
import { MqttMasterDBRepository } from "../../repositories/mqtt.repository";
import { Mqtt, mqttProperty, mqtttrendProperty, passwordMinLength, userNameMinLength } from "../../models/mqtt.model";
import { freqMultiDay, freqOneDay } from "../../constants";
import { OrgGraphQueryBuilder } from "../../services/datagrid/graph-queries";
const mqtt = require('mqtt');
const crypto = require('crypto');

const algorithm = 'aes-256-cbc';
const keyValue: any = process.env.AES_KEY || '';
const key: any = Buffer.from(keyValue, 'hex');
const ivValue: any = process.env.AES_IV || '';
const iv: any = Buffer.from(ivValue, 'hex');

export class MqttController extends BaseLogger {
    constructor(
        @repository(MqttMasterDBRepository) public mqttRepository: MqttMasterDBRepository,
        @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
        @inject(RestBindings.Http.REQUEST) protected req: Request,
        @inject('datasources.db') private DataSource: DbDataSource,
        @inject('services.org-service') private orgUtil: OrgUtility,
        @inject('services.org-graph-query-builder') private orgGraphQuery: OrgGraphQueryBuilder,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INTEGRATION.MANAGE] }
    })
    @post('/mqtt')
    @tags("APIs")
    @response(201, {
        description: 'create mqtt for organization',
        content: {
            'application/json': {
                schema: {
                    title: 'Mqtt',
                    description: 'Mqtt details for organization',
                    type: 'object',
                    properties: mqttProperty
                },
            },
        }
    }
    )
    async createMqtt(
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "MqttRequest",
                        type: "object",
                        required: ["enabled", "brokerHost", "brokerTLSPort", "topicPrefix", "orgId"],
                        properties: Util._objectWithoutProperties(mqttProperty, ['mqttId', 'createdAt', 'updatedAt'])
                    },
                },
            },
        })
        data: Omit<Mqtt, "orgId">

    ): Promise<any | null> {
        try {
            this.info(`createMqtt: Request Body: ${JSON.stringify(data)}`);

            if (this.currentUser.isBusinessAdmin) {
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            if (!data) {
                this.error('createMqtt: Request body not sent');
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }

            let orgId = data.orgId
            const orgRes = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true }, fields: ["orgId", "orgTypeId","mspId"] });
            if (!orgRes) {
                this.error(`createMqtt: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(orgId);
            this.debug(`createMqtt: orgID: ${orgId} ValidateOrg Result: ${JSON.stringify(validateOrg)}`)

            // if (this.currentUser.isMSPAdmin && this.currentUser.permissionId != orgId) {
            //     Util.throwCustomError(403, ErrorMessage.MQTT_NOT_CONFIGURED, ErrorCode.MQTT_NOT_CONFIGURED)
            // }
            if (orgRes?.orgTypeId == CONSTANT.LEVEL_TYPE.SHASTA.ID) {
                this.error(`createMqtt: orgID: ${orgId}, ${ErrorMessage.MQTT_CONFIGURED}`);
                Util.throwCustomError(403, ErrorMessage.MQTT_CONFIGURED, ErrorCode.MQTT_CONFIGURED);
            }
            data = {...data,orgId: orgRes?.mspId}
            orgId = orgRes?.mspId;
            const res: any = await this.mqttRepository.findOne({ where: { orgId: orgId } });
            if (res) {
                this.error(`createMqtt: orgID: ${orgId}, ${ErrorMessage.MQTT_EXISTS}`);
                Util.throwCustomError(409, ErrorMessage.MQTT_EXISTS, ErrorCode.MQTT_EXISTS);
                return;
            }

            try {
                if (!(data.password == undefined) && data.userName == undefined || !(data.userName == undefined) && data.password == undefined) {
                    this.error(`createMqtt: orgID: ${orgId} Error: ${ErrorMessage.REQUIRE_NAME_PASSWORD}`)
                    Util.throwCustomError(
                        400,
                        ErrorMessage.REQUIRE_NAME_PASSWORD,
                        ErrorCode.REQUIRE_NAME_PASSWORD,
                    )
                }

                if ((data.userName?.length < userNameMinLength) || (data.password?.length < passwordMinLength)) {
                    this.error(`createMqtt: orgID: ${orgId} Error: ${ErrorMessage.INCORRECT_MIN_LENGTH}`)
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INCORRECT_MIN_LENGTH,
                        ErrorCode.INCORRECT_MIN_LENGTH,
                    )
                }

                if (data.password && data.password?.length > 0) {
                    const encrypted = this.encrypt(data.password);
                    data.password = encrypted.encryptedData;
                }

                const response = await this.mqttRepository.create(data);

                var result = response;
                if (result.password != null && result.password?.length > 0) {
                    result.password = this.decrypt(result.password);
                }

                return result;
            } catch (e) {
                this.error(`createMqtt: Error creating mqtt: `,e);
                let code = Util.extractErrorCode(e)
                if (code == '23505') {
                    Util.throwCustomError(409, ErrorMessage.MQTT_EXISTS, ErrorCode.MQTT_EXISTS);
                }
                throw e;
            }


        } catch (error: any) {
            this.error(`createMqtt: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INTEGRATION.MANAGE] }
    })
    @put('/mqtt/{id}')
    @tags("APIs")
    @response(201, {
        description: 'update mqtt for organization',
        content: {
            'application/json': {
                schema: {
                    title: 'Mqtt',
                    description: 'Mqtt details for organization',
                    type: 'object',
                    properties: mqttProperty
                },
            },
        }
    }
    )
    async updateMqtt(
        @param({
            name: 'id',
            in: 'path',
            description: 'mqttId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        }) id: number,

        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "MqttUpdateRequest",
                        type: "object",
                        properties: Util._objectWithProperties(mqttProperty, ["enabled", "brokerHost", "brokerTLSPort", "topicPrefix", "userName", "password"])
                    },
                },
            },
        })
        data: Mqtt

    ): Promise<any | null> {
        try {
            this.info(`updateMqtt: Request Body: ${JSON.stringify(data)}`);
            if (this.currentUser.isBusinessAdmin) {
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            if (!data) {
                this.error('updateMqtt: Request body not sent');
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }
            if (Object.keys(data).length == 0) {
                this.error(`updateMqtt: Mqtt details not found`);
                Util.throwCustomError(
                    422,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }

            const res: any = await this.mqttRepository.findOne({ where: { mqttId: id } });
            if (!res) {
                this.error(`${ErrorMessage.MQTT_NOT_FOUND}`);
                Util.throwCustomError(404, ErrorMessage.MQTT_NOT_FOUND, ErrorCode.MQTT_NOT_FOUND);
                return;
            }

            const orgId = data.orgId || res.orgId;
            const orgRes : any = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true }, fields: ["orgId", "orgTypeId","mspId"] });
            if (!orgRes) {
                this.error(`updateMqtt: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }

            const validateOrg = await this.orgUtil.verifyParent(orgId);
            this.debug(`updateMqtt: orgID: ${orgId} ValidateOrg Result: ${JSON.stringify(validateOrg)}`)

            // if (this.currentUser.isMSPAdmin && this.currentUser.permissionId != orgId) {
            //     Util.throwCustomError(403, ErrorMessage.MQTT_NOT_CONFIGURED, ErrorCode.MQTT_NOT_CONFIGURED)
            // }

            if (!(data.password == undefined) && data.userName == undefined || !(data.userName == undefined) && data.password == undefined) {
                this.error(`updateMqtt: orgID: ${orgId} Error: ${ErrorMessage.REQUIRE_NAME_PASSWORD}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.REQUIRE_NAME_PASSWORD,
                    ErrorCode.REQUIRE_NAME_PASSWORD,
                )
            }

            if ((data.userName !== "" && data.userName?.length < userNameMinLength) || (data.password !== "" && data.password?.length < passwordMinLength)) {
                this.error(`updateMqtt: orgID: ${orgId} Error: ${ErrorMessage.INCORRECT_MIN_LENGTH}`)
                Util.throwCustomError(
                    400,
                    ErrorMessage.INCORRECT_MIN_LENGTH,
                    ErrorCode.INCORRECT_MIN_LENGTH,
                )
            }

            if (data.password && data.password?.length > 0) {
                const encrypted = this.encrypt(data.password);
                data.password = encrypted.encryptedData;
            }

            data.updatedAt = new Date();
            data.orgId = orgRes?.mspId || res.orgId;
            await this.mqttRepository.updateById(id, data);

            var result = { ...res, ...data };
            if (result.password != null && result.password?.length > 0) {
                result.password = this.decrypt(result.password);
            }
            return result;
        } catch (error: any) {
            this.error(`updateMqtt: Error: `,error)
            Util.throwInternalError(error)
        }
    }


    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INTEGRATION.MANAGE] }
    })
    @put('/mqtt/test')
    @tags("APIs")
    @response(201, {
        description: 'test mqtt for organization',
        content: {
            'application/json': {
                schema: {
                    title: 'Mqtt',
                    description: 'Mqtt details for organization',
                    type: 'object',
                    properties: mqttProperty
                },
            },
        }
    }
    )
    async testMqtt(
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "MqttTestRequest",
                        type: "object",
                        additionalProperties: false,
                        required: ["brokerHost", "brokerTLSPort", "topicPrefix"],
                        properties: {
                            ...Util._objectWithoutProperties(mqttProperty, ['mqttId', 'createdAt', 'updatedAt', 'orgId', 'enabled']),
                        }
                    },
                },
            },
        })
        data: Omit<Mqtt, "orgId">

    ): Promise<any | null> {
        try {
            this.info(`testMqtt: Request Body: ${JSON.stringify(data)}`);
            if (this.currentUser.isBusinessAdmin) {
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            if (!data) {
                this.error('testMqtt: Request body not sent');
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }

            try {

                const options: any = {
                    port: data.brokerTLSPort,
                    host: data.brokerHost,
                    clientId: 'mqttjs_' + Math.random().toString(16).substr(2, 8),
                    protocol: 'ssl'
                };

                if (!(data.password == undefined) && data.userName == undefined || !(data.userName == undefined) && data.password == undefined) {
                    this.error(`testMqtt: Error: ${ErrorMessage.REQUIRE_NAME_PASSWORD}`)
                    Util.throwCustomError(
                        400,
                        ErrorMessage.REQUIRE_NAME_PASSWORD,
                        ErrorCode.REQUIRE_NAME_PASSWORD,
                    )
                }

                if ((data.userName?.length < userNameMinLength) || (data.password?.length < passwordMinLength)) {
                    this.error(`testMqtt: Error: ${ErrorMessage.INCORRECT_MIN_LENGTH}`)
                    Util.throwCustomError(
                        400,
                        ErrorMessage.INCORRECT_MIN_LENGTH,
                        ErrorCode.INCORRECT_MIN_LENGTH,
                    )
                }

                if (data.userName) { options['username'] = data.userName; }
                if (data.password) { options['password'] = data.password; }

                const res = await this.testMqttConnection(options, data.topicPrefix);
                return res;
            } catch (e) {
                throw e;
            }


        } catch (error: any) {
            this.error(`testMqtt: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INTEGRATION.VIEW] }
    })
    @get('/mqtt')
    @tags("APIs")
    @response(200, {
        description: 'get mqtt for organization',
        content: {
            'application/json': {
                schema: {
                    title: 'Mqtt',
                    description: 'Mqtt details for organization',
                    type: 'object',
                    properties: mqttProperty
                },
            },
        }
    }
    )
    async getMqtt(
        @param({
            name: 'orgId',
            in: 'query',
            description: 'orgId',
            required: true,
            schema: { type: 'integer', minimum: 1 },
        })
        orgId: number
    ): Promise<any | null> {
        try {

            const orgRes = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true }, fields: ['orgId', 'orgTypeId', 'mspId'] });
            if (!orgRes) {
                this.error(`getMqtt: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }
            if (this.currentUser.isBusinessAdmin) {
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            const validateOrg = await this.orgUtil.verifyParent(orgId);

            const res: any = await this.mqttRepository.findOne({ where: { orgId: orgRes?.mspId } });
            if (!res) {
                if([CONSTANT.LEVEL_TYPE.MSP.ID, CONSTANT.LEVEL_TYPE.BUSINESS.ID, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes(orgRes?.orgTypeId!)){
                    return null;
                }
                this.error(`getMqtt: orgID: ${orgId}, ${ErrorMessage.MQTT_NOT_FOUND}`);
                Util.throwCustomError(404, ErrorMessage.MQTT_NOT_FOUND, ErrorCode.MQTT_NOT_FOUND);
                return;
            }

            var result = res;
            if (result.password != null && result.password?.length > 0) {
                result.password = this.decrypt(result.password);
            }
            return result;

        } catch (error: any) {
            this.error(`getMqtt: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    @authenticate({
        strategy: 'auth0-jwt',
        options: { scopes: [PERMISSION.INTEGRATION.VIEW] }
    })
    @get('/organization/{id}/mqtt/trend')
    @tags("APIs")
    @response(200, {
        description: 'get mqtt trend for organization',
        content: {
            'application/json': {
                schema: {
                    title: 'Mqtt',
                    description: 'Mqtt graph data for organization',
                    type: 'object',
                    properties: {
                        ...mqtttrendProperty
                    }
                },
            },
        }
    }
    )
    async getMqttTrend(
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
                this.error(`getMqttTrend: orgID: ${id} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }
            if (this.currentUser.isBusinessAdmin) {
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }
            const validateOrg = await this.orgUtil.verifyParent(id);

            let frequency = diffDays == 0 ? `${freqOneDay}` : `${freqMultiDay}`;

            var orgArray = [] as any;
            if (orgRes?.mspId != undefined && id != orgRes?.mspId) {
               const childrenRes = await this.DataSource.execute(`select children from "Organization" where is_active = true and org_id = ${orgRes?.mspId}`)
               orgArray = childrenRes[0]?.children;
            } else {
               orgArray = orgRes?.children; 
            }

            if (orgArray?.length == 0) {
                return [];
            }

            const countFieldList: string[] = [];
            const returnFieldList: string[] = [];
            const resReturnList: string[] = [];
            if (trendType == 'success') {
                countFieldList.push(`sum(success)::integer as success`)
                resReturnList.push(`coalesce(res.success::integer,0) as success`)
                if (diffDays == 0) {
                    returnFieldList.push(`coalesce(sum(success)::integer,0) as success`)
                } else {
                    returnFieldList.push(`coalesce(mqtt.success,0) as success`)
                }

            } else if (trendType == 'failure') {
                countFieldList.push(`sum(failure)::integer as failure`)
                resReturnList.push(`coalesce(res.failure::integer,0) as failure`)
                if (diffDays == 0) {
                    returnFieldList.push(`coalesce(sum(failure)::integer,0) as failure`)
                } else {
                    returnFieldList.push(`coalesce(mqtt.failure,0) as failure`)
                }
            } else {
                return [];
            }
            if (diffDays == 0) {
                resReturnList.push(`interval as label`);
            }
                
            let graphDataQuery = this.orgGraphQuery.getMqttTrendForOrg({frequency, returnFieldList, orgArray, startDate, endDate, timezoneOffset, countFieldList, resReturnList, diffDays })

            //console.log(graphDataQuery);
            let graphDataResponse = await this.DataSource.execute(graphDataQuery)
            responseObj = diffDays == 0 ? Util.add30minutesToLabel(graphDataResponse) : graphDataResponse
            return responseObj;

        } catch (error: any) {
            this.error(`getMqttTrend: Error: `,error)
            Util.throwInternalError(error)
        }
    }

    async testMqttConnection(options: any, topic: string) {
        return new Promise((resolve) => {
            const client = mqtt.connect(options);

            const connectionPromise = new Promise((resolveConnection) => {
                client.on('connect', () => {
                    this.info(`testMqtt: Connected to MQTT broker: ${options?.host}`);

                    client.publish(topic, 'This is a test message', (err: any) => {
                        if (err) {
                            this.error(`testMqtt: Error publishing message: ${JSON.stringify(err)}`);
                            client.end();
                            resolve({ data: null, error: { message: err.message, code: err.code } });
                        } else {
                            this.info(`testMqtt: Message published successfully on topic: ${topic}`);
                            client.end();
                            resolve({ data: 'Message published successfully', error: null });
                        }
                    });
                });

                client.on('error', (err: any) => {
                    this.error(`testMqtt: Connection error: ${JSON.stringify(err)}`);
                    client.end();
                    resolve({ data: null, error: { message: err.message, code: err.code } });
                });
            });

            // Promise for handling the api gateway timeout of 29 seconds
            const timeoutPromise = new Promise((_, rejectTimeout) => {
                setTimeout(() => {
                    this.error('testMqtt: Connection timeout');
                    client.end();
                    rejectTimeout(new Error('Connection timed out'));
                }, 28000);
            });

            Promise.race([connectionPromise, timeoutPromise])
                .then((result) => resolve(result))
                .catch((error) => resolve({ data: null, error: { message: error.message, code: 'TIMEOUT' } }));

        });
    }

    encrypt(password: any) {
        let cipher = crypto.createCipheriv(algorithm, key, iv);
        let encrypted = cipher.update(password);
        encrypted = Buffer.concat([encrypted, cipher.final()]);
        return { iv: iv.toString('hex'), encryptedData: encrypted.toString('hex') };
    }

    decrypt(text: any) {
        let encryptedText = Buffer.from(text, 'hex');
        let decipher = crypto.createDecipheriv(algorithm, key, iv);
        let decrypted = decipher.update(encryptedText);
        decrypted = Buffer.concat([decrypted, decipher.final()]);
        return decrypted.toString();
    }
}