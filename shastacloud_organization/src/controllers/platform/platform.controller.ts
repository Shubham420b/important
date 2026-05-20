import { inject } from '@loopback/core';

import {
    get,
    param,
    patch,
    post,
    Request,
    requestBody,
    Response,
    response,
    RestBindings,
    tags,
} from '@loopback/rest';
import { AWSBindings, GoogleAPIHandler, KafkaAdminHandler, KafkaBindings, KafkaProducerHandler, RedisBindings, RedisClientHandler, S3ClientHandler, UtilBindings } from '../../components';
import { authenticate, AuthenticationBindings } from '@loopback/authentication';
import PromisePool from '@supercharge/promise-pool';
import { BaseLogger } from '../../logging';
import { OrganizationRepository, VenueRepository } from '../../repositories';
import { repository } from '@loopback/repository';
import { ProviderBindings } from '../../keys';
import { MulterUploader } from '../../types';
import { Organization, organizationResponseProperty } from '../../models';


export class PlatformManageController extends BaseLogger {
    constructor(
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @repository(OrganizationRepository)
        public organizationRepository: OrganizationRepository,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,

    ) {
        super({ method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.PLATFORM.MANAGE] },
    })
    @get('/redis/{key}')
    @response(200, {
        description: '',
        content: {
            'application/json': {
                schema: {}
            }
        }
    })
    async getMacAddressInfo(
        @inject(RedisBindings.CLIENT_HANDLER) redisHandler: RedisClientHandler,

        @param({
            name: 'key',
            in: 'path',
            required: true,
            description: 'macAddress',
            schema: { type: 'string' }
        })
        key: string,
    ): Promise<any> {
        return redisHandler.hGetAll(key)
    }


    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.PLATFORM.MANAGE] },
    })
    @post('/kafka/produce/{topic}')
    @response(200, {
        description: '',
        content: {
            'application/json': {
                schema: {}
            }
        }
    })
    async produceMessage(
        @inject(KafkaBindings.PRODUCER_HANDLER) producer: KafkaProducerHandler,

        @param({
            name: 'topic',
            in: 'path',
            required: true,
            description: 'Kafka topic',
            schema: { type: 'string' }
        })
        topic: string,
        @param({
            name: 'key',
            in: 'query',
            description: 'Used for partitioning',
            schema: { type: 'string' }
        })
        key: string,
        @param({
            name: 'partition',
            in: 'query',
            description: 'Which partition to send the message to.\n it should be a proper integer starting from 0',
            schema: { type: 'integer', minimum: 0 }
        })
        partition: string,
        @param({
            name: 'timestamp',
            in: 'query',
            description: 'The timestamp of when the message was created.\n it should in milliseconds timestamp',
            schema: { type: 'integer', minimum: 1740787200000 }
        })
        timestamp: string,
        @param({
            name: 'headers',
            in: 'query',
            description: 'Metadata to associate with your message.\n it can be a json stringify object',
            schema: { type: 'string' }
        })
        headers: string,

        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "KafkaMessage",
                        type: "object",
                        additionalProperties: true,
                        properties: {

                        }
                    },
                },
            },
        })
        value: any,

    ): Promise<any> {
        if (topic != undefined) {
            topic = topic.trim();
        }
        if (!topic) {
            throw new Error('No topic provided')
        }
        if (key != undefined) {
            key = key.trim();
        }
        if (headers != undefined) {
            headers = JSON.parse(headers.trim());
        }

        if (!value) {
            throw new Error('No value provided')
        }

        if (topic == KAFKA.TOPIC.ORG_TOPIC) {
            throw new Error(topic + ' is not a valid topic')
        }
        const fields = { key: key, timestamp: timestamp, partition: partition, headers: headers };

        const message = Util._objectWithoutUndefined(fields, ['timestamp', 'partition', 'headers', 'key'])
        await producer.send(topic, this.currentUser.identityId, [{
            value: JSON.stringify({
                ...value
            }),
            ...message
        }])
    }
    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.PLATFORM.MANAGE] },
    })
    @post('/kafka/lag/{topic}')
    @response(200, {
        description: '',
        content: {
            'application/json': {
                schema: {}
            }
        }
    })
    async kafkaTopicLag(
        @inject(KafkaBindings.ADMIN_HANDLER) adminHandler: KafkaAdminHandler,

        @param({
            name: 'topic',
            in: 'path',
            required: true,
            description: 'Kafka topic',
            schema: { type: 'string' }
        })
        topic: string,
        @param({
            name: 'groupId',
            in: 'query',
            description: 'Kafka consumer group id',
            schema: { type: 'string' }
        })
        groupId: string,
      

    ): Promise<any> {
        if (topic != undefined) {
            topic = topic.trim();
        }
        if (!topic) {
            throw new Error('No topic provided')
        }
        if (groupId != undefined) {
            groupId = groupId.trim();
        }
        if (!groupId) {
            throw new Error('No group id provided')
        }
        const lagInfo = await adminHandler.getConsumerLag(topic, groupId);
        this.info(`Lag info for topic ${topic} and group ${groupId}:`, JSON.stringify(lagInfo));
        return lagInfo
    }
    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.PLATFORM.MANAGE] },
    })
    @post('/kafka/active-groups/{topic}')
    @response(200, {
        description: '',
        content: {
            'application/json': {
                schema: {}
            }
        }
    })
    async kafkaActiveGroups(
        @inject(KafkaBindings.ADMIN_HANDLER) adminHandler: KafkaAdminHandler,

        @param({
            name: 'topic',
            in: 'path',
            required: true,
            description: 'Kafka topic',
            schema: { type: 'string' }
        })
        topic: string
      

    ): Promise<any> {
        if (topic != undefined) {
            topic = topic.trim();
        }
        if (!topic) {
            throw new Error('No topic provided')
        }
        const activeGroups = await adminHandler.getActiveConsumerGroupsForTopic(topic);
        this.info(`Active consumer groups for topic ${topic}:`, JSON.stringify(activeGroups));
        return activeGroups
    }
    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.PLATFORM.MANAGE] },
    })
    @post('/address-info')
    @response(200, {
        description: '',
        content: {
            'application/json': {
                schema: {}
            }
        }
    })
    async googleAddress(
        @inject(UtilBindings.GOOGLE_API_HANDLER) googleAPI: GoogleAPIHandler,
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "CGWTestRequest",
                        type: "object",
                        properties: {
                            address: { type: "string" },
                            fields: {
                                type: "array",
                                items: { type: "string", enum: ['latitude', 'longitude', 'country', 'timeZone'] }
                            },
                        }
                    },
                },
            },
        })
        data: any,
    ): Promise<any> {
        return googleAPI.describeAddress(data?.address, data?.fields)
    }
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.PLATFORM.MANAGE] } })
    @post('/upload-file', {
        responses: {
            200: {
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                        },
                    },
                },
                description: 'Files and fields',
            },
        },
    })
    async fileUpload(
        @requestBody.file()
        request: Request,
        @inject(RestBindings.Http.RESPONSE) response: Response,
        @inject(ProviderBindings.MULTER_UPLOADER) filehandler: MulterUploader,
        @inject(AWSBindings.S3_HANDLER) s3fileManager: S3ClientHandler,
        @param({
            name: 'bucket',
            in: 'query',
            description: 'Bucket Type',
            required: true,
            schema: { type: 'string', default: 'PRIVATE', enum: ['PUBLIC', 'PRIVATE'] },
        })
        bucket: string,
        @param({
            name: 'prefix',
            in: 'query',
            description: 'Prefix',
            required: false,
            schema: { type: 'string', default: 'email-templates/' },
        })
        prefix: string
    ): Promise<object> {
        return new Promise<object>((resolve, reject) => {
            if (!bucket) {
                this.debug('No bucket specified');
                reject({
                    "statusCode": 400,
                    "message": "No bucket specified",
                    "code": 422
                })
            }
            filehandler(request, response, (err: unknown) => {
                if (err) reject(err);
                else {
                    const file: any = request.file
                    if (!file?.originalname || !file?.mimetype) {
                        reject({
                            "statusCode": 400,
                            "message": "No file specified",
                            "code": 422
                        })
                    }
                    if (prefix == undefined) {
                        prefix = ''
                    } else {
                        prefix = prefix.trim()
                    }
                    const _bucket = bucket == 'PUBLIC' ? process.env.PUBLIC_BUCKET : (bucket == 'PRIVATE' ? process.env.BUCKET : '')
                    const obj = {
                        fieldname: file.fieldname,
                        originalname: file.originalname,
                        encoding: file.encoding,
                        mimetype: file.mimetype,
                        size: file.size,
                        url: `https://${_bucket}.s3.${process.env.REGION}.amazonaws.com/${prefix + file.originalname}`
                    }
                    const params = {
                        Bucket: _bucket,
                        Key: prefix + file.originalname,
                        Body: file.buffer,
                    };
                    s3fileManager.uploadFile(params)
                        .then((_) => resolve(obj))
                        .catch(err => reject(err))
                }
            });
        });
    }
}