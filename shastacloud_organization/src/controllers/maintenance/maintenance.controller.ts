/***
 * 
 * Controller class for identity email subscribe and unsubscribe
 * @file identityemail.controller.ts
 * @description maintaining identity email subscribe and unsubscribe, resend email.
 * @author Ajay Kumawat
 * @since 05 March 2023
 */

import { authenticate, AuthenticationBindings } from '@loopback/authentication';
import { inject } from '@loopback/core';
import {
    del,
    get,
    param,
    patch,
    post,
    requestBody,
    response,
    tags,
} from '@loopback/rest';
import { BaseLogger } from '../../logging';
import moment from 'moment';
import PromisePool from '@supercharge/promise-pool';
import { Auth0Bindings, Auth0Tenant, AWSBindings, EmailBindings, EmailHandler, emailTemplates, KafkaBindings, KafkaProducerHandler, S3ClientHandler } from '../../components';
import { DbDataSource, ReaderDbDataSource } from '../../datasources';

export class MaintenanceController extends BaseLogger {
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
        @inject('datasources.reader_db') private readerDataSource: ReaderDbDataSource,
        @inject(AWSBindings.S3_HANDLER)
        protected s3fileManager: S3ClientHandler,
        @inject(EmailBindings.HANDLER) private emailHandler: EmailHandler,
        @inject(Auth0Bindings.TENANTS) private tenants: Auth0Tenant[],
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,

    ) {
        super({ method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.PLATFORM.MANAGE] },
    })
    @get("/maintenance/email-template")
    async getEmailTemplate(
        @param({
            name: 'mspTenantId',
            in: 'query',
            description: 'The tenant ID of the MSP organization for which to fetch the email template',
            schema: { type: 'number' },
        })
        mspTenantId: number,
    ) {
        try {
            const tenant = this.tenants.find((it: Auth0Tenant) => it.rootOrg.orgId == mspTenantId) || this.tenants.filter(tenant => tenant.isShasta)[0];
            let templateType = tenant.rootOrg.orgTypeId == CONSTANT.LEVEL_TYPE.SHASTA.ID ? 'Shasta' : 'Msp';
            return emailTemplates[`get${templateType}BroadcastSample` as keyof typeof emailTemplates](tenant.commonText, tenant.supportEmail);

        } catch (e) {
            this.error(`Error: ${e}`, e);
            Util.throwInternalError(e)
        }
    }
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.PLATFORM.MANAGE] } })
    @post('/maintenance/email')
    @response(200, {
    })
    async sendMaintenanceMail(

        @requestBody({ content: { 'text/plain': {} } }) htmlContent: string,
        @param({
            name: 'confirmBroadcast',
            in: 'query',
            description: 'When true, broadcasts the notification to all recipients. When false or not provided, sends the email only to the specified preview email address for verification.',
            required: false,
            schema: { type: 'boolean', default: false },
        })
        confirmBroadcast: boolean,
        @param({
            name: 'emailSubject',
            in: 'query',
            description: 'The subject line for the maintenance notification email',
            required: true,
            schema: {
                type: 'string',
                default: `${moment().format('MMMM')} Update (3.4) - Cloud Maintenance Window | Shasta Cloud`,
                //example: 'Scheduled Maintenance Notification - June 2023'
            },
        })
        emailSubject: string,
        @param({
            name: 'previewEmailAddress',
            in: 'query',
            description: 'Email address that will receive a preview of the notification when not in broadcast mode',
            required: false,
            schema: {
                type: 'string',
                format: 'email',
                default: 'c-akumawat@shasta.cloud',
            },
        })
        previewEmailAddress: string,
        @param({
            name: 'emailHeaderAsset',
            in: 'query',
            description: 'Filename of the image asset to be displayed in the email header. Must be pre-uploaded to the email-templates folder in S3 bucket. Allowed formats: .jpg, .jpeg, .png, .gif',
            required: false,
            schema: {
                type: 'string',
                default: '',
                pattern: '^[^\\/\0?%*:|"<>]+\\.(jpg|jpeg|png|gif)$',
            },
        })
        emailHeaderAsset: string,
        @param({
            name: 'excludedRecipients',
            in: 'query',
            description: 'Comma-separated list of email addresses to exclude from the notification',
            required: false,
            schema: { type: 'string', default: '' },
        })
        excludedRecipients: string,
        @param({
            name: 'mspTenantId',
            in: 'query',
            required: true,
            description: 'The tenant ID of the MSP organization for the maintenance notification',
            schema: { type: 'number' },
        })
        mspTenantId: number,
        @param({
            name: 'notifyAllOrgUsers',
            in: 'query',
            description: 'When true, sends the maintenance notification to all users in the specified organization. When false, only organization administrators will receive the notification.\n Note: For Shasta Tenant, this will be ignored',
            required: false,
            schema: { type: 'boolean', default: false },
        })
        notifyAllOrgUsers: boolean,
    ): Promise<any | undefined | null> {
        try {
            this.debug(`confirmBroadcast: ${confirmBroadcast}, emailSubject: ${emailSubject}, previewEmailAddress: ${previewEmailAddress}, emailHeaderAsset: ${emailHeaderAsset}, excludedRecipients: ${excludedRecipients}, mspTenantId: ${mspTenantId}, notifyAllOrgUsers: ${notifyAllOrgUsers}`);
            if (!htmlContent) {
                this.debug('Request body not sent');
                Util.throwCustomError(
                    404,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }
            if (!confirmBroadcast && !previewEmailAddress) {
                this.debug('No preview email address received');
                Util.throwCustomError(
                    404,
                    'No preview email address received in the request',
                    422,
                )
            }
            emailSubject = emailSubject ? emailSubject.trim() : '';
            emailHeaderAsset = emailHeaderAsset ? emailHeaderAsset.trim() : '';

            let excludedRecipientsQuery = ''
            if (excludedRecipients) {
                const _excludedRecipients = Util.toArray(excludedRecipients ? excludedRecipients.trim() : '', false);
                _excludedRecipients.map((it: any) => {
                    if (!Util.emailVerify.value.test(it)) {
                        this.debug(`Skip email ${it} is invalid`);
                        Util.throwCustomError(422, ErrorMessage.INVALID_EMAIL + ': ' + it, ErrorCode.INVALID_EMAIL)
                    }
                })
                excludedRecipientsQuery = _excludedRecipients.length ? `and email not in (${_excludedRecipients.map((it: string) => "'" + it + "'")})` : ''
            }
            if (emailHeaderAsset && !await this.s3fileManager.exists(`email-templates/${emailHeaderAsset.trim()}`, { Bucket: process.env.PUBLIC_BUCKET })) {
                this.debug('Email header asset does not exist: ' + emailHeaderAsset);
                Util.throwCustomError(
                    400,
                    'Email header asset does not exist',
                    422,
                )
            }

            const content = {
                subject: emailSubject,
                img: emailHeaderAsset ? `https://${process.env.PUBLIC_BUCKET}.s3.${process.env.REGION}.amazonaws.com/email-templates/${emailHeaderAsset}` : '',
                htmlContent: htmlContent,
            }
            if (!confirmBroadcast) {
                this.emailHandler.send({
                    ...content,
                    email: previewEmailAddress,
                    userName: 'Identity'
                },
                    CONSTANT.EMAIL.BROADCAST, { topMspId: mspTenantId })
            }

            const tenant = this.tenants.find((it: Auth0Tenant) => it.rootOrg.orgId == mspTenantId);
            if (!tenant) {
                this.debug('No tenant found for MSP tenant ID ' + mspTenantId);
                Util.throwCustomError(
                    404,
                    'No tenant found for MSP tenant ID ' + mspTenantId,
                    422,
                )
            }
            let orgType = tenant.rootOrg.orgTypeId == CONSTANT.LEVEL_TYPE.SHASTA.ID ? 'Shasta' : 'Msp';

            let query = ''
            if (orgType == 'Msp') {
                if (notifyAllOrgUsers) {
                    query = `select name, email, top_msp_id from public."Identity" where is_active = true and blocked = false and top_msp_id = ${mspTenantId} ${excludedRecipientsQuery}`
                } else {
                    query = `with res as (
                            select idn.identity_id, idn.top_msp_id,idn.name, idn.email, iro.role_id, iro.org_id from "Identity"  idn
                            join  "IdentityRolewithOrg" iro on (iro.identity_id = idn.identity_id)
                            where top_msp_id = ${mspTenantId} and is_active = true and blocked = false ${excludedRecipientsQuery}
                        ),
                        with_org as (
                        select res.* from res
                            join "Organization" on ("Organization".org_id = res.org_id and level = 2)
                        )
                        select  distinct email, name, top_msp_id from with_org 
                        join "Role" on "Role".role_id = with_org.role_id
                        where 'admin' = any("Role".tags)`
                }
            } else if (orgType == 'Shasta') {
                const mspIds = this.tenants.filter((it: Auth0Tenant) => it.rootOrg.orgId != tenant.rootOrg.orgId).map((item: Auth0Tenant) => item.rootOrg.orgId);
                const orgUserCheck = mspIds?.length ? `and top_msp_id not in (${mspIds?.join(',')})` : ''
                query = `select name, email, top_msp_id from public."Identity" where is_active = true and blocked = false ${orgUserCheck} ${excludedRecipientsQuery}`
            }

            this.debug(`Query: ${query}`)
            const data: any = await this.readerDataSource.execute(
                query
            )
            if (!confirmBroadcast) {
                this.debug(`Preview mode, hence returning just count: ${data.length}`)
                return { sentTo: previewEmailAddress, count: data.length }
            }

            PromisePool.withConcurrency(Math.min(5, data.length))
                .for(data)
                .process(async (it: any) => {
                    try {
                        this.emailHandler.send({
                            ...content,
                            email: it.email,
                            userName: it.name
                        },
                            CONSTANT.EMAIL.BROADCAST, { topMspId: it.top_msp_id })

                        await new Promise(resolve => setTimeout(resolve, 200));
                    }
                    catch (e) {
                        this.error(`sendMaintenanceMail: [email: ${it.email}]: `, e)
                    }
                })
            return { count: data.length }

        } catch (e) {
            this.error(`sendMaintenanceMail: Error: `, e)
            Util.throwInternalError(e);
        }
    }
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [] } })
    @get('/maintenance', {
        responses: {
            200: {
                description: 'Maintenance Mode',
                content: {
                    'application/json': {
                         schema: {
                            type: 'object',
                            properties: {
                                title: { type: 'string', default: 'We’re Updating Cloud Service' },
                                shortTitle: { type: 'string', default: `Maintenance Window: 12:00am–3:00am PT, ${moment().utc().subtract(10, 'hours').format('MMM DD, YY')}` },
                                description: { type: 'string', default: `The system is undergoing scheduled maintenance to bring you new improvements ${moment().utc().subtract(10, 'hours').format('MMM DD, YY')}` },
                                graphics: { type: 'boolean', default: true },
                                updatedAt: {
                                    type: 'string',
                                    format: 'date-time',
                                },
                                createdAt: {
                                    type: 'string',
                                    format: 'date-time',
                                },
                                isActive: { type: 'boolean', default: true },
                            }
                        }
                    }
                }
            }
        },
        summary: 'Get the maintenance mode',
        description: 'If the mode is active, then receive all needed information; otherwise, receive an object with the "isActive" value set to false.',
    })
    @tags('APIs')
    async getMaintenance(

    ): Promise<any> {

        try {
            const result: any = await this.readerDataSource.execute(`select title, short_title as "shortTitle", description, graphics, created_at as "createdAt", updated_at as "updatedAt", is_active as "isActive" from maintenance where is_active = true`);
            const data = result?.length > 0 ? result[0] : {isActive: false, title: null, shortTitle: null, description: null, graphics: false, createdAt: null, updatedAt: null};
            this.info(`res: ${JSON.stringify(data)}`);
            return data;
        } catch (e) {
            this.error(`Error:`, e)
            Util.throwInternalError(e)
        }

    }
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ITYPE.MANAGE] } })
    @tags('APIs')
    @post('/maintenance', {
        responses: {
            201: {
                description: 'Maintenance Mode',
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            properties: {
                                title: { type: 'string', default: 'We’re Updating Cloud Service' },
                                shortTitle: { type: 'string', default: `Maintenance Window: 12:00am–3:00am PT, ${moment().utc().subtract(10, 'hours').format('MMM DD, YY')}` },
                                description: { type: 'string', default: `The system is undergoing scheduled maintenance to bring you new improvements ${moment().utc().subtract(10, 'hours').format('MMM DD, YY')}` },
                                graphics: { type: 'boolean', default: true },
                                updatedAt: {
                                    type: 'string',
                                    format: 'date-time',
                                },
                                createdAt: {
                                    type: 'string',
                                    format: 'date-time',
                                },
                                isActive: { type: 'boolean', default: true },
                            }
                        }
                    }
                }
            }
        },
        summary: 'Create Maintenance Mode',
        description: 'When you enable maintenance mode, it will be activated immediately.'
    })
    async createMaintenance(
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "MaintenanceRequest",
                        type: "object",
                        required: ["title", "shortTitle", "description"],
                        properties: {
                            title: { type: 'string', default: 'We’re Updating Cloud Service' },
                            shortTitle: { type: 'string', default: `Maintenance Window: 12:00am–3:00am PT, ${moment().utc().subtract(10, 'hours').format('MMM DD, YY')}` },
                            description: { type: 'string', default: `The system is undergoing scheduled maintenance to bring you new improvements ${moment().utc().subtract(10, 'hours').format('MMM DD, YY')}` },
                            graphics: { type: 'boolean', default: true }
                        }
                    },
                },
            },
        })
        data: any,
        @inject(KafkaBindings.PRODUCER_HANDLER) producer: KafkaProducerHandler,
        
    ): Promise<any> {
        try {
            if (!data) {
                this.error('Request body not sent');
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }
            this.debug('Request body: ' + JSON.stringify(data));
            const isExist: any = await this.dataSource.execute(`select * from maintenance where is_active = true`);
            if (isExist?.length > 0) {
                this.error('Maintenance mode is already active');
                Util.throwCustomError(
                    400,
                    ErrorMessage.MAINTENANCE_MODE_ACTIVE,
                    ErrorCode.MAINTENANCE_MODE_ACTIVE,
                )
            }
            const query = `INSERT INTO "public"."maintenance"("title","short_title","description","graphics","created_at") 
                                    VALUES($1,$2,$3,$4,$5::TIMESTAMP WITH TIME ZONE)
                                    returning title, short_title as "shortTitle", description, graphics, created_at as "createdAt", updated_at as "updatedAt", is_active as "isActive"`
            const result: any = await this.dataSource.execute(query, [data?.title, data?.shortTitle, data?.description, data?.graphics ?? true, JSON.stringify(new Date())]);
            this.debug('result: ' + JSON.stringify(result));

             let body: any = {
                id: this.currentUser?.identityId,
                message: {
                    category: 'MAINTENANCE_MODE_ON',
                    data: result[0]
                }
            }
            producer.send(
                KAFKA.TOPIC.CLOUD_WEB_SOCKET,
                this.currentUser?.identityId,
                [{value: JSON.stringify( {
                    id: this.currentUser?.identityId,
                    message: {
                        category: KAFKA.CATEGORY.MAINTENANCE_MODE,
                        data: body
                    }
                })}]
            );
            return result?.length > 0 ? result[0] : {};
        } catch (e) {
            this.error(`Error:`, e)
            Util.throwInternalError(e)
        }

    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ITYPE.MANAGE] } })
    @tags('APIs')
    @del('/maintenance',
        {
            responses: {
                204: {
                    description: 'Maintenance Mode',
                }
            },
            summary: 'Delete the maintenance mode',
            description: 'Deleting maintenance mode, it won\'t throw error if the record is not found',
        }
    )
    async delete(
    @inject(KafkaBindings.PRODUCER_HANDLER) producer: KafkaProducerHandler,

    ): Promise<any> {
        try {
            const isExist: any = await this.dataSource.execute(`select * from maintenance where is_active = true`);
            if (isExist?.length > 0) {
                this.error('Maintenance mode is already active');
                await this.dataSource.execute(`update maintenance set is_active = false, updated_at = $1::TIMESTAMP WITH TIME ZONE where is_active = true`, [JSON.stringify(new Date())])
               let body: any = {
                id: this.currentUser?.identityId,
                message: {
                    category: 'MAINTENANCE_MODE_OFF',
                    data: {isActive: false}
                }
            }
            producer.send(
                KAFKA.TOPIC.CLOUD_WEB_SOCKET,
                this.currentUser?.identityId,
                [{value: JSON.stringify( {
                    id: this.currentUser?.identityId,
                    message: {
                        category: KAFKA.CATEGORY.MAINTENANCE_MODE,
                        data: body
                    }
                })}]
            );
            }
        } catch (e) {
            this.error(`Error:`, e)
            Util.throwInternalError(e)
        }

    }


}
