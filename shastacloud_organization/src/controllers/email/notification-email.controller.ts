import { BaseLogger } from "../../logging";
import { DbDataSource, ReaderDbDataSource } from '../../datasources';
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
import { Auth0Bindings, Auth0Tenant, AWSBindings, EmailBindings, EmailHandler, emailTemplates, KafkaBindings, KafkaProducerHandler, S3ClientHandler } from '../../components';
import { UserRepository } from "../../repositories";
import { repository } from "@loopback/repository";
import PromisePool from '@supercharge/promise-pool';


export class NotificationEmailController extends BaseLogger{
    constructor(
        @repository(UserRepository) public userRepository: UserRepository,
        @inject('datasources.db') private dataSource: DbDataSource,
        @inject('datasources.reader_db') private readerDataSource: ReaderDbDataSource,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
        @inject(AWSBindings.S3_HANDLER)
        protected s3fileManager: S3ClientHandler,
        @inject(EmailBindings.HANDLER) private emailHandler: EmailHandler,
        @inject(Auth0Bindings.TENANTS) private tenants: Auth0Tenant[],

    ) {
        super({ method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.PLATFORM.MANAGE] } })
    @post('/notification/email')
    @response(200, {
        description: 'Create and send subprocessor notification email',
    })
    async createNotificationEmail(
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
            description: 'The subject line for the subprocessor notification email',
            required: true,
            schema: {
                type: 'string',
                default: 'New Sub-processor Notification | Shasta Cloud',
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
                default: 'user@shasta.cloud',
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
    ): Promise<any | undefined | null> {

        try {
            this.info('Creating subprocessor notification email', { confirmBroadcast, emailSubject, previewEmailAddress });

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
                    400,
                    'No preview email address received in the request',
                    ErrorCode.BODY_NOT_SENT,
                )
            }

            emailSubject = emailSubject ? emailSubject.trim() : '';
            emailHeaderAsset = emailHeaderAsset ? emailHeaderAsset.trim() : '';

            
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

            // Query to get MSP admins who have accepted ToS (GDPR requirement)
            // Only gets users from top-level MSP organizations with admin role
            const query = `
                with res as (
                    select idn.identity_id, idn.top_msp_id, idn.name, idn.email, iro.role_id, iro.org_id 
                    from "Identity" idn
                    join "IdentityRolewithOrg" iro on (iro.identity_id = idn.identity_id)
                    join identity_tos_acceptance ta on ta.identity_id = idn.identity_id
                    where idn.is_active = true 
                    and idn.blocked = false
                    and ta.is_active = true
                ),
                with_org as (
                    select res.* from res
                    join "Organization" on ("Organization".org_id = res.org_id and level = 2)
                )
                select distinct email, name, top_msp_id from with_org 
                join "Role" on "Role".role_id = with_org.role_id
                where 'admin' = any("Role".tags)
            `;

            const data: any = await this.readerDataSource.execute(query);

            if (!data || data.length === 0) {
                this.debug('No eligible recipients found');
                return { count: 0, sent: 0, failed: 0 }
            }

            if (!confirmBroadcast) {
                // Send preview email
                this.emailHandler.send({
                    ...content,
                    email: previewEmailAddress,
                    userName: 'Preview User'
                },
                    CONSTANT.EMAIL.NOTIFICATION_EMAIL, { topMspId: data[0]?.top_msp_id })
                
                this.debug(`Preview mode, hence returning just count: ${data.length}`)
                return { sentTo: previewEmailAddress, count: data.length }
            }

            
            // Send to all MSP admins
            this.info(`Sending broadcast to ${data.length} recipients`);
            const { results, errors } = await PromisePool.withConcurrency(Math.min(5, data.length))
                .for(data)
                .process(async (it: any) => {
                    this.emailHandler.send({
                        ...content,
                        email: it.email,
                        userName: it.name
                    },
                    CONSTANT.EMAIL.NOTIFICATION_EMAIL, { topMspId: it.top_msp_id })

                    await new Promise(resolve => setTimeout(resolve, 200));
                });

            // Log errors
            if (errors.length > 0) {
                this.error(`Failed to send ${errors.length} emails out of ${data.length}`, { errors });
            }

            this.info(`Successfully sent ${results.length} emails out of ${data.length}`);

            return { 
                count: data.length,
                sent: results.length,
                failed: errors.length
            }
        }
        catch (error) {
            this.error('Error creating notification email', { error });
            Util.throwInternalError(error);
        }
    }
}