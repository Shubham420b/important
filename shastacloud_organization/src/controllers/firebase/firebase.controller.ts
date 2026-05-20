import { inject } from '@loopback/core';

import {
    del,
    get,
    param,
    post,
    requestBody,
    response,
    tags,
} from '@loopback/rest';
import { FirebaseBindings, NotificationHandler } from '../../components';
import { authenticate, AuthenticationBindings } from '@loopback/authentication';
import { BaseLogger } from '../../logging';
import { dateProperty, venueIdPathProperty } from '../../models';
import { OrgUtility } from '../../services';
import { DbDataSource, ReaderDbDataSource } from '../../datasources';

export interface NotificationSubscription {
    deviceToken: string;
    identityId: string;
    venueId: number;
    expiredAt?: string | null;
    createdAt?: string | null;
    updatedAt?: string | null;
}

export class FirebaseController extends BaseLogger  {
    constructor(
        @inject(FirebaseBindings.NOTIFICATION_HANDLER)
        private notificationHandler: NotificationHandler,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) 
        private currentUser: IdentityContext = {} as IdentityContext,
        @inject('services.org-utility') private orgutil: OrgUtility,   
        @inject('datasources.db') private dataSource: DbDataSource, 
        @inject('datasources.reader_db') private readerDataSource: ReaderDbDataSource,
    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true },
    })

    @post('/venues/{id}/notifications-subscribe')
    @tags("APIs")
    @response(200, {
        description: 'Notification Subscription Response',
        content: {
            'application/json': {
                schema: {
                    type: 'object',
                    properties: {
                        deviceToken: {type: 'string'},
                        identityId: {type: 'string'},
                        venueId: {type: 'number'},
                        expiredAt: dateProperty,
                        createdAt: dateProperty,
                        updatedAt: dateProperty,
                    },
                },
            },
        },
    })
    async subscribe(
        @param(venueIdPathProperty) id: number,
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "Notification-Subscription-Request",
                        type: "object",
                        required: ["deviceToken"],
                        properties: {
                            "deviceToken": { type: "string" },
                        }
                    },
                },
            },
        })
        body: {deviceToken: string},
    ): Promise<NotificationSubscription | {}>
    {
        const identityId = this.currentUser.identityId as string;
        try {
            this.info(`Request Body: ${JSON.stringify(body)}`);
            if (!body) {
                this.debug(`No body sent by user ${identityId}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT
                )
            }
            const res = await this.readerDataSource.execute(
                `select org_id, venue_type from "Venue" where venue_id = $1 and is_active = true`, [id]);
            if(!res?.length){
                this.debug(`Venue ${id} not found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND
                )
            }

            if(res[0].venue_type != 1) {
                this.debug(`Venue ${id} is not a site venue.`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.NOT_A_SITE_VENUE,
                    ErrorCode.NOT_A_SITE_VENUE
                )
            }

            await this.orgutil.verifyParent(res[0].org_id)
            this.orgutil.verifyVenueLevel({ venueId: id, sessionId: res[0].org_id })

            const existingSubscription = await this.readerDataSource.execute(
                `select * from public.notification_subscriptions where device_token = $1 and identity_id = $2 and venue_id = $3`, [body.deviceToken, identityId, id])

            if (existingSubscription.length) {
                this.debug(`Duplicate subscription for user ${identityId}, venue ${id}, and device token ${body.deviceToken}`);
                Util.throwCustomError(
                    409,
                    ErrorMessage.DUPLICATE_SUBSCRIPTION,
                    ErrorCode.DUPLICATE_SUBSCRIPTION,
                );
            }

            const now = new Date();
            const expiredAt = new Date(now.getTime() + 2 * 60 * 60 * 1000);

            const insert_query = `
            INSERT INTO public.notification_subscriptions(
            device_token, identity_id, venue_id, expired_at, created_at, updated_at
            ) VALUES ($1, $2, $3, $4::TIMESTAMP WITH TIME ZONE, $5::TIMESTAMP WITH TIME ZONE, $6::TIMESTAMP WITH TIME ZONE)
            
            RETURNING device_token AS "deviceToken", identity_id AS "identityId", venue_id AS "venueId", expired_at AS "expiredAt", created_at AS "createdAt", updated_at AS "updatedAt"`;

            const response =  await this.dataSource.execute(insert_query, [
                body.deviceToken, 
                identityId, 
                id, 
                JSON.stringify(expiredAt), 
                JSON.stringify(now), 
                JSON.stringify(now)
            ])
            return response[0]    
        }
        catch (error) {
            this.error(`Failed to subscribe user ${identityId}:`, error);
            throw error;
        }
    };


    @authenticate({ strategy: "auth0-jwt", options: { scopes: [PERMISSION.VENUE.VIEW]} })
    @get('/venues/{id}/notifications-status')
    @tags("APIs")
    @response(200, {
        description: 'Notification Subscription Status',
        content: {
            'application/json': {
                schema: {
                    type: 'object',
                    properties: {
                        deviceToken: { type: 'string' },
                        identityId: { type: 'string' },
                        venueId: { type: 'number' },
                        expiredAt: dateProperty,
                        createdAt: dateProperty,
                        updatedAt: dateProperty,
                    },
                },
            },
        },
    })
    async getStatus(
        @param(venueIdPathProperty) id: number,
        @param.query.string('deviceToken', { required: true }) deviceToken: string,
    ): Promise<NotificationSubscription | {}> 
    {
        try {
            const identityId = this.currentUser.identityId as string;

            const res = await this.readerDataSource.execute(
                `select org_id, venue_type from "Venue" where venue_id = $1 and is_active = true`, [id]);

            if(!res?.length){
                this.debug(`Venue ${id} not found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND
                )
            }
            await this.orgutil.verifyParent(res[0].org_id)
            if(res[0].venue_type != 1) {
                this.debug(`Venue ${id} is not a site venue.`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.NOT_A_SITE_VENUE,
                    ErrorCode.NOT_A_SITE_VENUE
                )
            }
            const dbResult = await this.readerDataSource.execute(
                `select * from public.notification_subscriptions where device_token = $1 and identity_id = $2 and venue_id = $3`
                , [deviceToken, identityId, id])


            if (!dbResult.length) {
                this.warn(`No active subscription found for user ${identityId}, venue ${id}, deviceToken ${deviceToken}`);
                return {}; 
            }

            const subscription: NotificationSubscription = {
                deviceToken: dbResult[0].device_token,
                identityId: dbResult[0].identity_id,
                venueId: dbResult[0].venue_id,
                expiredAt: dbResult[0].expired_at,
                createdAt: dbResult[0].created_at,
                updatedAt: dbResult[0].updated_at,
            };

            const currentTime = new Date();
            if (subscription.expiredAt && currentTime > new Date(subscription.expiredAt)) {
                this.warn(`Subscription for user ${identityId}, venue ${id}, deviceToken ${deviceToken} has expired.`);

                await this.dataSource.execute(
                    `Delete from public.notification_subscriptions where device_token = $1 and identity_id = $2 and venue_id = $3`
                    , [deviceToken, identityId, id]
                )
                return {}; 
            }

            return subscription

        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e);
        }
    };


    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.VENUE.VIEW] },
    })
    @del('/venues/{id}/notifications-unsubscribe')
    @tags("APIs")
    @response(204, {
        description: "Notification Unsubscribe Response",
    })
    async unsubscribe(
        @param(venueIdPathProperty) id: number,
        @param.query.string('deviceToken', { required: true }) deviceToken: string,
    ): Promise<void> 
    {
        try {
            const identityId = this.currentUser.identityId as string;
            const res = await this.readerDataSource.execute(
                `select org_id, venue_type from "Venue" where venue_id = $1 and is_active = true`, [id]);

            if(!res?.length){
                this.debug(`Venue ${id} not found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND
                )
            }
            await this.orgutil.verifyParent(res[0].org_id)
            if(res[0].venue_type != 1) {
                this.debug(`Venue ${id} is not a site venue.`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.NOT_A_SITE_VENUE,
                    ErrorCode.NOT_A_SITE_VENUE
                )
            }
            const subscription = await this.readerDataSource.execute(
                `select * from public.notification_subscriptions where device_token = $1 and identity_id = $2 and venue_id = $3`
                , [deviceToken, identityId, id])

            if (!subscription.length) {
                this.debug(`No active subscription found for user ${identityId}, venue ${id}, deviceToken ${deviceToken}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.SUBSCRIPTION_NOT_FOUND,
                    ErrorCode.SUBSCRIPTION_NOT_FOUND
                );    
            }

            await this.dataSource.execute(
                `Delete from public.notification_subscriptions where device_token = $1 and identity_id = $2 and venue_id = $3`, [deviceToken, identityId, id]
            )

            this.info(`Successfully unsubscribed user ${identityId} from venue ${id}`);

        } catch (e) {
            this.error(`Error: `,e);
            Util.throwInternalError(e);
        }
    };

    @authenticate({ strategy: "auth0-jwt", options: { scopes: [PERMISSION.VENUE.VIEW]} })
    @post('/sendNotification')
    async create(
            @requestBody({
                content: {
                    "application/json": {
                        schema: {
                            title: "push_notification_send_request",
                            type: "object",
                            additionalProperties: false,
                            required: ["deviceTokens", "title", "body", "data"],
                            properties: {
                                "deviceTokens": {
                                    type: "array",
                                    items: { type: "string" }
                                },
                                "title": {
                                    type: "string"
                                },
                                "body": {
                                    type: "string"
                                },
                                "data": {
                                    type: "object",
                                    description: "Custom key-value data payload"
                                }
                            }
                        },
                    },
                },
            })
            message: any
        )
        {
        const { deviceTokens, title, body, data } = message;
    
        try {
            const response = await this.notificationHandler.sendPushNotification(deviceTokens, title, body, data);
            return response
        } catch (error) {
            console.log('Failed to send notification:', error);
            throw error;
        }
    };



}