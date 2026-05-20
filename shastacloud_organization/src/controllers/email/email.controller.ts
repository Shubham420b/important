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
    repository
} from '@loopback/repository';
import {
    get,
    param,
    post,
    put,
    Request,
    requestBody,
    Response,
    response,
    RestBindings,
    tags
} from '@loopback/rest';
import { Identity, unsubscribeProperty, userIdPathProperty, userProperty } from '../../models';
import {OrgUtility } from '../../services';
import { BaseLogger } from '../../logging';
import { Auth0Bindings, Auth0Tenant, EmailBindings, EmailHandler, emailTemplates, ManagementClientHandler, UtilBindings, RoleCache, CacheBindings } from '../../components';
import { ReaderUserRepository } from '../../repositories';
import { UnsubscribeRepository } from '../../repositories/unsubscribe.repository';


export class EmailController extends BaseLogger {
    constructor(
        @repository(ReaderUserRepository)
        public readerUserRepository: ReaderUserRepository,
        @repository(UnsubscribeRepository)
        public unsubscribeRepository: UnsubscribeRepository,
        @inject('services.org-utility') private orgutil: OrgUtility,
        @inject(Auth0Bindings.MGMT_HANDLER) 
        private mgmtClientHandler: ManagementClientHandler,
        @inject(EmailBindings.HANDLER) private emailHandler: EmailHandler,
        @inject(RestBindings.Http.RESPONSE) protected response: Response,
        @inject(Auth0Bindings.TENANTS) private tenants: Auth0Tenant[],
        @inject(CacheBindings.ROLE_CACHE) private roleCache: RoleCache,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,

    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    @get('/identity/unsubscribe')
    @response(200, {
        description: 'Unsubscribe User from the Mailing List',
        content: {
            'text/html': {
                schema: {
                    type: 'object',
                    properties: Util._objectWithoutProperties(unsubscribeProperty, ['token'])
                }
            },
        },
    })
    async unsubscribeUser(
        @param({
            name: 'email',
            in: 'query',
            required: true,
            description: 'unsubscriber email',
            schema: { type: 'string' }
        })
        email: string,
        @param({
            name: 'token',
            in: 'query',
            required: true,
            description: 'unsubscriber token',
            schema: { type: 'string' }
        })
        token: string
    ): Promise<void> {
        try {
            if (!email || !token) {
                this.error(`Required Parameters Not Found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.REQUIRED_PARAMETERS,
                    ErrorCode.REQUIRED_PARAMETERS,
                )
            }
            email = email.trim();
            var _data = await this.readerUserRepository.execute(`
            select token, top_msp_id from "Identity" 
                where email ilike '${email}' 
                    and is_active = true`)
            _data = _data?.length ? _data[0] : null;
            if (!_data) {
                this.error(`Identity Doesn't Exists in the System`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.NOT_AUTHORIZED,
                    ErrorCode.NOT_AUTHORIZED,
                )
            }
            else if (_data.token !== token) {
                this.error(`Identity Token: ${token} is not Valid`);
                Util.throwCustomError(
                    409,
                    ErrorMessage.NOT_AUTHORIZED,
                    ErrorCode.NOT_AUTHORIZED,
                )
            } else {
                const userCheck = await this.readerUserRepository.execute(`select * from "Unsubscribe" where email ilike '${email}'`)
                if (userCheck.length) {
                    this.debug(`Identity with email: ${email} has already Unsubscribed!`);
                }else{
                    await this.unsubscribeRepository.create({ email: email });
                }
                const tenant = this.tenants.find((it: Auth0Tenant) => it.rootOrg.orgId == _data?.top_msp_id) || this.tenants.filter(tenant => tenant.isShasta)[0];
                let templateType = tenant.rootOrg.orgTypeId == CONSTANT.LEVEL_TYPE.SHASTA.ID ? 'Shasta' : 'Msp';
                let unSubscribe = emailTemplates[`generate${templateType}UnSubscribeEmailTemplate` as keyof typeof emailTemplates]({commonText: tenant.commonText, email: email, token: token, webHost: tenant.webHost});
                this.response.send(unSubscribe);
                this.response.status(200);
            }

        } catch (e) {
            this.error(`Error: `,e)
            Util.throwInternalError(e)
        }

    }

    @get('/identity/subscribe')
    @response(200, {
        description: 'User Subscribed',
    })
    async subscribeUser(
        @param({
            name: 'email',
            in: 'query',
            required: true,
            description: 'Subscriber email',
            schema: { type: 'string', }
        })
        email: string,
        @param({
            name: 'token',
            in: 'query',
            required: true,
            description: 'Subscriber token',
            schema: { type: 'string', }
        })
        token: string
    ): Promise<void> {
        try {
            if (!email || !token) {
                Util.throwCustomError(
                    404,
                    ErrorMessage.REQUIRED_PARAMETERS,
                    ErrorCode.REQUIRED_PARAMETERS,
                )
            }
            email = email.trim();
            var _data = await this.readerUserRepository.execute(`
            select token, top_msp_id from "Identity" 
                where email ilike '${email}' 
                    and is_active = true`)
            _data = _data?.length ? _data[0] : null;
            
           if (!_data) {
                this.error(`Identity with email ${email} Doesn't Exists in the System`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.IDENTITY_NOT_FOUND,
                    ErrorCode.IDENTITY_NOT_FOUND,
                )
            }
            else if (_data.token !== token) {
                this.error(`Identity Token: ${token} is not Valid`);
                Util.throwCustomError(
                    409,
                    ErrorMessage.NOT_AUTHORIZED,
                    ErrorCode.NOT_AUTHORIZED,
                )
            } else {
                const userCheck = await this.readerUserRepository.execute(`select * from "Unsubscribe" where email ilike '${email}'`)
                if (!userCheck?.length) {
                    this.debug(`Identity with email ${email} already subscribed`);
                }else{
                    await this.unsubscribeRepository.deleteById(userCheck[0]?.unsubscribed_id);
                }


                const tenant = this.tenants.find((it: Auth0Tenant) => it.rootOrg.orgId == _data?.top_msp_id) || this.tenants.filter(tenant => tenant.isShasta)[0];
                let templateType = tenant.rootOrg.orgTypeId == CONSTANT.LEVEL_TYPE.SHASTA.ID ? 'Shasta' : 'Msp';

                let reSubscribe = emailTemplates[`generate${templateType}SubscribeEmailTemplate` as keyof typeof emailTemplates]({commonText: tenant.commonText});

                this.response.send(reSubscribe);
                this.response.status(200);
            }

        } catch (e) {
            this.error(`Error: `,e)
            Util.throwInternalError(e)
        }

    }
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.IDENTITY.UPDATE] } })
    @put('/identity/{id}/resend')
    @tags("APIs")
    @response(200, {
        description: 'Resend Identity model instance',
        content: {
            'application/json': {
                schema: {
                    type: 'object',
                    properties: Util._objectWithoutProperties(userProperty, ['isActive', 'auth0UserId']),
                }
            },
        },
    })
    async resendUserInvite(
        @param(userIdPathProperty) id: string
    ): Promise<Identity | undefined | null> {
        try {
            const identity = await this.readerUserRepository.findOne({ where: { identityId: id, isActive: true, blocked: false } });

            if (!identity) {
                this.debug(`User ${id} not found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INVITE_NOT_FOUND,
                    ErrorCode.INVITE_NOT_FOUND,
                )
            }

            if (identity?.lastLogin) {
                this.debug(`User ${id} has already been logged in`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_RESENT_INVITE,
                    ErrorCode.INVALID_RESENT_INVITE,
                )
            }

            const orgId:any = this.currentUser.sessionId;
            await this.orgutil.verifyHierarchyOnly( this.currentUser.permissionId,orgId);
            const query = `Select * from "IdentityRolewithOrg" where identity_id = '${id}' and org_id = ${this.currentUser.sessionId}`;
            const user = await this.readerUserRepository.execute(query);

            if(user.length == 0){
                this.error(`User ${id} not found in IdentityRolewithOrg`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.INVITE_NOT_FOUND,
                    ErrorCode.INVITE_NOT_FOUND,
                )
            }
            const userCheck = await this.readerUserRepository.execute(`select email from "Unsubscribe" where email = $1`,[identity?.email])
            if(userCheck?.length){
                this.debug(`User ${id} is already unsubscribed`);
                Util.throwCustomError(
                    403,
                    ErrorMessage.INVALID_RESENT_INVITE,
                    ErrorCode.INVALID_RESENT_INVITE,
                )
            }
        

            let newPassword = Util.generatePassword()
            let data = { 'name': identity?.userName, password: newPassword }
            
            const updateUser: any = this.mgmtClientHandler.updateUser({id: identity?.auth0UserId ? identity?.auth0UserId : '', ...data}, {topMspId: identity.topMspId});
            if (updateUser.error) {
                this.error(`Error updateUser: `, updateUser.error);
                Util.throwAuth0Error(updateUser.error);
            }
            const orgData = (await this.readerUserRepository.execute(`select display_name from "Organization" where org_id = $1`,[identity?.orgId]))[0];
          
            const roleIds: number[] = user.map((it:any)=>it.role_id);
            const roleName: string = await this.roleCache.getRoleName(roleIds);

            let user_data = {
                "email": identity?.email,
                "org_name": orgData?.display_name,
                "user_role": roleName,
                "username": identity?.userName,
                "password": newPassword,
                "token": identity?.token ?? "",
                "base": process.env.BASE_URL
            }
            this.emailHandler.send(user_data, CONSTANT.EMAIL.NEW_INVITE_USER, {topMspId: identity?.topMspId});
            return identity;
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`)
            Util.throwInternalError(e);
        }
    }
    
    @post('/testemail')
    @response(200, {
        description: 'Get sample emails',
        content: {
            'text/html': {
                schema: {
                    type: 'object'
                }
            },
        },
    })
    async sendEmail(
        @param({
            name: 'emailCategory',
            in: 'query',
            required: true,
            description: 'email category constant',
            schema: { type: 'string', }
        })
        emailCategory: string,
        @requestBody({
            content: {
                'application/json': {
                    schema: {
                        title: 'email-payload',
                        type: 'object',
                    },
                },
            },
        })
        payload: any
    ): Promise<any> {

        try {
           await this.emailHandler.send(payload, emailCategory);
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`)
            Util.throwInternalError(e)
        }

    }
}
