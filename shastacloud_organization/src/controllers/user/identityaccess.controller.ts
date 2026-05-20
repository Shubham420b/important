/***
 * 
 * Controller class to control identity access
 * @file identityaccess.controller.ts
 * @description To control identity access
 * @author Ajay Kumawat
 * @since 05 March 2023
 */
import { authenticate, AuthenticationBindings } from '@loopback/authentication';
import { inject } from '@loopback/core';
import {
    repository
} from '@loopback/repository';
import {
    del,
    param, put, requestBody,
    response,
    tags
} from '@loopback/rest';
import { userProperty, userIdPathProperty, Identity } from '../../models';
import { UserRepository } from '../../repositories';
import { OrgUtility } from '../../services';
import { BaseLogger } from '../../logging';
import { Auth0Bindings, KafkaBindings, KafkaProducerHandler, ManagementClientHandler, SessionBindings, SessionManager } from '../../components';

@tags("APIs")
export class IdentityAccessController extends BaseLogger {
    constructor(
        @repository(UserRepository)
        public userRepository: UserRepository,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject(Auth0Bindings.MGMT_HANDLER) 
        private mgmtClientHandler: ManagementClientHandler,
        @inject('services.org-utility') private orgutil: OrgUtility,
        @inject(SessionBindings.SESSION_MANAGER)
        private sessionManager: SessionManager,        
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,

    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.IDENTITY.UPDATE] } })
    @put('/identity/{id}/block')
    @response(200, {
        description: 'Identity model instance',
        content: {
            'application/json': {
                schema: {
                    type: 'object',
                    properties: Util._objectWithoutProperties(userProperty, ['isActive', 'auth0UserId']),
                }
            },
        },
    })
    async userBlock(
        @requestBody({
            content: {
                'application/json': {
                    schema: {
                        type: 'object',
                        additionalProperties: false,
                        required: ['blocked'],
                        properties: Util._objectWithProperties(userProperty, ['blocked'])
                    },
                },
            },
        })
        user: Identity,
        @param(userIdPathProperty) id: string,
    ): Promise<Identity | null | undefined> {

        try {
            
            this.info(`RequestBody user:${JSON.stringify(user)} userId in params: ${id}`)
            if (!user) {
                this.error('Request body not sent');
                Util.throwCustomError(
                    400,
                    ErrorMessage.BODY_NOT_SENT,
                    ErrorCode.BODY_NOT_SENT,
                )
            }
            if(this.currentUser.identityId == id){
                this.error(`Cannot block Identity by itself user:${id}`)
                Util.throwCustomError(
                    403,
                    ErrorMessage.CANNOT_BLOCK_ITSELF,
                    ErrorCode.CANNOT_BLOCK_ITSELF,
                )
            }
            let userDetails: any = await this.orgutil.verifyIdentityIdWithBlocked(id);
            if (!userDetails) {
                this.error(`Invalid identity: ${id}`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_IDENTITY,
                    ErrorCode.INVALID_IDENTITY,
                )
            }


            if (user.blocked !== userDetails.blocked) {
                if (user.blocked === false) {
                    const response = await this.mgmtClientHandler.unBlockUser({id:userDetails.auth0_identity_id}, {topMspId: userDetails.top_msp_id});
                    if (response.error) {
                        this.error(`Error: ${Util.stringifyError(response.error)}`)
                        Util.throwAuth0Error(response.error)
                    }
                }
            }


            const responseAuth = await this.mgmtClientHandler.updateUser({id: userDetails.auth0_identity_id, blocked: user.blocked },{topMspId: userDetails.top_msp_id});

            this.debug(`Auth-User: ${JSON.stringify(responseAuth)}`)
            if (responseAuth.error) {
                this.error(`Error Updating user:${Util.stringifyError(responseAuth.error)}`)
                Util.throwAuth0Error(responseAuth.error)
            }
            await this.userRepository.updateById(id, user);
            if (user.blocked) {
                this.producer.send(KAFKA.TOPIC.SESSION,
                    this.currentUser.identityId,
                    [{value: JSON.stringify( {
                        id: this.currentUser.identityId,
                        message: {
                            category: KAFKA.CATEGORY.REMOVE_SESSION,
                            data: {
                                identityId: id
                            }
                        }
                })}])
                this.sessionManager.delAll(this.currentUser.identityId);
            }
            let query = `
            select idn.identity_id as "identityId", phone,name as "userName",email,blocked,last_login as "lastLogin", array_agg(iro.role_id) as "roleIds", iro.org_id as "orgId", bool_or(iro.all_venues) as "allVenues"  
                from "Identity" idn  
                join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg") iro on(
                    idn.identity_id = iro.identity_id and idn.is_active = true and iro.org_id = ${this.currentUser.sessionId}
                )
                where idn.identity_id = '${id}' and idn.is_active = true
                group by idn.identity_id,name, email, phone,iro.org_id
            `
            const data = await this.userRepository.execute(query)
            let res = data?.length ? data[0] : null;
            return res;

        } catch (e) {
            this.error(`Error ${Util.stringifyError(e)}`)
            Util.throwInternalError(e);
        }
    }
    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.IDENTITY.UPDATE] } })
    @del('/identity/{id}/authentication-methods/{type}')
    @response(204, {
        description: 'Identity DELETE authentication-methods success',
    })
    async userMFADelete(
        @param(userIdPathProperty) id: string,
        @param({name: 'type',
          in: 'path',
          description:'Authentication Method Type',
          schema:{type:'string', enum: ['totp']}}) type: string,
    ): Promise<void> {

        try {
            
            this.info(`RequestBody user:${id} type: ${type}`)
            if(this.currentUser.identityId == id){
                this.debug(`Cannot delete mfa by itself user:${id}`)
                Util.throwCustomError(
                    403,
                    ErrorMessage.CANNOT_DELETE_MFA_ITSELF,
                    ErrorCode.CANNOT_DELETE_MFA_ITSELF,
                )
            }
            let userDetails: any = await this.orgutil.verifyIdentityIdwithDetails(id);
            if (!userDetails) {
                this.error(`Invalid identity: ${id}`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.INVALID_IDENTITY,
                    ErrorCode.INVALID_IDENTITY,
                )
            }
            const mfaUser = await this.mgmtClientHandler.getUserMFA({id: userDetails.auth0IdentityId}, { topMspId: userDetails.topMspId })
            if(mfaUser?.data?.length){
                const mfa = mfaUser?.data.filter((it: {type: string, confirmed: boolean}) => it.type == type && it.confirmed == true)
                    .map((it: any) => {
                        return {
                                id: it.id,
                                type: it.type,
                                confirmed: it.confirmed,
                                createdAt: it.created_at,
                                lastAuthAt: it.last_auth_at
                        }
                    });
                if(mfa?.length){
                    const response = await this.mgmtClientHandler.deleteUserMFA({id: userDetails.auth0IdentityId, authentication_method_id: mfa[0].id}, {topMspId: userDetails.topMspId});
                    if (response.error) {
                        this.debug(`deleteUserMFA: `,response.error)
                        throw response.error;
                    }else{
                        this.info(`deleteUserMFA: Successfully deleted MFA for user: ${id} `)
                    }
                }else{
                    this.info(`deleteUserMFA: No MFA found for user: ${id} with type: ${type} and confirmed: true `)
                }
            }else{
                if(mfaUser.error){
                    this.debug(`getUserMFA: `,mfaUser.error)
                    throw mfaUser.error;
                }
                this.info(`getUserMFA: No MFA found for user: ${id} `)
            }            

        } catch (e) {
            this.error(`Error `,e)
            Util.throwInternalError(e);
        }
    }
}
