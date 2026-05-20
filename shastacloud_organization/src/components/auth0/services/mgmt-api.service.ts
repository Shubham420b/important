import { injectable, BindingScope, ContextTags, inject } from '@loopback/core';
import { Auth0Bindings } from '../keys';
import { Auth0RequestOptions, Auth0RequestPayload, Auth0Tenant } from '../types';
import { APIBaseClient, RequestOptions } from '../../api-client';
import { TokenHandler, UtilBindings } from '../../util';

@injectable({
    tags: { [ContextTags.KEY]: Auth0Bindings.MGMT_API },
    scope: BindingScope.SINGLETON
})
export class ManagmentAPI {
    private mgmtBaseURL: string;
    constructor(
        private tenant: Auth0Tenant,
        private apiBaseClient: APIBaseClient,
        @inject(UtilBindings.TOKEN_HANDLER) private tokenHandler: TokenHandler,
    ) {
        this.mgmtBaseURL = 'https://'+ this.tenant.domain + '/api/v2';
        this.tokenHandler.setOptions({
            url:'https://'+ this.tenant.domain + '/oauth/token', creds: {
                "client_id": this.tenant.mgmtClientId,
                "client_secret": this.tenant.mgmtClientSecret,
                "audience": 'https://' + this.tenant.domain + '/api/v2/',
                "grant_type": "client_credentials"
            }, identifier: 'auth0-mgmt-' + tenant.commonImageUrlString
        })
    }
    async callAPI(options: RequestOptions): Promise<MAPI> {
        const token = await this.tokenHandler.getToken();
        return this.apiBaseClient.callAPI(
            {
                ...options,
                url: `${this.mgmtBaseURL}${options.url}`,
                headers: {
                    Authorization: `Bearer ${token}`,
                    'Content-Type': 'application/json'
                }
            });
    }
    async createUser(payload: Auth0RequestPayload, options?: Auth0RequestOptions): Promise<MAPI> {
        const userRes = await this.callAPI({
            method: 'POST',
            url: `/users`,
            data: payload,
            requestTimeoutMS: options?.requestTimeoutMS
        });
    
        if(userRes.error && Util.extractStatusCode(userRes.error) == 409){
            const existingUser = await this.getUserByEmail(payload, options);
            if(existingUser.error || !existingUser.data?.length){
                return userRes;
            }
            const deleteUser = await this.deleteUser({id: existingUser.data[0].user_id}, options);
            if(deleteUser.error){
                return userRes;
            }
            return this.createUser(payload, options);
        }
        return userRes;
    }
    updateUser(payload: Auth0RequestPayload, options?: Auth0RequestOptions) {
        return this.callAPI({
            method: 'PATCH',
            url: `/users/${payload.id}`,
            data: Util._objectWithoutProperties(payload, ['id']),
            requestTimeoutMS: options?.requestTimeoutMS
        });
    }
    getUser(payload: Auth0RequestPayload, options?: Auth0RequestOptions) {
        return this.callAPI({
            method: 'GET',
            url: `/users/${payload.id}`,
            requestTimeoutMS: options?.requestTimeoutMS
        });
    }
    getUserByEmail(payload: Auth0RequestPayload, options?: Auth0RequestOptions) {
        return this.callAPI({
            method: 'GET',
            url: `/users-by-email?email=${encodeURIComponent(payload.email?.toLowerCase())}`,
            requestTimeoutMS: options?.requestTimeoutMS
        });
    }
    deleteUser(payload: Auth0RequestPayload, options?: Auth0RequestOptions) {
        return this.callAPI({
            method: 'DELETE',
            url: `/users/${payload.id}`,
            requestTimeoutMS: options?.requestTimeoutMS
        });
    }
    unBlockUser(payload: Auth0RequestPayload, options?: Auth0RequestOptions) {
        return this.callAPI({
            method: 'DELETE',
            url: `/user-blocks/${payload.id}`,
            requestTimeoutMS: options?.requestTimeoutMS
        });
    }
    getConnection(payload: Auth0RequestPayload, options?: Auth0RequestOptions) {
        return this.callAPI({
            method: 'GET',
            url: `/connections/${payload.id}`,
            requestTimeoutMS: options?.requestTimeoutMS
        });
    }
    deleteConnection(payload: Auth0RequestPayload, options?: Auth0RequestOptions) {
        return this.callAPI({
            method: 'DELETE',
            url: `/connections/${payload.id}`,
            requestTimeoutMS: options?.requestTimeoutMS
        });
    }
    getUserMFA(payload: Auth0RequestPayload, options?: Auth0RequestOptions) {
        return this.callAPI({
            method: 'GET',
            url: `/users/${payload.id}/authenticators`,
            requestTimeoutMS: options?.requestTimeoutMS
        });
    }
    deleteUserMFA(payload: Auth0RequestPayload, options?: Auth0RequestOptions) {
        return this.callAPI({
            method: 'DELETE',
            url: `/users/${payload.id}/authenticators/${payload.authentication_method_id}`,
            requestTimeoutMS: options?.requestTimeoutMS
        });
    }
}