/***
 * 
 * Controller class for login
 * @file login.controller.ts
 * @description To get access-token.
 * @author Ajay Kumawat
 * @since 08 May 2023
 */

import { authenticate, AuthenticationBindings } from '@loopback/authentication';
import { inject } from '@loopback/core';
import {
    get,
    param,
    put,
    requestBody
} from '@loopback/rest';
import { BaseLogger } from '../../logging';
import { repository } from '@loopback/repository';
import { UserRepository, APIKeyRepository } from '../../repositories';

const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export class IdentityInfoController extends BaseLogger {
    constructor(
        @repository(UserRepository)
        public userRepository: UserRepository,
        @repository(APIKeyRepository)
        public apiKeyRepository: APIKeyRepository,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true })
        private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }
    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @get('/identity-info')
    async getUserInfo(
        @param.query.string('identities') identities: string,
    ): Promise<any> {
        try {
            if(!identities){
                return {};
            }
            const identities_array: any = Util.toArray(identities,false);
            if (!identities_array || !Array.isArray(identities_array) || (Array.isArray(identities_array) && !identities_array.length)) {
                this.error(`Error: No data for add operation`);
                return {};
            }

            const uuidIdentities: string[] = [];
            const apiKeyIds: string[] = [];
            for (const item of identities_array) {
                const val = String(item).trim();
                if (UUID_REGEX.test(val)) {
                    uuidIdentities.push(val);
                } else {
                    apiKeyIds.push(val);
                }
            }

            let result: any = {};

            if (uuidIdentities.length) {
                const query = `select email, name as "userName", identity_id as "identityId" from "Identity" where identity_id in (${uuidIdentities.map((item: any) => `'${item}'`).join(',')}) and is_active = true`
                const res = await this.userRepository.execute(query) as any[];
                for (const it of res) {
                    result[it.identityId] = it;
                }
            }

            if (apiKeyIds.length) {
                const apiKeyQuery = `select name as "userName", api_id::text as "identityId" from "APIKey" where api_id::text in (${apiKeyIds.map((item: string) => `'${item}'`).join(',')}) and is_active = true`
                const apiKeyRes = await this.userRepository.execute(apiKeyQuery) as any[];
                for (const it of apiKeyRes) {
                    result[it.identityId] = it;
                }
            }

            return result;
           } catch (e) {
            this.error(`Error: `,e)
            Util.throwInternalError(e);
        }
    }

    
}
