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
    post,
    tags
} from '@loopback/rest';
import { BaseLogger } from '../../logging';
import { KafkaBindings, KafkaProducerHandler } from '../../components';

@tags('APIs')
export class LogoutController extends BaseLogger {
    constructor(
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject(AuthenticationBindings.CURRENT_USER,{optional:true})
        private currentUser: IdentityContext = {} as IdentityContext,       
    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    @authenticate({strategy: 'auth0-jwt', options: {scopes: []}})
    @post('/identity/logout')
    async logout(
        
    ): Promise<void> {
        try {
            this.producer.send(KAFKA.TOPIC.SESSION,
                this.currentUser.identityId,
                [{value: JSON.stringify({
                    id: this.currentUser.identityId,
                    message: {
                        category: KAFKA.CATEGORY.REMOVE_SESSION,
                        data: {
                            identityId: this.currentUser.identityId
                        }
                    }
            })}])
        } catch (e) {
            this.error(`logout: Error: `,e)
            Util.throwInternalError(e);
        }
    }
  
  
}
