/***
 * 
 * Controller class for broadcast to all user
 * @file broadcast.controller.ts
 * @description sending email to alls.
 * @author Ajay Kumawat
 * @since 05 March 2023
 */

import { authenticate, AuthenticationBindings } from '@loopback/authentication';
import { inject } from '@loopback/core';
import {
    repository
} from '@loopback/repository';
import {
    post,
    requestBody,
    response,
} from '@loopback/rest';
import { UnsubscribeRepository } from '../../repositories/unsubscribe.repository';
import { BaseLogger } from '../../logging';

interface authUserUpdate {
    name?: string,
    email?: string
}
export class BounceEmailController extends BaseLogger {
    constructor(
        @repository(UnsubscribeRepository)
        public unsubscribeRepository: UnsubscribeRepository,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,

    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }



    //

    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["emailbounce"] },
    })
    @post('/organization/emailbounce')
    @response(200, {
    })
    async broadcast(

        @requestBody({
            content: {
                "application/json": {

                },
            },
        })
        data: any
    ): Promise<any | undefined | null> {
        try {
            if(!data){
                return
            }
            this.debug(JSON.stringify(data))
            if(!data.bouncedRecipients || !Array.isArray(data.bouncedRecipients) || (Array.isArray(data.bouncedRecipients) && !data.bouncedRecipients.length)){
                return
            }
            const emailReges = /[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}/
            let emails:any = Array.from(new Set(data.bouncedRecipients))
            emails = emails.map((email: string) => email.toLowerCase().trim()).filter((email:string) => email && email.match(emailReges)).map((email:string) => `'${email.match(emailReges)![0]}'`)
            this.debug(`valid emails: ${emails}`)
            if(emails.length > 0){
                this.unsubscribeRepository.execute(`INSERT INTO public."Unsubscribe" (email)
                    SELECT email
                    FROM UNNEST(ARRAY[${emails.join(',')}]) AS email
                   ON CONFLICT (email) DO nothing`)
            }

        } catch (e) {
            this.error(`broadcast: `,e)
            Util.throwInternalError(e);
        }
    }


}

