/***
 * 
 * Controller class for organizationType
 * @file organization-type.controller.ts
 * @description create, update, fetch and delete organizationType.
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */

import { authenticate, AuthenticationBindings } from '@loopback/authentication';
import { inject } from '@loopback/core';
import {
    get,
    getModelSchemaRef,  response,
    tags
} from '@loopback/rest';
import { OrganizationType } from '../../models';
import { BaseLogger } from '../../logging';
import { CacheBindings,OrgTypeCache } from '../../components';

@tags("APIs")
export class OrganizationTypeController extends BaseLogger {
    constructor(
        @inject(CacheBindings.ORG_TYPE_CACHE) private orgTypeCache: OrgTypeCache,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    @authenticate({ strategy: 'auth0-jwt', options: { scopes: [PERMISSION.ORG.VIEW] } })
    @get('/organization/orgtype')
    @response(200, {
        description: 'Array of OrganizationType model instances',
        content: {
            'application/json': {
                schema: {
                    type: 'array',
                    items: getModelSchemaRef(OrganizationType),
                },
            },
        },
    })
    //Return IdentityType List
    async find(): Promise<OrganizationType[] | undefined> {
        try {
            return this.orgTypeCache.getOrgTypeAll();
        } catch (e) {
            this.error(`Error: `,e)
            Util.throwInternalError(e);
        }
    }
   
}
