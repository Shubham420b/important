/***
 *
 * Controller class for organization's roles
 * @file organizationrole.controller.ts
 * @description listing the organization's roles
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */

import { authenticate, AuthenticationBindings } from "@loopback/authentication";
import { inject } from "@loopback/core";
import {
    get,
    param,
    response,
    tags,
} from "@loopback/rest";


import {
    Role,
    orgIdPathProperty,
    roleResponse,
} from "../../models";
import {
    OrgUtility
} from "../../services";
import { RoleCache, CacheBindings } from "../../components";
import { BaseLogger } from "../../logging";

@tags("APIs")
export class OrganizationRolesController extends BaseLogger {
    constructor(
        @inject("services.org-utility") private orgutil: OrgUtility,
        @inject(CacheBindings.ROLE_CACHE) private roleCache: RoleCache,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,

    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.ORG.VIEW] },
    })
    @get("organization/{id}/roles")
    @response(200, {
        description: "Array of Role model instances",
        content: {
            "application/json": {
                schema: {
                    title: "Role",
                    type: "array",
                    items: {
                        type: "object",
                        properties: Util._objectWithProperties(roleResponse, ["roleId", "role"]),
                    },
                },
            },
        },
    })
    async getRoles(
        @param(orgIdPathProperty) id: number,
        @param({
            name: 'orgTypeId',
            in: 'query',
            description: 'Get role based on orgTypeId', 
            schema: { type: 'integer', minimum:1},
          } ) orgTypeId: number
    ): Promise<Role[] | undefined> {
        try {
            const orgDetails = await this.orgutil.verifyHierarchywithChildDetails(this.currentUser.permissionId,id,['org_type_id']);
            
            if (!orgDetails) {
                this.debug(`No organization found with org id ${id}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }     
            let o_id = orgDetails.org_type_id;
            if(orgTypeId == CONSTANT.LEVEL_TYPE.BUSINESS.ID || orgTypeId == CONSTANT.LEVEL_TYPE.MSP.ID){
                o_id = orgTypeId;
            }
            return  (await this.roleCache.getRolesByOrg(o_id,{excludeFields: ['custom']}))
            
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }
}
