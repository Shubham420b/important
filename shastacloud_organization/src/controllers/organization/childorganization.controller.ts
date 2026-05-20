/***
 *
 * Controller class for organization's sub organization
 * @file childorganization.controller.ts
 * @description To list out its sub organization.
 * @author Ajay Kumawat
 * @since 05 March 2023
 */

import { authenticate, AuthenticationBindings } from "@loopback/authentication";
import { inject } from "@loopback/core";
import {
    get,
    param,
    response,
} from "@loopback/rest";
import {
    orgIdPathProperty,
 
} from "../../models";
import {
    OrgUtility,
} from "../../services";

import { BaseLogger } from "../../logging";

export class ChildOrganizationController extends BaseLogger {
    constructor(
        @inject("services.org-utility") private orgutil: OrgUtility,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }

    @authenticate({ strategy: "auth0-jwt", options: { scopes: [PERMISSION.ORG.VIEW] } })
    @get("/organization/{id}/validate")
    @response(200, {
        description: "Validate Hierarchy",
        content: {
            "application/json": {
                schema: {
                    type: "boolean",
                },
            },
        },
    })
    async validateHierarchy(
        @param(orgIdPathProperty) id: number
    ): Promise<Boolean | undefined | any> {
        return this.orgutil.verifyHierarchyOnly(this.currentUser.permissionId as number, id, true);
    }
}
