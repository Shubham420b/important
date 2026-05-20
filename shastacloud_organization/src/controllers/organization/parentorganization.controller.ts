/***
 *
 * Controller class for parent organization
 * @file parentorganization.controller.ts
 * @description parent organization.
 * @author Ajay Kumawat
 * @since 05 March 2023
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
    orgIdPathProperty,
    organizationResponseProperty,
} from "../../models";

import { BaseLogger } from "../../logging";
import { ReaderDbDataSource } from "../../datasources";

export class ParentOrganizationController extends BaseLogger {
    constructor(
        @inject('datasources.reader_db') private readerDataSource: ReaderDbDataSource,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,

    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }


 
    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.ORG.VIEW] },
    })
    @get("/organization/{id}/parent")
    @tags("APIs")
    @response(200, {
        description: "Parent of Organization",
        content: {
            "application/json": {
                schema: {
                    title: "parentOrganization",

                    type: "object",
                    properties: {
                        ...Util._objectWithProperties(organizationResponseProperty, [
                            "orgId",
                            "orgDisplayName",
                        ]),
                        parentOrg: {
                            type: "object",
                            properties: Util._objectWithProperties(organizationResponseProperty, [
                                "orgId",
                                "orgDisplayName",
                            ]),
                        },
                    },
                },
            },
        },
    })
    async findParentById(
        @param(orgIdPathProperty) id: number,
        @param({
            name: 'getParentMSP',
            in: 'query',
            required: false,
            description: 'get top level parent msp for the given org',
            schema: {type: 'boolean', default: 'false'},
          })
          getParentMSP: boolean
    ): Promise<any> {
        try {
            getParentMSP = getParentMSP ?? false;
            if (this.currentUser.permissionId == id && this.currentUser.isShasta) {
                return {}
            }

            let _sv = this.currentUser.validateSession(id)
            if (_sv == CONSTANT.HIERARCHY.INVALID) {
                this.error(`Invalid Organization ${id}`)
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }

            let query = `
            WITH RECURSIVE cte
            AS
            (
                SELECT  org_id, display_name, parent_org_id, org_type_id
                FROM    "Organization" t1
                WHERE   org_id = ${id} and is_active = true

                UNION ALL
                SELECT  t2.org_id, t2.display_name, t2.parent_org_id, t2.org_type_id
                from "Organization" AS t2
                        JOIN cte AS m ON m.parent_org_id = t2.org_id   
                
            )

            SELECT org_id as "orgId", display_name as "orgDisplayName", org_type_id as "orgTypeId" FROM cte

            `
            let res = await this.readerDataSource.execute(query)
            if (!res.length) {
                this.error(`Organization not found`);
                Util.throwCustomError(404, ErrorMessage.ORGANIZATION_NOT_FOUND, ErrorCode.ORGANIZATION_NOT_FOUND)
            }
            
            if (!res.some((it: any) => it.orgId == this.currentUser.permissionId)) {
                this.error(`Invalid organization`);
                Util.throwCustomError(403, ErrorMessage.INVALID_ORGANIZATION, ErrorCode.INVALID_ORGANIZATION)
            }

            let p = res.filter((it: any) => it.orgId != id).reverse()
             // get top level parent msp below shasta for given 
             const orgs = (this.currentUser.orgs || []).map((it: any) => it.orgId)
            if (getParentMSP == true) {return p[1] ? p[1] : {};}
            if(!this.currentUser.isShasta){
                const index = p.findIndex((it:any) => orgs.includes(it.orgId))
                if(index != -1){
                    p = p.splice(index);
                }else if(index == -1){
                    p = [];
                }
                
            }
            return p.reduce((acc: any, it: any) => {
                let c: any =  {...it}
                if (Object.keys(acc).length) {
                    c.parentOrg = acc
                }
                acc = c
                return acc
            }, {})
        }catch (e) {
            this.error(`Error: `,e);
            Util.throwInternalError(e);
        }

    }

    // internal api used for bulk move between orgs
    @authenticate({
        strategy: "custom-auth",
        options: {scopes: ["discrepancies"]},
    })
    @get("/organization/check-hierarchy")
    @response(200, {
        description: "Given org belongs in the hierarchy",
        content: {
            "application/json": {
                schema: {
                    title: "checkHierarchy",
                    type: "boolean",
                },
            },
        },
    })
    async checkHierarchy(
        @param({
            name: 'fromOrg',
            in: 'query',
            required: true,
            description: 'current org id',
            schema: {type: 'number', minimum: 1},
          })
          fromOrg: number,
          @param({
            name: 'toOrg',
            in: 'query',
            required: true,
            description: 'new org id',
            schema: {type: 'number', minimum: 1},
          })
          toOrg: number
    ): Promise<any> {
        try {

            let query = `
            WITH RECURSIVE cte
            AS
            (
                SELECT  org_id, display_name, parent_org_id
                FROM    "Organization" t1
                WHERE   org_id = ${fromOrg} and is_active = true

                UNION ALL
                SELECT  t2.org_id, t2.display_name, t2.parent_org_id
                from "Organization" AS t2
                        JOIN cte AS m ON m.parent_org_id = t2.org_id   
                
            )

            SELECT org_id as "orgId", display_name as "orgDisplayName" FROM cte

            `
            let res = await this.readerDataSource.execute(query)
            if (!res.length) {
                this.error(`Organization not found`);
                Util.throwCustomError(404, ErrorMessage.ORGANIZATION_NOT_FOUND, ErrorCode.ORGANIZATION_NOT_FOUND)
            }

            let p = res.filter((it: any) => it.orgId != fromOrg).reverse()

            const parentMSP = p[1] ? p[1] : {};

            if (Object.keys(parentMSP)?.length == 0) {
                return false;
            }

            let parentOrgId = parentMSP['orgId'];

            let childrenQuery = `WITH RECURSIVE org_hierarchy AS (
            SELECT org_id, parent_org_id
            FROM "Organization"
            WHERE org_id = ${parentOrgId} and is_active = true 
            UNION ALL
            SELECT o.org_id, o.parent_org_id
            FROM "Organization" o
            INNER JOIN 
            org_hierarchy oh ON o.parent_org_id = oh.org_id and o.is_active = true
            )
            SELECT array_agg(org_id) as "orgs" 
            FROM org_hierarchy;`

            let childrenRes = await this.readerDataSource.execute(childrenQuery);
            if(childrenRes[0]?.orgs?.includes(toOrg)) {
               return true;
            }

            return false;
        } catch (e) {
            this.error(`Error: `,e);
            Util.throwInternalError(e);
        }
    }
}
