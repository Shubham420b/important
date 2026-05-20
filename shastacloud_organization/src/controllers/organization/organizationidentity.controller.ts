/***
 *
 * Controller class for organization's idnetity operation
 * @file organizationidentity.controller.ts
 * @description listing of identities of organization.
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */

import { AuthenticationBindings, authenticate } from "@loopback/authentication";
import { inject } from "@loopback/core";
import {
    get,
    param,
    response,
    tags,
} from "@loopback/rest";


import {
    orgIdPathProperty,
    limitProperty,
    userProperty,
    offsetProperty,
    searchProperty,
    orderProperty,
    orderByIdentityProperty,
    blockQueryProperty,
    roleQueryProperty,
} from "../../models";

import {
    OrgUtility,
} from "../../services";
import { BaseLogger } from "../../logging";
import { ReaderDbDataSource } from "../../datasources";

@tags("APIs")
export class OrganizationIdentityController extends BaseLogger {
    constructor(
        @inject('datasources.reader_db') private readerDataSource: ReaderDbDataSource,
        @inject("services.org-utility") private orgutil: OrgUtility,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,


    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }
    private toArray(data:string){
        if(!data || typeof data != 'string'){
            return []
        }
        const format = /[!@#$ %^&*()_+\-=\[\]{};':"\\/.<>\/?]/;
        if (format.test(data)) {
            this.error(`Invalid data: ${data}. Data should be comma seperated`)
            return []
        }    
        var data_org: any = data.split(',');
        if(!data_org || !Array.isArray(data_org) || (Array.isArray(data_org) && !data_org.length)){
            this.error(`Error: No data for add operation`);
            return [];
        }else{
            data_org = data_org.filter((item:any) => Util.isNumeric(item)).map((item:any) => Number(item))
            return Array.from(new Set(data_org)) 
        }
    }
    
    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.IDENTITY.VIEW] },
    })
    @get("/organization/{id}/identity")
    @response(200, {
        description: "Array of Identity model instances",
        content: {
            "application/json": {
                schema: {
                    type: "array",
                    items: {
                        type: "object",
                        properties: Util._objectWithoutProperties(userProperty, [
                            "auth0UserId",
                            "isActive",
                        ]),
                    },
                },
            },
        },
    })
    async findIdentityById(
        @param(orgIdPathProperty) id: number,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param(searchProperty) search: string,
        @param(roleQueryProperty) role: string,
        @param(blockQueryProperty) isBlocked: boolean,
        @param(orderProperty) order: string,
        @param(orderByIdentityProperty) orderBy: string
    ): Promise<any | undefined> {
        try {
            search = search ? search.trim().toLowerCase() : search
            role = role ? role.trim().toLowerCase() : role

            const valid = await this.orgutil.verifyHierarchyOnly(this.currentUser.permissionId,id);
            
            if (!valid) {
                this.error(`No organization found with org id ${id}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.ORGANIZATION_NOT_FOUND,
                    ErrorCode.ORGANIZATION_NOT_FOUND,
                )
            }
            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            order = orderProperty.schema.enum.includes(order) ? order : orderProperty.schema.default

            const orderKey = orderByIdentityProperty.schema.enum.includes(orderBy) ? orderBy : orderByIdentityProperty.schema.default

            let whereQuery:string = ''//`org_id = ${id} and is_active = true `
            if(role){
                const roleId:any = this.toArray(role || '')
                if(roleId.length){
                    whereQuery += ` where (${roleId.map((it:any) => ` ${it} = any(role_ids) `).join('or')}) `
                }
            }
            if(isBlocked != undefined){
                if(whereQuery){
                    whereQuery += ` and blocked = ${isBlocked} `

                }else{
                    whereQuery = `where blocked = ${isBlocked} `
                }
            }
            let searchString = ''
            let useRoleJoin = false
            let searchParam: any = []
            if (search) {
                searchParam = [`%${search}%`]
                useRoleJoin = true
                searchString = ` (name ilike $1 or 
                role_name ilike $1 or
            email ilike $1)`
                const searchForBlock = ['blocked', 'enabled', 'disabled', 'unblocked']
                if (searchForBlock[0].includes(search.toLocaleLowerCase()) || searchForBlock[2].includes(search.toLocaleLowerCase())) {
                    searchString = ` (name ilike $1 or 
                email ilike $1 or 
                role_name ilike $1 or
                blocked is true
                )`
                } else if (searchForBlock[1].includes(search.toLocaleLowerCase()) || searchForBlock[3].includes(search.toLocaleLowerCase())) {
    
                    searchString = ` (name ilike $1 or 
                email ilike $1 or 
                role_name ilike $1 or
                blocked is false
                )`
                }
            }
            if(orderKey == 'roleId'){
                useRoleJoin = true
            }
            if(whereQuery && searchString){
                whereQuery += ' and '+searchString ;
            }else if(searchString){
                whereQuery = `where ${searchString}`
            }
            let query =
                    useRoleJoin ? 
                    `
                    with res as(select 
                        idn.identity_id,
                        idn.name,
                        idn.email,
                        idn.phone,
                        iro.org_id,
                        idn.last_login,
                        idn.blocked,
                        idn.created_at,
                        idn.updated_at,
                        array_agg(iro.role_id) as role_ids
                        from "Identity" idn
                        join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg") iro
                        on(idn.identity_id = iro.identity_id and iro.org_id = ${id} and is_active = true)
                        group by idn.identity_id, iro.org_id
                    ), fres as (
                    select res.*, string_agg(r.role,', ') as role_name from res
                        left join "Role" r
                        on (r.role_id = any(res.role_ids))
                        group by identity_id,name,email,phone,org_id,last_login,blocked,created_at,updated_at,role_ids
                    )

                select identity_id as "identityId",
                name as "userName",
                email,
                phone,
                org_id as "orgId",
                role_ids as "roleIds",
                blocked,
                last_login as "lastLogin",
                created_at as "createdAt",
                updated_at as "updatedAt"
            from fres 
            ${whereQuery}
            order by ${Util.identityFieldMap[orderKey]} ${order}
            limit ${limit}
            offset ${offset}
                    `
                    :
                    `
                        with res as(select 
                            idn.identity_id,
                            idn.name,
                            idn.email,
                            idn.phone,
                            iro.org_id,
                            idn.last_login,
                            idn.blocked,
                            idn.created_at,
                            idn.updated_at,
                            array_agg(iro.role_id) as role_ids
                            from "Identity" idn
                            join (select role_id, org_id, identity_id, all_venues from "IdentityRolewithOrg") iro
                            on(idn.identity_id = iro.identity_id and iro.org_id = ${id} and is_active = true)
                            group by idn.identity_id, iro.org_id
                        )
                        select identity_id as "identityId",
                                name as "userName",
                                email,
                                phone,
                                org_id as "orgId",
                                role_ids as "roleIds",
                                blocked,
                                last_login as "lastLogin",
                                created_at as "createdAt",
                                updated_at as "updatedAt"
                            from res 
                            ${whereQuery}
                            order by ${Util.identityFieldMap[orderKey]} ${order}
                            limit ${limit}
                            offset ${offset}
                    `

            return await this.readerDataSource.execute(query,searchParam)

        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }
}
