import { BindingScope, inject, injectable } from '@loopback/core';
import { BaseLogger } from '../../../logging';
import { DbDataSource } from '../../../datasources';
import { AuthenticationBindings } from '@loopback/authentication';
import { OrgFieldSelector } from './org-field-selector';

@injectable({ scope: BindingScope.TRANSIENT })
export class OrgFlatGrid extends BaseLogger {
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
        @inject("services.org-field-selector") private orgFieldSelector: OrgFieldSelector,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`user:${currentUser?.identityId || 'unknown'}`, url:currentUser.url, os:currentUser.os, browser:currentUser.browser})
    }

    extractKeys = (fields: string[], includeDoubleQuote: boolean = true) => {
        return fields.map((it: string) => {
            const keys = it.split('"');
            if (keys.length > 1) {
                return includeDoubleQuote ? `"${keys[1]}"` : keys[1];
            }
            return keys[0];
        })
    }

    async getOrgFlatList(params:any) {
        let {orgId, search, order, limit, offset, requiredOrderOrgs, columns, onlyMSP} = params
        let searchQuery = search ? `and display_name ilike '%${search}%'` : ''

        let orderByQuery = requiredOrderOrgs.length ? 

        `order by case when org_id in (${requiredOrderOrgs.join(',')}) then 0 else 1 end,
         display_name ${order}
        ` :
        `
        order by display_name ${order}
        `

        let address = (columns?.includes('orgaddress')) ? `, address as "orgAddress"` : ''
        let country = (columns?.includes('country')) ? `, country` : ''
        let state = (columns?.includes('state')) ? `, state as "orgState"` : ''
        let infras = (columns?.includes('infrastructure')) ? `, count(distinct infra_item_id) filter (where status = 'connected')::integer as "onlineInfras", count(distinct infra_item_id)::integer as "totalInfras"` : ''

        // Return only Top level MSP (Under Shasta)
        let returnOnlyMSP = onlyMSP ? `and org_type_id = 2 and array_length(parent_path, 1) = 1` : ''

        let query = 
        `
        with org_list as (
            select unnest(children) as org_id from "Organization" where org_id = ${orgId} and is_active = true
        )
        select org.org_id as "orgId", display_name as "orgName", org_type_id as "orgTypeId" ${address} ${country} ${state} ${infras}
        from "Organization" org
        ${columns?.includes('infrastructure') ? 
            `left join (select infra_item_id, org_id, status from "Infrastructure" where is_active = true) infra on (infra.org_id = any(org.children))` : ''}
        where org.org_id in (select org_id from org_list)
        ${searchQuery}
        ${returnOnlyMSP}
        ${columns?.includes('infrastructure') ? `group by org.org_id` : ''}
        ${orderByQuery} limit ${limit} offset ${offset}

        `
        
        let result = await this.dataSource.execute(query)
        return(result)
    }

    async getOnlyOrgsExpandedList(params:any) {
        let {orgId, search, isShasta, isMSP, level} = params
        let query = ''

        let orgColumnsSet: Set<string> = new Set(['orgId', 'orgName', 'orgTypeId', 'leafNode', 'highlighted', 'parentPath'])
        if(search) {
            let orgTypeWhere = ''
            if(isMSP) orgTypeWhere = 'and (org_type_id = 3)'
            query = 
            `
            with org_list as (
                select ${isShasta ? `unnest(array_append(children, ${orgId}))`:'unnest(children)'} as org_id from "Organization" where org_id = ${orgId} and is_active = true
            ),
            org_view as (
                select org.org_id as "orgId", display_name as "orgName", org_type_id as "orgTypeId", leaf_node as "leafNode", parent_path as "parentPath", true as highlighted
                from "Organization" org inner join org_list ol on (org.org_id = ol.org_id)
                where display_name ilike '%${search}%'
            ),
            required_orgs as (
                select parent_list.org_id
                from (
                        select distinct _org_id as org_id from org_view, unnest("parentPath")  _org_id
                ) as parent_list
                left join org_view
                on(parent_list.org_id = org_view."orgId")
                left join "Organization" org on (parent_list.org_id = org.org_id)
                where org_view."orgId" is null
            ),
            prefix_org_list as (
                select org.org_id as "orgId", display_name as "orgName", org_type_id as "orgTypeId", leaf_node as "leafNode", parent_path as "parentPath", false as highlighted
                from "Organization" org where org_id in (select org_id from required_orgs)
            ),
            union_view as (
                select * from org_view
                union
                select * from prefix_org_list
            )
            select * from union_view
            order by coalesce(array_length("parentPath", 1),0) asc, "orgName" asc           
            `
        } else {
            query = 
            `
                with org_view as (
                    select ${isShasta ? `unnest(array_append(children, ${orgId}))`:'unnest(children)'} as org_id from "Organization" where org_id = ${orgId} and is_active = true
                )
                select org.org_id as "orgId", display_name as "orgName", org_type_id as "orgTypeId", leaf_node as "leafNode", parent_path as "parentPath"
                from "Organization" org inner join org_view on (org.org_id = org_view.org_id)
                order by coalesce(array_length(parent_path, 1),0) asc, display_name asc
            `
        }

        let result = await this.dataSource.execute(query)
        let res: any = []

        if(result.length) {
            result = result.map((it: any) => {
                return Util._objectWithProperties(it, this.extractKeys(Array.from(orgColumnsSet.keys()), false))
            })

            if(isShasta) {
                for(let i=0; i<result?.length; i++){
                    if(result?.[i]?.orgId == orgId) res.push(result?.[i])
                }
                let heirarchyRes = this.orgFieldSelector.buildHierarchy(result, {topVenueParentLength:0, includeOrgs:true, orgId: orgId, level: level})
                res[0]['children'] = heirarchyRes
            } else {            
                res = this.orgFieldSelector.buildHierarchy(result, {topVenueParentLength:0, includeOrgs:true, orgId: orgId, level: level})
            }
        }
        return res
    }
}