import { BindingScope, inject, injectable } from '@loopback/core';
import { BaseLogger } from '../../../logging';
import { DbDataSource } from '../../../datasources';
import { AuthenticationBindings } from '@loopback/authentication';
import {InfraFieldSelector, GraphService } from '../..';

@injectable({ scope: BindingScope.TRANSIENT })
export class OrgFilterGrid extends BaseLogger {
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
        @inject("services.graph-service") private graphService: GraphService,
        @inject("services.infra-field-selector") private infraFieldSelector: InfraFieldSelector,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`user:${currentUser?.identityId || 'unknown'}`, url:currentUser.url, os:currentUser.os, browser:currentUser.browser})
    }


    buildOrgFields = async (orgColumnsSet: Set<string>, orgColumnsSetDesc: Map<string, string>) => {
        return Array.from(orgColumnsSet).map((it: string) => orgColumnsSetDesc.get(it) || it);
    }

    async getVenueStateQuery (params:any): Promise<string> {

        let {limit, offset, cte, isShasta, venueColumnsSet, venueColumnsSetDesc, venueJoinClauseSet, venuePrefixJoinClauseSet, venueWhereClause,
            venueOrderBySetDesc, orderBy, order, orgTypeWhere, orgColumnsSet, orgColumnsSetDesc, orgPrefixJoinClauseSet, orgOrderBySetDesc, venueFields, orgFields, orgType, venueCombinedListSort} = params

        let midQuery = isShasta ?
        `
        _org_combined_list as (
            select *,coalesce(array_length("parentPath", 1),0) as len, false as highlighted
            from prefix_org_list
        ),
        org_list_limit as (
            select "orgId" from _org_combined_list where len = 1 limit ${limit} offset ${offset}
        ),
        org_combined_list as (
            select _org_combined_list.* from _org_combined_list
            join (select "orgId" from org_list_limit) unique_org
            on (_org_combined_list."orgId" = unique_org."orgId" or
                unique_org."orgId" = _org_combined_list."parentPath"[2]
            )
            order by len asc, ${orgOrderBySetDesc.get(orderBy)}
        ),
        venue_final_view as (
            select venue_combined_list.*
            from venue_combined_list inner join org_combined_list on (venue_combined_list."orgId" = org_combined_list."orgId") order by len asc, ${venueOrderBySetDesc.get(orderBy)}
        )
        ` :
        `
        org_combined_list as (
            select *,coalesce(array_length("parentPath", 1),0) as len, false as highlighted
            from prefix_org_list
            order by ${orgOrderBySetDesc.get(orderBy)} limit ${limit} offset ${offset}
        ),
        venue_final_view as (
            select venue_combined_list.*
            from venue_combined_list inner join org_combined_list on (venue_combined_list."orgId" = org_combined_list."orgId") ${venueCombinedListSort}
        )
        `

        let query = ''

        if(orgType == 1 || orgType == 2) {
            query =
            `
            with
            ${cte}
            venue_view as (
                select ${(await this.buildOrgFields(venueColumnsSet, venueColumnsSetDesc)).join(',\n')} 
                from "Venue" venue ${Array.from(venueJoinClauseSet).join('\n')}
                ${venueWhereClause}
                group by venue.venue_id
            ),
            required_venue as (
                select parent_list.venue_id
                from (
                    select distinct _venue_id as venue_id from venue_view, unnest("parentPath")  _venue_id
                ) as parent_list
                left join venue_view
                on(parent_list.venue_id = venue_view."venueId")
                where venue_view."venueId" is null
            ),
            prefix_venue_list as (
                select ${(await this.buildOrgFields(venueColumnsSet, venueColumnsSetDesc)).join(',\n')} 
                from "Venue" venue ${Array.from(venuePrefixJoinClauseSet).join('\n')}
                where venue.venue_id in (select venue_id from required_venue) and venue.is_active = true
                group by venue.venue_id
            ),
            venue_combined_list_without_sort as (
            select venue_view.*, true as highlighted
            from venue_view
            union all
            select prefix_venue_list.*, false as highlighted
            from prefix_venue_list
            ),
            venue_combined_list as (
                select *,coalesce(array_length("parentPath", 1),0) as len
                from venue_combined_list_without_sort
                ${venueCombinedListSort}
            ),
            required_org_venue as (
                select distinct "orgId" as org_id, org.parent_path as "parentPath", array_append(org.parent_path, org_id) as parent_arr
                from venue_view
                left join "Organization" org on (venue_view."orgId" = org.org_id)
            ),
            required_org as (
                SELECT DISTINCT unnested_values.org_id
                FROM (
                    SELECT DISTINCT UNNEST(parent_arr) AS org_id
                    FROM required_org_venue
                ) AS unnested_values
                LEFT JOIN "Organization" org
                ON unnested_values.org_id = org.org_id
                where org.org_type_id != 1 ${orgTypeWhere}
            ),
            prefix_org_list as (
                select ${(await this.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')} 
                from "Organization" org ${Array.from(orgPrefixJoinClauseSet).join('\n')}
                where org.org_id in (select org_id from required_org) and org.is_active = true
                group by "orgId"
            ),
            ${midQuery}
            select ${venueFields.join(',')} from venue_final_view
            union all
            select ${orgFields.join(',')} from org_combined_list
            `
        }
        else {
            query = 
            `
            with
            ${cte}
            venue_view as (
                select ${(await this.buildOrgFields(venueColumnsSet, venueColumnsSetDesc)).join(',\n')} 
                from "Venue" venue ${Array.from(venueJoinClauseSet).join('\n')}
                ${venueWhereClause}
                group by venue.venue_id
            ),
            required_venue as (
                select parent_list.venue_id
                from (
                    select distinct _venue_id as venue_id from venue_view, unnest("parentPath")  _venue_id
                ) as parent_list
                left join venue_view
                on(parent_list.venue_id = venue_view."venueId")
                where venue_view."venueId" is null
            ),
            prefix_venue_list as (
                select ${(await this.buildOrgFields(venueColumnsSet, venueColumnsSetDesc)).join(',\n')} 
                from "Venue" venue ${Array.from(venuePrefixJoinClauseSet).join('\n')}
                where venue.venue_id in (select venue_id from required_venue) and venue.is_active = true
                group by venue.venue_id
            ),
            venue_combined_list_without_sort as (
            select venue_view.*, true as highlighted
            from venue_view
            union all
            select prefix_venue_list.*, false as highlighted
            from prefix_venue_list
            ),
            venue_combined_list as (
                select *,coalesce(array_length("parentPath", 1),0) as len
                from venue_combined_list_without_sort
                ${venueCombinedListSort} limit ${limit} offset ${offset}
            )
            select ${venueFields.join(',')} from venue_combined_list

            `
        }   
        return query
    }

    async getOrgStateQuery (params:any): Promise<string> {
        let {limit, offset, cte, isShasta, orderBy, orgTypeWhere, orgColumnsSet, orgColumnsSetDesc, orgPrefixJoinClauseSet, orgOrderBySetDesc, orgFields, orgWhereClause, orgJoinClauseSet} = params
        let midQuery = isShasta ?
        `
        _org_combined_list as (
            select *,coalesce(array_length("parentPath", 1),0) as len
            from org_combined_list_without_sort
        ),
        org_list_limit as (
            select "orgId" from _org_combined_list where len = 1 limit ${limit} offset ${offset}
        ),
        org_combined_list as (
            select _org_combined_list.* from _org_combined_list
            join (select "orgId" from org_list_limit) unique_org
            on (_org_combined_list."orgId" = unique_org."orgId" or
                unique_org."orgId" = _org_combined_list."parentPath"[2]
            )
            order by len asc, ${orgOrderBySetDesc.get(orderBy)}
        )
        ` :
        `
        org_combined_list as (
            select *,coalesce(array_length("parentPath", 1),0) as len
            from org_combined_list_without_sort
            order by len asc, ${orgOrderBySetDesc.get(orderBy)} limit ${limit} offset ${offset}
        )
        `
        
            
        let query = 
        `
        with
        ${cte}
        org_view as (
            select ${(await this.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')} 
            from "Organization" org ${Array.from(orgJoinClauseSet).join('\n')}
            ${orgWhereClause}
            group by "orgId"
        ),
        required_org as (
            select parent_list.org_id
            from (
                    select distinct _org_id as org_id from org_view, unnest("parentPath")  _org_id
            ) as parent_list
            left join org_view
            on(parent_list.org_id = org_view."orgId")
            left join "Organization" org on (parent_list.org_id = org.org_id)
            where org_view."orgId" is null ${orgTypeWhere}
        ),
        prefix_org_list as (
            select ${(await this.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')} 
            from "Organization" org ${Array.from(orgPrefixJoinClauseSet).join('\n')}
            where org.org_id in (select org_id from required_org) and org.is_active = true
            group by "orgId"
        ),
        org_combined_list_without_sort as (
            select org_view.*, true as highlighted
            from org_view
            union all
            select prefix_org_list.*, false as highlighted
            from prefix_org_list
        ),
        ${midQuery}
        select ${orgFields.join(',')} from org_combined_list
        `
        
        return query
    }

}