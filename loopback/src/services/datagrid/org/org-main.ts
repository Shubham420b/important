import { BindingScope, inject, injectable } from "@loopback/core"
import { BaseLogger } from "../../../logging"
import { DbDataSource } from "../../../datasources"
import { AuthenticationBindings } from "@loopback/authentication"
import { GraphService } from "../.."
import { OrgFieldSelector, OrgFilterGrid, OrgUtilGrid } from "."
import { APIBaseClient, APIClient, APIClientBindings } from "../../../components"

@injectable({ scope: BindingScope.TRANSIENT })
export class OrgMain extends BaseLogger {
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject("services.graph-service") private graphService: GraphService,
        @inject("services.org-field-selector") private orgFieldSelector: OrgFieldSelector,
        @inject("services.org-filter-grid") private orgFilterGrid: OrgFilterGrid,
        @inject("services.org-util-grid") private orgListUtil: OrgUtilGrid,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`user:${currentUser?.identityId || 'unknown'}`, url:currentUser.url, os:currentUser.os, browser:currentUser.browser})
    }

    async getMainOrgList(params:any) {
        let {orgId, offset, limit, filter, getAlarms, viewType, response, columns, exportData, requiredOrderOrgs, orgViewRes, timezoneOffset, orderBy, order, search, country, state, traffic, clients, ticket, proposedAmt, proposedSubscription, getOnlineVenueCount, getOptCount, getZone, isFilter, buildHierarchy, orgRes, orgType, level, viewOrgId, leafNode, allowedVenue, traverseVenues, isShasta, isMSP, isSubMSP, isBusiness, isMSPView, isLeafNodeBusView, orgWhereClauseSet, venueWhereClauseSet, getCurrentOrg, getCloudConnectivity, startDate, endDate, getTasks, requiredVenueIds, getRebootTrend, startDateReboot, endDateReboot} = params

        const orgCTESet: Set<string> = new Set(['alert','org_children'])
        const orgCTESetDesc:  Map<string, string> = new Map([
            ['alert', `alert as ( 
                select id, org_id, venue_id, affected_venues, alert_impact, alert_type from alerts where alert_status = 'open'
            )`],
            [`venue_infra_counts`,
            `venue_infra_counts as (select venue.venue_id, venue.org_id,
                count(distinct infra_item_id)::integer as _totalinfras,
                  count(distinct infra_item_id) filter(where real_infra = true) as _totalrealinfras,
                count(distinct infra_item_id) filter(where status = 'connected' and enabled = true) as _onlineinfras
                from "Venue" venue
                       left join (select * from "Infrastructure" where is_active = true) infras
                          on(venue.venue_id = infras.venue_id or infras.venue_id  = any(venue.children))
                       where venue.is_active = true
                group by venue.venue_id, venue.org_id
               )`],
               [
                `org_children`,`org_children as (
                    select ${isShasta || isMSP || isSubMSP || isBusiness ? `children` : `array_append(children, org_id) as children`} from "Organization" where org_id = ${orgId} and is_active = true
                )`
            ],
            [`null_orgs`,`null_orgs as (
                select null::int as org_id
            )`]
        ])

        const venueCTESet: Set<string> = new Set(['alert'])

        let orgColumnsSet = this.orgFieldSelector.orgColumnsSet
        let orgColumnsSetDesc = this.orgFieldSelector.orgColumnsSetDesc
        let venueColumnsSet = this.orgFieldSelector.venueColumnsSet
        let venueColumnsSetDesc = this.orgFieldSelector.venueColumnsSetDesc
        let orgOrderBySet: Set<string> = new Set([orderBy])
        let venueOrderBySet: Set<string> = new Set([orderBy])
        let orgOrderBySetDesc = await this.orgFieldSelector.getOrgOrderBy(order)
        let venueOrderBySetDesc = await this.orgFieldSelector.getVenueOrderBy(order)

        let stateFilterQuery = ''
        if(state) {
            const stateFilterArray = await Util.toArray(state, true)
            stateFilterQuery = `org.state in (${stateFilterArray.map((it:any) => it).join(',')})`
            orgWhereClauseSet.add(stateFilterQuery)
            isFilter = true
        }
        
        let isSearchorFilter = search || isFilter || (filter != 'All' && response == 'Tree') || requiredVenueIds.length > 0 ? true : false

        // Venue leafNode should always be true in main org list
        venueColumnsSetDesc.set('leafNode', `true as "leafNode"`)

        // Find only top level msp/business in shasta if no search and export data
        let findTopLevel = isShasta && !isSearchorFilter && !exportData ? 
        `where coalesce(array_length("parentPath", 1),0) = 1 ` : ''

        // Shasta / MSP or Business alarm dashboard cte
        let alarmCTE = 
        `

        org_alarm_view as (
            select unnest(children) as org_id from public."Organization" where org_id = ${orgId} and is_active = true
        ),
        alarm_org_list as (
            select distinct(al.org_id), org.parent_path as "parentPath" 
            from "alert" al join org_alarm_view on (org_alarm_view."org_id" = al.org_id) 
            left join "Organization" org on (org.org_id = al.org_id) 
            where alert_type = 'alarm' ${filter == 'Critical' ? `and alert_impact = 2` : filter == 'Major' ? `and alert_impact = 1` : filter == 'Issues' ? `` : `and (alert_impact = 1 or alert_impact = 2)`}
        ),
        alarm_required_org as (
            select parent_list.org_id, parent_path as "parentPath"
            from (
                    select distinct _org_id as org_id from alarm_org_list, unnest("parentPath")  _org_id
            ) as parent_list
            left join alarm_org_list
            on(parent_list.org_id = alarm_org_list.org_id)
            left join "Organization" org on (parent_list.org_id = org.org_id)
            where alarm_org_list.org_id is null and (org_type_id = 2 or org_type_id = 3)
        ),
        org_combined as (
            select alarm_org_list.* from alarm_org_list
            union
            select alarm_required_org.* from alarm_required_org
        ),
        org_list as (	
        select * from org_combined
        ${findTopLevel}
        )
        `
        orgCTESetDesc.set('getAlarms',alarmCTE)


        let venueState = !isSearchorFilter ? `and venue_type = 1` : ''
        
        // To get result rolled up to parent
        let venueCTEalertJoin = isMSPView || filter == 'All' || search ? `((alert.venue_id = site_view.venue_id or alert.venue_id = any(site_view.children) or site_view.venue_id = any(alert.affected_venues) or (site_view.children && alert.affected_venues)))` : `(alert.venue_id = site_view.venue_id or site_view.venue_id = any(alert.affected_venues))`
        
        // Business under business, only get below venues if no search or filter
        let getVenuesBusiness = isSearchorFilter || exportData ?
        `select unnest(org_id) from org_venue_list` : `${orgId}`

        let venueCTESetDesc = await this.orgFieldSelector.getVenueCTESetDesc({venueCTEalertJoin, filter, orgId, getVenuesBusiness, venueState, isMSPView})

        let orgJoinClauseSet = []
        let venueJoinClauseSet = []

        // Handle Joins
        // Infra Join
        if(viewType == 'Network' || (viewType == 'Business' && (columns?.includes('infrastructure')))) {
            orgJoinClauseSet.push(`left join "Infrastructure" infra on ((org.org_id = infra.org_id or infra.org_id = any(org.children))and infra.is_active = true)`)
            venueJoinClauseSet.push(`left join "Infrastructure" infra on ((venue.venue_id = infra.venue_id or infra.venue_id = any(venue.children)) and infra.is_active = true)`)
        }
        // Venue Join
        if(columns?.includes('venue') || columns?.includes('deploymentsites') || columns?.includes('livesites') || columns?.includes('venue') || columns?.includes('designsites')) {
            orgJoinClauseSet.push(`left join "Venue" venue on ((org.org_id = venue.org_id or venue.org_id = any(org.children))and venue.is_active = true)`)
        }

        // Alert Join
        if(getAlarms){
            orgJoinClauseSet.push(`left join alert on ((org.org_id = alert.org_id or alert.org_id = any(org.children)))`)
            venueJoinClauseSet.push(`left join alert on ((alert.venue_id = venue.venue_id or alert.venue_id = any(venue.children) or venue.venue_id = any(affected_venues) or (venue.children && alert.affected_venues)))`)
        }
        
        // Selector Fields            
        if (orgType == 2 || (orgType == 1 && isMSPView) || orgType == 3) {
            if(columns?.includes('state')) {
              orgColumnsSet.add('orgState')  
              venueColumnsSet.add('venueState')  
            }  
            if(columns?.includes('infrastructure')) {
                orgColumnsSet.add(`onlineInfras`)
                orgColumnsSet.add(`totalInfras`)
                venueColumnsSet.add(`onlineInfras`)
                venueColumnsSet.add(`totalInfras`)
            }
            if(columns?.includes('uptime')) {
                orgColumnsSet.add(`uptimeReported`)
                venueColumnsSet.add(`uptimeReported`)
                orgColumnsSet.add(`realInfras`)
                venueColumnsSet.add(`realInfras`)
            }
            if(columns?.includes('venue')) {
                orgColumnsSet.add(`totalVenue`)
                venueColumnsSet.add(`totalVenue`)

                getOnlineVenueCount = true
            }
            if(columns?.includes('operations')) {
                getOptCount = true
            }
            if(columns?.includes('country')) {
                orgColumnsSet.add('country')
                venueColumnsSet.add('country')
            } 
            if(columns?.includes('livesites')) {
                orgColumnsSet.add(`liveSites`)
                venueColumnsSet.add(`liveSites`)
            }
            if(columns?.includes('deploymentsites')) {
                orgColumnsSet.add(`deploymentSites`)
            }
            if(columns?.includes('designsites')) {
                orgColumnsSet.add(`designSites`)
            }
            if(columns?.includes('alarms')) {
                orgColumnsSet.add('criticalAlarms')
                orgColumnsSet.add('majorAlarms')
                orgColumnsSet.add('criticalAlarmOrgs')
                orgColumnsSet.add('majorAlarmOrgs')
                
                venueColumnsSet.add('criticalAlarms')
                venueColumnsSet.add('majorAlarms')
                venueColumnsSet.add('criticalAlarmVenues')
                venueColumnsSet.add('majorAlarmVenues')
            } 
            if(columns?.includes('orgaddress')) {
                orgColumnsSet.add('orgAddress')
            }
            if(columns?.includes('venueaddress')) {
                venueColumnsSet.add('venueAddress')
            }
            if(columns?.includes('createdat')) {
                orgColumnsSet.add('createdAt')
                venueColumnsSet.add('createdAt')
            }
            if(columns?.includes('notes')) {
                orgColumnsSet.add('notes')
                venueColumnsSet.add('venueNotes')
            }                     
            switch(viewType) {
                case 'Network':
                    ticket = true
                    orgColumnsSet.add(`offlineAP`)
                    orgColumnsSet.add(`apCount`)
                    orgColumnsSet.add(`offlineSwitch`)
                    orgColumnsSet.add(`switchCount`)

                    venueColumnsSet.add(`offlineAP`)
                    venueColumnsSet.add(`apCount`)
                    venueColumnsSet.add(`offlineSwitch`)
                    venueColumnsSet.add(`switchCount`)
                    break
                case 'Business':
                    break
            }
        }
        // else if (orgType == 3 && leafNode) {
        //     if(isMSPView) {
        //         venueColumnsSetDesc.set('leafNode',`true as "leafNode"`)
        //     }
        //     if(columns?.includes('country')) venueColumnsSet.add('country')
        //     if(columns?.includes('infrastructure')) {
        //         venueColumnsSet.add(`onlineInfras`)
        //         venueColumnsSet.add(`totalInfras`)
        //     }
        //     if(columns?.includes('venue')) {

        //         if(orgViewRes?.orgTypeId == 1) {
        //             getOnlineVenueCount = true
        //         } else {
        //             venueColumnsSet.add(`onlineVenue`)
        //             venueCTESet.add('venue_infra_counts')
        //             venueJoinClauseSet.push(`left join venue_infra_counts on (venue_infra_counts.venue_id = venue.venue_id or venue_infra_counts.venue_id = any(venue.children))`)
        //         }
        //         venueColumnsSet.add(`totalVenue`)
        //     }
        //     if(columns?.includes('state')) venueColumnsSet.add('state')
        //     if(columns?.includes('livesites')) venueColumnsSet.add('liveSites')

        //     if(columns?.includes('alarms')) {
        //         orgColumnsSet.add('criticalAlarms')
        //         orgColumnsSet.add('majorAlarms')
        //         orgColumnsSet.add('criticalAlarmOrgs')
        //         orgColumnsSet.add('majorAlarmOrgs')

        //         venueColumnsSet.add('criticalAlarms')
        //         venueColumnsSet.add('majorAlarms')
        //         venueColumnsSet.add('criticalAlarmVenues')
        //         venueColumnsSet.add('majorAlarmVenues')
        //     }

        //     if(columns?.includes('operations')) {
        //         getOptCount = true
        //     }

        //         switch(viewType) {
        //         case 'Network':
        //             venueColumnsSet.add(`offlineAP`)
        //             venueColumnsSet.add(`apCount`)
        //             venueColumnsSet.add(`offlineSwitch`)
        //             venueColumnsSet.add(`switchCount`)
        //             break
        //         }
                
        // }

        // CTE Fields
        // Get Zone from seperate DB call
        if(viewType == 'Network' || (viewType == 'Business' && columns?.includes('operations'))) {
            getZone = true
        }

        if(filter == 'All') {
            venueWhereClauseSet.add(`venue.parent_venue_id is null`)
            if(isMSPView) venueColumnsSetDesc.set('leafNode', `true as "leafNode"`)
            if(isShasta) {
                orgCTESet.add(`
                    org_list as (
                        select unnest(children) org_id from "Organization" where org_id = ${orgId} and is_active = true
                    )
                `)
                
                // If shasta, not search, only view MSPs
                if(!isSearchorFilter) orgWhereClauseSet.add(`parent_org_id = ${orgId}`)
                orgJoinClauseSet.unshift(`inner join org_list ol on org.org_id = ol.org_id`)
            }
            else {
                // If venueIds are provided, add them to the where clause, for PO
                if(requiredVenueIds.length > 0) {   
                    venueWhereClauseSet.add(`venue.venue_id in (${requiredVenueIds.join(',')})`)
                    orgWhereClauseSet.add(`org.org_id in (select org_id from null_orgs)`) 
                    orgCTESet.add('null_orgs')

                } else { // For normal org list
                    orgCTESet.add('org_children')
                    orgWhereClauseSet.add(`org.org_id in (select unnest(children) from org_children)`)
                }

                // If no search, only show 1 level below orgs
                if(!isSearchorFilter) orgWhereClauseSet.add(`parent_org_id = ${orgId}`)
            }
            
            if(isSearchorFilter || exportData) {
                if(orgType == 3) {
                    venueWhereClauseSet.add(`venue.org_id in (select unnest(array_append(children, ${orgId})) from org_children) and venue.is_active = true`)
                } else {
                    venueWhereClauseSet.add(`venue.org_id in (select unnest(children) from org_children) and venue.is_active = true`)
                }
            } else venueWhereClauseSet.add(`venue.org_id = ${orgId} and venue.is_active = true`)

        }
        else if(filter == 'Issues') {
            orgCTESet.add('getAlarms')
            orgJoinClauseSet.unshift(`inner join org_list ol on org.org_id = ol.org_id`)
            orgColumnsSetDesc.set('leafNode', `false as "leafNode"`)

            venueCTESet.add('getAlarmsVenue')
            venueJoinClauseSet.unshift(`inner join venue_list vl on venue.venue_id = vl.venue_id`)
        }
        else if(filter == 'Offline') {

            orgCTESet.add(
                `offline_org_view as (
                    select unnest(array_append(children, ${orgId})) as org_id from public."Organization" where org_id = ${orgId} and is_active = true
                ),
                org_list as (
                    select distinct infra."org_id" :: integer, infra."venue_id"::integer
                    from "Infrastructure" infra
                    join offline_org_view org ON infra."org_id" = org."org_id"
                    where infra."status" = 'disconnected' and is_active = true and enabled = true
                    and infra."org_id" NOT IN (
                        select distinct "org_id"
                        from "Infrastructure"
                        where "status" = 'connected' and is_active = true
                    )
                )`)

            orgColumnsSetDesc.set('leafNode', `false as "leafNode"`)
            orgJoinClauseSet.unshift(`inner join org_list ol on org.org_id = ol.org_id`)
            
            venueJoinClauseSet.unshift(`inner join venue_list vl on venue.venue_id = vl.venue_id`)
            venueCTESet.add(
                `
                venue_list as (
                    select venue.venue_id from org_list left join "Venue" venue on (venue.venue_id = org_list.venue_id or org_list.venue_id = any(venue.children)) where venue.is_active = true ${venueState}
                )
                `
            )
        }

        let orgCTE = orgCTESet.size > 0 ? `with ${(await this.orgListUtil.buildOrgFields(orgCTESet, orgCTESetDesc)).join(',\n')} ` : ''
        let venueCTE = venueCTESet.size > 0 ? `with ${(await this.orgListUtil.buildOrgFields(venueCTESet, venueCTESetDesc)).join(',\n')} ` : ''
        let orgWhereClause = orgWhereClauseSet.size > 0 ? `where ${Array.from(orgWhereClauseSet).join(' and \n')}` : ''
        let orgOrderByClause = orgOrderBySet.size > 0 ? `order by ${orgOrderBySetDesc.get(orderBy)}` :''
        let venueOrderByClause = venueOrderBySet.size > 0 ? `order by ${venueOrderBySetDesc.get(orderBy)}` :''
        
        let mainQuery = ''  

        // Get current org is true without search or filter
        if(getCurrentOrg && !isSearchorFilter && !exportData) {
            let currentOrgRes = await this.orgListUtil.getCurrentOrgData({orgId, orgColumnsSet, orgColumnsSetDesc, orgCTE, orgJoinClauseSet, columns, orgCTESetDesc, traffic, clients, ticket, proposedAmt, proposedSubscription, getOptCount, getZone, timezoneOffset, startDate, endDate})
            return currentOrgRes
        }

        if (isSearchorFilter || exportData) {
            buildHierarchy = true

            // hasOnlyChild return orgs as highlighted
            let prefixOrgHighlited = `true as highlighted`

            // in MSP view, is no search then org shouldn't be highlighted and hasOnlyChild return orgs as highlighted
            let orgHighlighted = search || !getAlarms ? `true as highlighted` : `false as highlighted`


            orgColumnsSet.add('parentPath')
            venueColumnsSet.add('parentPath')

            venueCTESet.delete('alert')

            // Changes to do if view is MSP or org has a sub business
            if(isMSPView) {
                venueWhereClauseSet.add('venue.venue_type = 1')
            }

            // Set Order By
            orgOrderBySetDesc.set('name',`lower("orgName") ${order}`)
            orgOrderBySetDesc.set('alarms', `"criticalAlarms" ${order}, "majorAlarms" ${order}, lower("orgName") asc`)
    
            venueOrderBySetDesc.set('name',`lower("venueName") ${order}`)
            venueOrderBySetDesc.set('alarms', `"criticalAlarms" ${order}, "majorAlarms" ${order}, lower("venueName") asc`)     
            venueOrderBySetDesc.set('designsites', `lower("venueName") ${order}`)           
            venueOrderBySetDesc.set('deploymentsites', `lower("venueName") ${order}`)           

            // Venue combined list sort
            let venueCombinedListSort = `order by len asc, ${venueOrderBySetDesc.get(orderBy)}`
            
            // if(columns?.includes('state')){
            //     venueCombinedListSort = `order by len asc`
            // }

            let cte = `${orgCTESet.size > 0 ? `${(await this.orgListUtil.buildOrgFields(orgCTESet, orgCTESetDesc)).join(',\n')},`:''} ${venueCTESet.size > 0 ? `${(await this.orgListUtil.buildOrgFields(venueCTESet, venueCTESetDesc)).join(',\n')},`:''}`
            let fieldsRes = await this.orgListUtil.buildUnionSelector(orgColumnsSet, venueColumnsSet)
            let orgFields:string[] =fieldsRes.orgFields
            let venueFields:string[] = fieldsRes.venueFields

            // Prefix Joins
            let orgPrefixJoinClauseSet = []
            let venuePrefixJoinClauseSet = []

            // Infra
            if(viewType == 'Network' || (viewType == 'Business' && (columns?.includes('infrastructure')))) {
                orgPrefixJoinClauseSet.push(`left join "Infrastructure" infra on ((org.org_id = infra.org_id or infra.org_id = any(org.children))and infra.is_active = true)`)
                venuePrefixJoinClauseSet.push(`left join "Infrastructure" infra on ((venue.venue_id = infra.venue_id or infra.venue_id = any(venue.children)) and infra.is_active = true)`)
            }

            // Venue
            if(columns?.includes('venue') || columns?.includes('deploymentsites') || columns?.includes('livesites') || columns?.includes('venue') || columns?.includes('designsites')){
                orgPrefixJoinClauseSet.push(`left join "Venue" venue on ((org.org_id = venue.org_id or venue.org_id = any(org.children))and venue.is_active = true)`)
            }

            // Return Highlighted Field
            orgFields.push('highlighted')
            venueFields.push('highlighted')

            orgOrderBySetDesc.set('country', `country ${order}`)
            venueOrderBySetDesc.set('country', `country ${order}`)

            if(search) {

                let orgSearchSet: Set<string> = new Set([`org.display_name ilike '%${search}%'`])
                let venueSearchSet: Set<string> = new Set([`venue.name ilike '%${search}%'`])
                if(columns?.includes('notes')) {
                    orgSearchSet.add(`org.notes ilike '%${search}%'`)
                    venueSearchSet.add(`venue.venue_notes ilike '%${search}%'`)
                }

                orgColumnsSetDesc.set(`leafNode`,`case when org_type_id = 3 then false else org.leaf_node end as "leafNode"`)
                
                //Build Org Search for where clause
                orgWhereClauseSet.add(
                    `
                    (
                        ${Array.from(orgSearchSet).join(' or \n')}
                    )
                `
                )

                //Build Venue Search fir where clause
                venueWhereClauseSet.add(
                    `
                    (
                        ${Array.from(venueSearchSet).join(' or \n')}
                    )
                    `
                )
            }

            // Search Mid Query
            let midQuery = `
            top_orgs as (
                select "orgId"
                from org_combined_list_without_sort
                where coalesce(array_length("parentPath", 1),0) = ${level}
                order by coalesce(array_length("parentPath", 1),0) asc, ${orgOrderBySetDesc.get(orderBy)} limit ${limit} offset ${offset}
            ),
            org_combined_list as (
                select oclws.*,
                        coalesce(array_length("parentPath", 1), 0) as len
                from org_combined_list_without_sort oclws
                join top_orgs top
                    on (
                        oclws."orgId" = top."orgId"
                        or top."orgId" = any(oclws."parentPath")
                    )
            ),
            venue_final_view as (
                select venue_combined_list.*
                from venue_combined_list 
                where venue_combined_list."orgId" in (select "orgId" from org_combined_list) or venue_combined_list."orgId" = ${orgId}
                ${venueCombinedListSort}
            ),
            union_venue_org as (
                select cast(null as integer) as "venueId", "orgId" from org_combined_list where len = ${level}
                union all
                select "venueId", cast(null as integer) as "orgId" from venue_combined_list where "orgId" = ${orgId} and len = 0
            ),
            final_org_list_sort as ( -- final orgs
                select org_combined_list.* from org_combined_list
                    join (select "orgId" from union_venue_org) unique_org
                on (org_combined_list."orgId" = unique_org."orgId" or
                unique_org."orgId" = any(org_combined_list."parentPath")
                )
            ),
            final_org_venue as (
            select cast(null as integer) as _venue_id, "orgId" from final_org_list_sort
                union all
            select "venueId" as _venue_id, cast(null as integer) as "orgId" from union_venue_org where "venueId" is not null
            ),
            final_venue_list as ( -- final venues
                select
                ${Array.from(venueFields).map((it: string) => it === `"orgId"` ? `venue_final_view."orgId"` : it).join(',\n')}
                from venue_final_view
                join final_org_venue
                on ((final_org_venue._venue_id is null and final_org_venue."orgId" = venue_final_view."orgId") or
                   (final_org_venue._venue_id is not null and (
                   venue_final_view."venueId" = final_org_venue._venue_id or
                       final_org_venue._venue_id = venue_final_view."parentPath"[1]
                   ))
                   )
            )
            select ${venueFields.join(',')} from final_venue_list
            union all
            select ${orgFields.join(',')} from final_org_list_sort
            
            `
            if (isShasta) { 
                midQuery = `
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
                ),
                venue_final_view as (
                    select venue_combined_list.*
                    from venue_combined_list inner join org_combined_list on (venue_combined_list."orgId" = org_combined_list."orgId") ${venueCombinedListSort}
                )
                select ${venueFields.join(',')} from venue_final_view
                union all
                select ${orgFields.join(',')} from org_combined_list
                `
            }

            // In search, find all above req orgs if shasta else only uptill business orgs
            let orgTypeWhere = isShasta ? `and (org_type_id = 2 or org_type_id = 3)` : isMSP ? `and ((org_type_id = 2 and array_length(parent_path,1) > 1) or org_type_id = 3)` : isSubMSP ? `and org_type_id = 3` : isBusiness ? `and org_type_id = 3 and array_length(org.parent_path,1) > ${level - 1}` : `and org_type_id = 3`

            let venueWhereClause = venueWhereClauseSet.size > 0 ? `where ${Array.from(venueWhereClauseSet).join(' and \n')}` : ''
            let orgWhereClause = orgWhereClauseSet.size > 0 ? `where ${Array.from(orgWhereClauseSet).join(' and \n')}` : ''
        
            let params = {orgId, limit, offset, isShasta, cte, venueColumnsSet, venueColumnsSetDesc, venueJoinClauseSet, venuePrefixJoinClauseSet, venueWhereClause,
                venueOrderBySetDesc, orderBy, order, orgTypeWhere, orgColumnsSet, orgColumnsSetDesc, orgPrefixJoinClauseSet, orgOrderBySetDesc, venueFields, orgFields, getAlarms, midQuery, orgWhereClause, orgJoinClauseSet, orgHighlighted, orgType, venueCombinedListSort}

            if (!search && state) {
                mainQuery = await this.orgFilterGrid.getOrgStateQuery(params)
            }
            else {
                mainQuery = 
                // (isMSPView || (orgType == 3 && !leafNode)) ?

                `
                with
                ${cte}
                venue_view as (
                    select ${(await this.orgListUtil.buildOrgFields(venueColumnsSet, venueColumnsSetDesc)).join(',\n')} 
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
                    select ${(await this.orgListUtil.buildOrgFields(venueColumnsSet, venueColumnsSetDesc)).join(',\n')} 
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
                org_view as (
                    select ${(await this.orgListUtil.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')} 
                    from "Organization" org ${Array.from(orgJoinClauseSet).join('\n')}
                    ${orgWhereClause}
                    group by "orgId"
                ),
                required_org_venue as (
                    select distinct "orgId" as org_id, org.parent_path as "parentPath", array_append(org.parent_path, org_id) as parent_arr
                    from venue_view
                    left join "Organization" org on (venue_view."orgId" = org.org_id) ${stateFilterQuery.length > 0 ? `and ${stateFilterQuery}` : ''}
                ),
                _required_org1 as (
                    select parent_list.org_id
                    from (
                            select distinct _org_id as org_id from org_view, unnest("parentPath")  _org_id
                    ) as parent_list
                    left join org_view
                    on(parent_list.org_id = org_view."orgId")
                    left join "Organization" org on (parent_list.org_id = org.org_id)
                    where org_view."orgId" is null ${orgTypeWhere}
                ),
                _required_org2 as (
                    SELECT DISTINCT unnested_values.org_id
                    FROM (
                        SELECT DISTINCT UNNEST(parent_arr) AS org_id
                        FROM required_org_venue
                    ) AS unnested_values
                    LEFT JOIN "Organization" org
                    ON unnested_values.org_id = org.org_id
                    where org.org_type_id != 1 ${orgTypeWhere}
                ),
                required_org as (
                    select org_id from _required_org1 where org_id not in (select "orgId" from org_view)
                    union
                    select org_id from _required_org2 where org_id not in (select "orgId" from org_view)
                ),
                prefix_org_list as (
                    select ${(await this.orgListUtil.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')} 
                    from "Organization" org ${Array.from(orgPrefixJoinClauseSet).join('\n')}
                    where org.org_id in (select org_id from required_org) and org.is_active = true
                    group by "orgId"
                ),
                org_combined_list_without_sort as (
                    select org_view.*, ${orgHighlighted}
                    from org_view
                    union all
                    select prefix_org_list.*, ${prefixOrgHighlited}
                    from prefix_org_list
                ),
                ${midQuery}
                `
            }

        
            orgColumnsSet.add('highlighted')
            venueColumnsSet.add('highlighted')

        }
        else if (orgType == 1 || orgType == 2) {
            orgColumnsSetDesc.set(`leafNode`, `case when org_type_id = 2 then org.leaf_node else false end as "leafNode"`)
            mainQuery = 
                `
                ${orgCTE}
                select ${(await this.orgListUtil.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')} 
                from "Organization" org ${Array.from(orgJoinClauseSet).join('\n')}
                ${orgWhereClause}
                group by "orgId"
                ${orgOrderByClause}
                limit ${limit} offset ${offset}
            `
        }
        else if (orgType == 3) {
            venueCTESet.delete('alert')
            let venueWhereClause = venueWhereClauseSet.size > 0 ? `where ${Array.from(venueWhereClauseSet).join(' and \n')}` : ''
            let cte = `${orgCTESet.size > 0 ? `${(await this.orgListUtil.buildOrgFields(orgCTESet, orgCTESetDesc)).join(',\n')},`:''} ${venueCTESet.size > 0 ? `${(await this.orgListUtil.buildOrgFields(venueCTESet, venueCTESetDesc)).join(',\n')},`:''}`

            let fieldsRes = await this.orgListUtil.buildUnionSelector(orgColumnsSet, venueColumnsSet)
            let orgFields:string[] =fieldsRes.orgFields
            let venueFields:string[] = fieldsRes.venueFields

            mainQuery = 
                `
                with 
                ${cte}
                org_view as (
                    select ${(await this.orgListUtil.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')}
                    from "Organization" org ${Array.from(orgJoinClauseSet).join('\n')}
                    ${orgWhereClause}
                    group by "orgId"
                    ${orgOrderByClause}
                ),
                venue_view as (
                    select ${(await this.orgListUtil.buildOrgFields(venueColumnsSet, venueColumnsSetDesc)).join(',\n')} 
                    from "Venue" venue ${Array.from(venueJoinClauseSet).join('\n')}
                    ${venueWhereClause}
                    group by venue.venue_id
                    ${venueOrderByClause}
                ),
                union_view as (
                    select ${venueFields.join(',')} from venue_view
                    union all
                    select ${orgFields.join(',')} from org_view
                )
                select * from union_view
                limit ${limit} offset ${offset}

                `
        }
        // else if (orgType == 3 && leafNode) {
        
        //     venueWhereClauseSet.add('venue_type = 1')
        //     let venueWhereClause = venueWhereClauseSet.size > 0 ? `where ${Array.from(venueWhereClauseSet).join(' and \n')}` : ''

        //     mainQuery = 
        //         `
        //         ${venueCTE}
        //         select ${(await this.orgListUtil.buildOrgFields(venueColumnsSet, venueColumnsSetDesc)).join(',\n')} 
        //         from "Venue" venue ${Array.from(venueJoinClauseSet).join('\n')}
        //         ${venueWhereClause}
        //         group by venue.venue_id
        //         ${venueOrderByClause}
        //         limit ${limit} offset ${offset}
        //         `
        // }

        if(mainQuery) {
            // console.log('mainQuery\n', mainQuery)
            if(columns?.includes('traffic')) traffic = true
            if(columns?.includes('clients')) clients = true
            if(columns?.includes('proposedamt')) proposedAmt = true
            if(columns?.includes('proposedsubscription')) proposedSubscription = true
            if(columns?.includes('connectivity')) getCloudConnectivity = true
            if(columns?.includes('tasks')) getTasks = true
            if(columns?.includes('reboottrend')) getRebootTrend = true

            let result = await this.dataSource.execute(mainQuery)

            // If no result found and getCurrentOrg is false return []
            if(!result.length && !getCurrentOrg) return []

            if(getCurrentOrg) {
                let currentOrgRes = await this.orgListUtil.getCurrentOrgData({orgId, orgColumnsSet, orgColumnsSetDesc, orgCTE, orgJoinClauseSet, columns, orgCTESetDesc})
                let foundOrgs = false
                let i = 0
                for(i; i<result.length; i++){
                    if(result[i].venueId == null) {
                        result.splice(i, 0, currentOrgRes[0])
                        foundOrgs = true
                        break;
                    }
                }

                if(!foundOrgs){
                    result.splice(i, 0, currentOrgRes[0]) // if only venues are in the response then add org at last of the array
                }
            }
            
            const fetchIdsRes = this.orgListUtil.fetchOrgVenueIds(result)
            const venueIds = fetchIdsRes?.venueIdArr
            const orgIds = fetchIdsRes?.orgIdArr

            let [venueTrafficRes, venueClientRes, orgTrafficRes, orgClientsRes, orgTicketRes, venueTicketRes, orgBillingRes, venueBillingRes, orgOnlineVenueRes, venueOnlineVenueRes, orgOptCountZoneRes, venueOptCountZoneRes, orgCloudConnectivityRes, venueCloudConnectivityRes, orgTasksRes, venueTasksRes, venueRebootTrendRes]: any = await Promise.all([
                traffic && venueIds.length ? this.graphService.getTrafficForVenues(venueIds, new Date().toISOString(), new Date().toISOString(), timezoneOffset, true) : Promise.resolve({}),
                clients && venueIds.length ? this.graphService.getClientsForVenues(venueIds, new Date().toISOString(), new Date().toISOString(), timezoneOffset, true) : Promise.resolve({}),
                traffic && orgIds.length ? this.graphService.getTrafficForOrgs(orgIds, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                clients && orgIds.length ? this.graphService.getClientsForOrgs(orgIds, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                ticket && orgIds.length ? this.apiClient.interMicroServiceCall({method:'GET', url:`${process.env.TICKET_URL}/ticket/orglist/count?orgIds=${orgIds.join(',')}`}) : Promise.resolve({ data: null, error: null }),
                ticket && venueIds.length ? this.apiClient.interMicroServiceCall({method:'GET', url:`${process.env.TICKET_URL}/ticket/venuelist/count?venueIds=${venueIds.join(',')}`}) : Promise.resolve({ data: null, error: null }),
                (proposedAmt || proposedSubscription) && orgIds.length ? this.apiClient.interMicroServiceCall({method:'GET', url:`${process.env.BILLING_URL}/orglist/proposal/count?orgIds=${orgIds?.join(',')}`}) : Promise.resolve({ data: null, error: null }),
                (proposedAmt || proposedSubscription) && venueIds.length ? this.apiClient.interMicroServiceCall({method:'GET', url:`${process.env.BILLING_URL}/venues/proposal/count?venueIds=${venueIds?.join(',')}&proposalFilter=proposedSubscription`}) : Promise.resolve({ data: null, error: null }),
                getOnlineVenueCount && orgIds.length  ? await this.orgListUtil.getOnlineVenueCount(orgIds, 'org') : Promise.resolve({}),
                getOnlineVenueCount && venueIds.length  ? await this.orgListUtil.getOnlineVenueCount(venueIds, 'venue') : Promise.resolve({}),
                (getOptCount || getZone) && orgIds.length ? await this.orgListUtil.getOptCount(orgIds, 'org', {getOptCount, getZone}) : Promise.resolve({}),
                (getOptCount || getZone) && venueIds.length ? await this.orgListUtil.getOptCount(venueIds, 'venue', {getOptCount, getZone}) : Promise.resolve({}),
                getCloudConnectivity && orgIds.length ? await this.graphService.getCloudConnectivityForOrgs(orgIds, startDate, endDate, timezoneOffset) : Promise.resolve({}),
                getCloudConnectivity && venueIds.length ? await this.graphService.getCloudConnectivityForVenues(venueIds, startDate, endDate, timezoneOffset) : Promise.resolve({}),
                getTasks && orgIds.length ? await this.orgListUtil.getTasksCount(orgIds, 'org') : Promise.resolve({}),
                getTasks && venueIds.length ? await this.orgListUtil.getTasksCount(venueIds, 'venue') : Promise.resolve({}),
                getRebootTrend && venueIds.length ? this.graphService.getRebootTrendForVenues(venueIds, startDateReboot, endDateReboot, timezoneOffset, this.currentUser.isShastaAdmin ? this.currentUser.isShastaAdmin : false) : Promise.resolve({}),
            ]);
            
            result = result?.map((it: any) => {
                if (it.venueId) {
                    return Util._objectWithProperties(it, this.orgListUtil.extractKeys(Array.from(venueColumnsSet.keys()), false))
                } else {
                    return Util._objectWithProperties(it, this.orgListUtil.extractKeys(Array.from(orgColumnsSet.keys()), false))
                }
            })

            result = await this.orgListUtil.fetchOrgData(result, {traffic, clients, ticket, proposedAmt, proposedSubscription, traverseVenues, getOnlineVenueCount, getOptCount, getZone, getCloudConnectivity, getTasks, getRebootTrend}, venueTrafficRes, venueClientRes, orgTrafficRes, orgClientsRes, orgTicketRes?.data, venueTicketRes?.data, orgBillingRes?.data, venueBillingRes?.data, allowedVenue, orgOnlineVenueRes, venueOnlineVenueRes, orgOptCountZoneRes, venueOptCountZoneRes, orgCloudConnectivityRes, venueCloudConnectivityRes, orgTasksRes, venueTasksRes, venueRebootTrendRes)

            if(buildHierarchy) {
                let res: any
                if(isShasta || isMSPView || getCurrentOrg ) {
                    
                    if(getCurrentOrg == true) {
                        level = level-1
                        if(isBusiness && venueIds.length) orgId = 0 // Special case to handle to buildhierarchy ... Set orgId to 0 if org is business and result from db contains venues.
                    }
                    res = this.orgFieldSelector.buildHierarchy(result, {topVenueParentLength:0, includeOrgs:true, orgId: orgId, level: level})
                }
                else {
                    res = this.orgFieldSelector.buildHierarchy(result, {topVenueParentLength:0, includeOrgs:false})
                }
                return res
            } else return result
        }    
        else return []
    }

    async getOnlyOrgsList(params:any) {
        let {orgId, offset, limit, filter, getAlarms, viewType,response, columns, exportData, requiredOrderOrgs, orgViewRes, timezoneOffset, orderBy, order, search, state, traffic, clients, ticket, proposedAmt, proposedSubscription, getOnlineVenueCount, getOptCount, getZone, isFilter, orgRes, orgType, level, viewOrgId, leafNode, allowedVenue, traverseVenues, isShasta, isMSP, isSubMSP, isBusiness, isMSPView, isLeafNodeBusView, getCurrentOrg} = params
        let buildHierarchy = false
        let query = ''
        let orgJoinClauseSet = []
        

        let orgColumnsSet = this.orgFieldSelector.orgColumnsSet
        orgColumnsSet.add('parentPath')

        let orgColumnsSetDesc = this.orgFieldSelector.orgColumnsSetDesc
        orgColumnsSetDesc.set('leafNode','leaf_node as "leafNode"')

        if(columns?.includes('orgaddress')) orgColumnsSet.add('orgAddress')
        if(columns?.includes('country')) orgColumnsSet.add('country')
        if(columns?.includes('infrastructure')) {
            orgColumnsSet.add(`onlineInfras`)
            orgColumnsSet.add(`totalInfras`)
            orgJoinClauseSet.push(`left join "Infrastructure" infra on ((org.org_id = infra.org_id or infra.org_id = any(org.children)) and infra.is_active = true)`)            
        }
        if(columns?. includes('createdat')) orgColumnsSet.add('createdAt')

        let fieldsRes = await this.orgListUtil.buildUnionSelector(orgColumnsSet, new Set([]))
        let orgFields:string[] =fieldsRes.orgFields

        let orgOrderBySet: Set<string> = new Set([orderBy])
        let orgOrderBySetDesc = await this.orgFieldSelector.getOrgOrderBy(order)

        if(getCurrentOrg && !search) {
            let currentOrgRes = await this.orgListUtil.getCurrentOrgData({orgId, orgColumnsSet, orgColumnsSetDesc, orgJoinClauseSet})
            return currentOrgRes
        }
        if (search) {
            // Heirarchy code
            let orgTypeWhere = isShasta ? `and (org_type_id = 2 or org_type_id = 3)` : isMSP ? `and ((org_type_id = 2 and array_length(parent_path,1) > 1) or org_type_id = 3)` : isSubMSP ? `and org_type_id = 3` : isBusiness ? `and org_type_id = 3 and array_length(org.parent_path,1) > ${level - 1}` : `and org_type_id = 3`
            buildHierarchy = true
            orgFields.push('highlighted')
            orgOrderBySetDesc.set('name',`lower("orgName") ${order}`)
            orgOrderBySetDesc.set('alarms', `"criticalAlarms" ${order}, "majorAlarms" ${order}, lower("orgName") asc`)
            
            query = 
            `
            with org_list as (
                select children as org_id from "Organization" where org_id = ${orgId} and is_active = true
            ),
            org_view as (
                select ${(await this.orgListUtil.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')}
                from "Organization" org ${Array.from(orgJoinClauseSet).join('\n') || ''}
                where org.org_id in (select unnest(org_id) from org_list)
                and display_name ilike '%${search}%'
                group by org.org_id
            ),
            required_orgs as (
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
                select ${(await this.orgListUtil.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')}
                from "Organization" org ${Array.from(orgJoinClauseSet).join('\n')}
                where org.org_id in (select org_id from required_orgs) and org.is_active = true
                group by org.org_id
            ),
            org_combined_list_without_sort as (
                select org_view.*, true as highlighted
                from org_view
                union all
                select prefix_org_list.*, false as highlighted
                from prefix_org_list
            ),
            _org_combined_list as (
                select *,coalesce(array_length("parentPath", 1),0) as len
                from org_combined_list_without_sort
            ),
            org_list_limit as (
                select "orgId" as org_id from _org_combined_list where len = ${level} limit ${limit} offset ${offset}
            )
            select ${orgFields}
            from _org_combined_list
            join (select org_id from org_list_limit) unique_org
            on (_org_combined_list."orgId" = unique_org.org_id or
                unique_org.org_id = any(_org_combined_list."parentPath")
            )
            order by len asc, ${orgOrderBySetDesc.get(orderBy)}
            `

        } else {
            // Single Expand code
            orgColumnsSet.delete('parentPath')
            query = 
            `
            select ${(await this.orgListUtil.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')}
            from "Organization" org ${Array.from(orgJoinClauseSet).join('\n')} 
            where org.parent_org_id = ${orgId} and org.is_active = true and org.org_type_id != 4
            group by org.org_id
            order by ${orgOrderBySetDesc.get(orderBy)}
            limit ${limit} offset ${offset}
            `
        }

        if(query) {
            let result = await this.dataSource.execute(query)
            // If no result found return []
            if(!result.length) return []
            if(buildHierarchy) {
                let res: any
                if(isShasta) {
                    res = this.orgFieldSelector.buildHierarchy(result, {topVenueParentLength:0, includeOrgs:true, orgId: orgId, level: level})
                } else {
                    res = isMSPView || !isLeafNodeBusView ? this.orgFieldSelector.buildHierarchy(result, {topVenueParentLength:0, includeOrgs:true, orgId: orgId, level: level}) : this.orgFieldSelector.buildHierarchy(result, {topVenueParentLength:0, includeOrgs:false})
                }
                if(getCurrentOrg) {
                    let currentOrgRes = await this.orgListUtil.getCurrentOrgData({orgId, orgColumnsSet, orgColumnsSetDesc, orgJoinClauseSet})
                    currentOrgRes[0]['children'] = res
                    return currentOrgRes[0]
                }
                return res
            } else return result
        } else return []
    }
}