import { BindingScope, inject, injectable } from '@loopback/core';
import { BaseLogger } from '../../../logging';
import { DbDataSource } from '../../../datasources';
import { AuthenticationBindings } from '@loopback/authentication';
import { InfraFieldSelector, GraphService } from '../..';
import { APIClient, APIClientBindings } from '../../../components';
import { OrgFieldSelector } from '.';

@injectable({ scope: BindingScope.TRANSIENT })
export class OrgUtilGrid extends BaseLogger {
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
        @inject("services.graph-service") private graphService: GraphService,
        @inject("services.org-field-selector") private orgFieldSelector: OrgFieldSelector,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
    ) {
        currentUser = currentUser || {}
        super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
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

    buildOrgFields = async (orgColumnsSet: Set<string>, orgColumnsSetDesc: Map<string, string>) => {
        return Array.from(orgColumnsSet).map((it: string) => orgColumnsSetDesc.get(it) || it);
    }

    buildUnionSelector = async(orgColumnsSet:Set<string>, venueColumnsSet:Set<string>) => {
        const allElements = new Set([...orgColumnsSet, ...venueColumnsSet]);
        const orgFields: string[] = []
        const venueFields: string[] = []
        allElements.forEach(element => {
            if(orgColumnsSet.has(element)) {
                orgFields.push(`"${element}"`)
            } else {
                orgFields.push(`null as "${element}"`)
            }
            if(venueColumnsSet.has(element)) {
                venueFields.push(`"${element}"`)
            } else {
                venueFields.push(`null as "${element}"`)
            }
        })
        return {orgFields:orgFields, venueFields:venueFields}
    }

    fetchOrgVenueIds = (jsonObj:any) => {
        let orgIdArr: number[] = [];
        let venueIdArr: number[] = [];

        jsonObj.forEach((obj:any) => {
            if (obj?.venueId) {
                venueIdArr.push(obj.venueId);
            } else {
                orgIdArr.push(obj.orgId);
            }
        });
    
        return { orgIdArr, venueIdArr };
    }

    getOnlineVenueCount = async(Ids: number[], type:String) => {
        let cte = 
        `
        with venue_infra_counts as (select venue.venue_id, venue.org_id,
            count(distinct infra_item_id)::integer as _totalinfras,
              count(distinct infra_item_id) filter(where real_infra = true) as _totalrealinfras,
            count(distinct infra_item_id) filter(where status = 'connected') as _onlineinfras
            from "Venue" venue
                   left join (select * from "Infrastructure" where is_active = true) infras
                      on(venue.venue_id = infras.venue_id or infras.venue_id  = any(venue.children))
                   where venue.is_active = true
            group by venue.venue_id, venue.org_id
           )
        `
        let selectQuery = type == 'org' ?
        `
        select org.org_id as "orgId",
        count(distinct venue_infra_counts.venue_id) filter (where venue_infra_counts._totalinfras = 0 or venue_infra_counts._totalrealinfras = 0 or venue_infra_counts._onlineinfras > 0)::integer as "onlineVenue"
        from "Organization" org
        left join venue_infra_counts 
        on (venue_infra_counts.org_id = org.org_id or venue_infra_counts.org_id = any(org.children))
        where org.org_id in (${Ids.join(',')}) 
        group by org.org_id
        `
        :
        `
        
        select venue.venue_id as "venueId",
        count(distinct venue_infra_counts.venue_id) filter (where venue_infra_counts._totalinfras = 0 or venue_infra_counts._totalrealinfras = 0 or venue_infra_counts._onlineinfras > 0)::integer as "onlineVenue"
        from "Venue" venue
        left join venue_infra_counts 
        on (venue_infra_counts.venue_id = venue.venue_id or venue_infra_counts.venue_id = any(venue.children))
        where venue.venue_id in (${Ids.join(',')}) 
        group by venue.venue_id
        `
        let query = 
        `
        ${cte}
        ${selectQuery}
        `

        try {
            var res: any = await this.dataSource.execute(query);
            return res
       
        } catch (e) {
            this.error(`getOnlineVenueCount: Error in fetching online venue counts for ${type}Ids ${Ids} : ${JSON.stringify(e)}`);
            return {};
        }
    }

    getTasksCount = async(Ids: number[], type:String) => {
        let query = type == 'org' ?
        `select org.org_id as "orgId",
        (count(distinct infra_item_id) filter (where installed = false)+count(distinct infra_item_id) filter (where photos = false)+count(distinct infra_item_id) filter (where initialized = false)+count(distinct infra_item_id) filter (where validated = false))::integer as "pendingTasks",
        (count(distinct infra_item_id) filter (where installed is not null)+count(distinct infra_item_id) filter (where photos is not null)+count(distinct infra_item_id) filter (where initialized is not null)+count(distinct infra_item_id) filter (where validated is not null))::integer as "totalTasks"
        from "Organization" org
        left join (select * from "Infrastructure" where is_active = true) infra
        on (infra.org_id = org.org_id or infra.org_id = any(org.children))
        where org.is_active = true and org.org_id in (${Ids.join(',')})
        group by org.org_id;
        `
        :
        `
        select venue.venue_id as "venueId",
        (count(distinct infra_item_id) filter (where installed = false)+count(distinct infra_item_id) filter (where photos = false)+count(distinct infra_item_id) filter (where initialized = false)+count(distinct infra_item_id) filter (where validated = false))::integer as "pendingTasks",
        (count(distinct infra_item_id) filter (where installed is not null)+count(distinct infra_item_id) filter (where photos is not null)+count(distinct infra_item_id) filter (where initialized is not null)+count(distinct infra_item_id) filter (where validated is not null))::integer as "totalTasks"
        from "Venue" venue
        left join (select * from "Infrastructure" where is_active = true) infra
        on (infra.venue_id = venue.venue_id or infra.venue_id = any(venue.children))
        where venue.is_active = true and venue.venue_id in (${Ids.join(',')})
        group by venue.venue_id;
        `

        try {
            var res: any = await this.dataSource.execute(query);
            return res
       
        } catch (e) {
            this.error(`getTasksCount: Error in fetching tasks counts for ${type}Ids ${Ids} : ${JSON.stringify(e)}`);
            return {};
        }
    }

    getOptCount = async(Ids: number[], type:String, fields:{getOptCount:any, getZone:any}) => {
        let {getOptCount, getZone} = fields

        let columnsSet: Set<string> = new Set([])
        if(getOptCount) {
            columnsSet.add(`
                count(distinct id) filter (where alert_type = 'alarm')::integer as "optAlarmCount",
                count(distinct id) filter (where alert_type = 'ticket')::integer as "optTicketCount",
                count(distinct id) filter (where alert_type = 'notification')::integer as "optScheduleCount"
            `)
        }

        if(getZone) {
            columnsSet.add(`
                case when count(distinct alert.id) filter (where alert.alert_impact = 2 and alert.alert_type = 'alarm')::integer > 0 then 'RED_ZONE' else case when count(distinct alert.id) filter (where alert.alert_impact = 1 and alert.alert_type = 'alarm')::integer > 0 then 'ORANGE_ZONE' else case when count(distinct alert.id) filter (where alert.alert_impact = 0 and alert.alert_type = 'alarm')::integer > 0 then 'YELLOW_ZONE' else 'GREEN_ZONE' end end end zone 
            `)
        }

        let cte = 
        `
        with alert as ( 
            select id, org_id, venue_id, affected_venues, alert_impact, alert_type from alerts where alert_status = 'open'
        )
        `
        let selectQuery = type == 'org' ?
        `
        select org.org_id as "orgId",
        ${Array.from(columnsSet).join(',')}
        from "Organization" org left join alert on (alert.org_id = org.org_id or alert.org_id = any(org.children))
        where org.is_active = true and org.org_id in (${Ids.join(',')})
        group by org.org_id
        `
        :
        `
        
        select venue.venue_id as "venueId",
        ${Array.from(columnsSet).join(',')}
        from "Venue" venue left join alert on ((alert.venue_id = venue.venue_id or alert.venue_id = any(venue.children) or venue.venue_id = any(affected_venues) or (venue.children && alert.affected_venues)))
        where venue.is_active = true and venue.venue_id in (${Ids.join(',')})
        group by venue.venue_id
        `
        let query = 
        `
        ${cte}
        ${selectQuery}
        `

        try {
            var res: any = await this.dataSource.execute(query);
            return res
       
        } catch (e) {
            this.error(`getOptCount: Error in fetching operation column counts for ${type}Ids ${Ids} : ${JSON.stringify(e)}`);
            return {};
        }
    }

    fetchOrgData = async(data: any, fields: { traffic: boolean, clients: boolean, ticket:boolean, proposedAmt:boolean, proposedSubscription:boolean, traverseVenues:boolean, getOnlineVenueCount:boolean, getOptCount:boolean, getZone:boolean, getCloudConnectivity:boolean, getTasks: boolean, getRebootTrend: boolean, getClientsCount: boolean}, venueTrafficRes: any, venueClientsRes: any, orgTrafficRes:any, orgClientsRes:any, orgTicketRes:any, venueTicketRes:any, orgBillingRes:any, venueBillingRes:any, allowedVenue:any, orgOnlineVenueRes:any, venueOnlineVenueRes:any, orgOptCountZoneRes:any, venueOptCountZoneRes:any, orgCloudConnectivityRes:any, venueCloudConnectivityRes:any, orgTasksRes: any, venueTasksRes: any, venueRebootTrendRes: any, orgClientsCountRes: any, venueClientsCountRes: any) => {
        data.map((item:any) => {
            let { traffic, clients, ticket, proposedAmt, proposedSubscription, traverseVenues, getOnlineVenueCount, getOptCount, getZone, getCloudConnectivity, getTasks, getRebootTrend, getClientsCount} = fields;
            // Venue
            if(item?.venueId) {
                if(traverseVenues && !allowedVenue?.includes(item?.venueId)) {
                    item.restricted = true
                }
                else item.restricted = false
                if(traffic) {
                    const _venueTrafficRes = venueTrafficRes[item?.venueId];
                    if (_venueTrafficRes && _venueTrafficRes?.length == 2) {
                        item['uplink'] = _venueTrafficRes[0]
                        item['downlink'] = _venueTrafficRes[1]
                    }
                }
                if(clients) {
                    item["clients"] = venueClientsRes[item?.venueId] || [];
                }
                if(getCloudConnectivity) {
                    item["connectivity"] = {};
                    item["connectivity"]["data"] = venueCloudConnectivityRes[item?.venueId] || [];
                    let overallConnected = 0
                    let length = item["connectivity"]["data"].length
                    for(let i=0; i<length; i++) {
                        overallConnected += item["connectivity"]["data"][i]["percentageConnected"]
                    }
                    item["connectivity"]["percentageOverallConnected"] = length > 0 ? Math.round(overallConnected / length) : 0;
                }
                if(getTasks) {
                    for (let i = 0; i < venueTasksRes?.length; i++) {
                        if (venueTasksRes[i]?.venueId == item?.venueId) {
                            item['pendingTasks'] = venueTasksRes[i]?.pendingTasks;
                            item['totalTasks'] = venueTasksRes[i]?.totalTasks;
                        }
                    }
                }
                if(ticket && venueTicketRes){
                    for (let i = 0; i < venueTicketRes?.length; i++) {
                        if (venueTicketRes[i]?.venueId == item?.venueId) {
                            item['ticketCount'] = venueTicketRes[i]?.tickets;
                        }
                    }
                }
                if((proposedAmt || proposedSubscription) && venueBillingRes) {
                    for (let i = 0; i < venueBillingRes?.length; i++) {
                        if (venueBillingRes[i]?.venueId == item?.venueId) {
                            if(proposedAmt) item['proposedAmt'] = venueBillingRes[i]?.proposed;
                            if(proposedSubscription) item['proposedSubscription'] = venueBillingRes[i]?.proposedSubscription;
                        }
                    }
                }
                if(getOnlineVenueCount && venueOnlineVenueRes) {
                    for (let i = 0; i < venueOnlineVenueRes?.length; i++) {
                        if (venueOnlineVenueRes[i]?.venueId == item?.venueId) {
                            item['onlineVenue'] = venueOnlineVenueRes[i]?.onlineVenue;
                        }
                    }
                }
                if((getOptCount || getZone) && venueOptCountZoneRes) {
                    for (let i = 0; i < venueOptCountZoneRes?.length; i++) {
                        if (venueOptCountZoneRes[i]?.venueId == item?.venueId) {
                            if(getZone)    item['zone'] = venueOptCountZoneRes[i]?.zone
                            if(getOptCount) {
                                item['optAlarmCount'] = venueOptCountZoneRes[i]?.optAlarmCount
                                item['optTicketCount'] = venueOptCountZoneRes[i]?.optTicketCount;
                                item['optScheduleCount'] = venueOptCountZoneRes[i]?.optScheduleCount;
                            }
                        }
                    }
                }
                if(getRebootTrend && venueRebootTrendRes) {
                    item["rebootTrend"] = venueRebootTrendRes[item?.venueId] || [];
                }
                if(getClientsCount) {
                    item['clientsCount'] = venueClientsCountRes[item?.venueId] || 0;
                }
            }
            else { // Organization
                if(traffic) {
                    const _orgTrafficRes = orgTrafficRes[item?.orgId];
                    if (_orgTrafficRes && _orgTrafficRes?.length == 2) {
                        item['uplink'] = _orgTrafficRes[0]
                        item['downlink'] = _orgTrafficRes[1]
                    }
                }
                if(clients) {
                    item["clients"] = orgClientsRes[item?.orgId] || [];
                }
                if(getCloudConnectivity) {
                    item["connectivity"] = {};
                    item["connectivity"]["data"] = orgCloudConnectivityRes[item?.orgId] || [];
                    let overallConnected = 0
                    let length = item["connectivity"]["data"].length
                    for(let i=0; i<length; i++) {
                        overallConnected += item["connectivity"]["data"][i]["percentageConnected"]
                    }
                    item["connectivity"]["percentageOverallConnected"] = length > 0 ? Math.round(overallConnected / length) : 0;
                }
                if(getTasks) {
                    for (let i = 0; i < orgTasksRes?.length; i++) {
                        if (orgTasksRes[i]?.orgId == item?.orgId) {
                            item['pendingTasks'] = orgTasksRes[i]?.pendingTasks;
                            item['totalTasks'] = orgTasksRes[i]?.totalTasks;
                        }
                    }
                }
                 if(ticket && orgTicketRes){
                    for (let i = 0; i < orgTicketRes?.length; i++) {
                        if (orgTicketRes[i]?.orgId == item?.orgId) {
                            item['ticketCount'] = orgTicketRes[i]?.tickets;
                        }
                    }
                }
                if((proposedAmt || proposedSubscription) && orgBillingRes) {
                    for (let i = 0; i < orgBillingRes?.length; i++) {
                        if (orgBillingRes[i]?.orgId == item?.orgId) {
                            if(proposedAmt) item['proposedAmt'] = orgBillingRes[i]?.proposedAmount;
                            if(proposedSubscription) item['proposedSubscription'] = orgBillingRes[i]?.proposedSubscription;
                        }
                    }
                }
                if(getOnlineVenueCount && orgOnlineVenueRes) {
                    for (let i = 0; i < orgOnlineVenueRes?.length; i++) {
                        if (orgOnlineVenueRes[i]?.orgId == item?.orgId) {
                            item['onlineVenue'] = orgOnlineVenueRes[i]?.onlineVenue;
                        }
                    }
                }
                if((getOptCount || getZone) && orgOptCountZoneRes) {
                    for (let i = 0; i < orgOptCountZoneRes?.length; i++) {
                        if (orgOptCountZoneRes[i]?.orgId == item?.orgId) {
                            if(getZone)    item['zone'] = orgOptCountZoneRes[i]?.zone
                            if(getOptCount) {
                                item['optAlarmCount'] = orgOptCountZoneRes[i]?.optAlarmCount
                                item['optTicketCount'] = orgOptCountZoneRes[i]?.optTicketCount;
                                item['optScheduleCount'] = orgOptCountZoneRes[i]?.optScheduleCount;
                            }
                        }
                    }
                }
                if(getClientsCount) {
                    item['clientsCount'] = orgClientsCountRes[item?.orgId] || 0;
                }
            }
        })
        return data
    }


    getCurrentOrgData = async(params:any) => {
        let {orgId, columns, orgColumnsSet, orgColumnsSetDesc, orgJoinClauseSet, orgCTESetDesc, getAlarms, traffic, clients, ticket, proposedAmt, proposedSubscription, getOptCount, getZone, timezoneOffset, getCloudConnectivity, startDate, endDate, getUptime, getTasks, getRebootTrend, viewType} = params

        let getOnlineVenueCount = false
        let orgCTESet: Set<string> = new Set([])
        orgCTESetDesc = orgCTESetDesc ?? new Map([])
        orgColumnsSetDesc = orgColumnsSetDesc ?? this.orgFieldSelector.orgColumnsSetDesc
        if(columns?.includes('traffic')) traffic = true
        if(columns?.includes('clients')) clients = true
        if(columns?.includes('proposedamt')) proposedAmt = true
        if(columns?.includes('proposedsubscription')) proposedSubscription = true
        if(columns?.includes('operations')) getOptCount = true
        if(columns?.includes('orgaddress')) orgColumnsSet.add('orgAddress')
        if(columns?.includes('country')) orgColumnsSet.add('country')
        if(columns?.includes('infrastructure')) {
            orgColumnsSet.add(`onlineInfras`)
            orgColumnsSet.add(`totalInfras`)
        }
        if(columns?.includes('venue')) {
            orgColumnsSet.add(`totalVenue`)
            getOnlineVenueCount = true
        }
        if(columns?.includes('deploymentsites')) {
            orgColumnsSet.add(`deploymentSites`)
        }
        if(columns?.includes('designsites')) {
            orgColumnsSet.add(`designSites`)
        }
        if(columns?.includes('livesites')) {
            orgColumnsSet.add(`liveSites`)
        }
        if(columns?.includes('state')) {
            orgColumnsSet.add(`orgState`)
        }
        if(columns?.includes('connectivity')) {
            getCloudConnectivity = true
        }
        if(columns?.includes('uptime')) {
            orgColumnsSet.add(`uptimeReported`)
            orgColumnsSet.add(`realInfras`)
        }
        if(columns?.includes('tasks')) {
            getTasks = true
        }
        if(columns?.includes('reboottrend')) {
            getRebootTrend = true
        }
        var getClientsCount = false;
        if(columns?.includes('clientscount')) {
            getClientsCount = true;
        }

        let traverseVenues=false
        orgColumnsSet.add('highlighted')

        // Handle CTE
        orgCTESet.add(`
            org_list as (
                select unnest(array_append(children, ${orgId})) as org_id from "Organization" where org_id = ${orgId} and is_active = true
            ),
            org_scope AS (
                SELECT
                    ol.org_id AS root_org_id,
                    ol.org_id AS target_org_id
                FROM org_list ol
                JOIN "Organization" o
                ON o.org_id = ol.org_id
                WHERE o.is_active = true
                AND o.org_type_id <> 4

                UNION ALL

                SELECT
                    s.root_org_id,
                    c.org_id AS target_org_id
                FROM org_scope s
                JOIN "Organization" c
                ON c.parent_org_id = s.target_org_id
                AND c.is_active = true
                AND c.org_type_id <> 4
            )
        `)

        if(viewType == 'Network' || columns?.includes('infrastructure')) {
            orgCTESet.add('infra_base')
            orgCTESet.add('infra_org_agg')
        }
        if(columns?.includes('venue') || columns?.includes('deploymentsites') || columns?.includes('livesites') || columns?.includes('designsites')) {
            orgCTESet.add('venue_org_agg')
        }

        if(columns?.includes('venue')) {
            orgCTESet.add(`
                venue_infra_counts as (select venue.venue_id, venue.org_id,
                count(distinct infra_item_id)::integer as _totalinfras,
                  count(distinct infra_item_id) filter(where real_infra = true) as _totalrealinfras,
                count(distinct infra_item_id) filter(where status = 'connected' and enabled = true) as _onlineinfras
                from "Venue" venue
                       left join (select * from "Infrastructure" where is_active = true) infras
                          on(venue.venue_id = infras.venue_id or infras.venue_id  = any(venue.children))
                       where venue.is_active = true
                group by venue.venue_id, venue.org_id
               )
            `)
        }
        if(getAlarms) {
            orgCTESet.add(`
               alert as (
                select id, org_id, venue_id, affected_venues, alert_impact, alert_type from alerts where alert_status = 'open'
            )
            `)
        }

        let orgCTE = orgCTESet.size > 0 ? `with recursive ${(await this.buildOrgFields(orgCTESet, orgCTESetDesc)).join(',\n')} ` : ''

        let query =
        `
        ${orgCTE}
        select ${(await this.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')}
        from "Organization" org ${Array.from(orgJoinClauseSet).join('\n')}
        where org.org_id = ${orgId} and org.is_active = true and org.org_type_id != 4
        `

        let result = await this.dataSource.execute(query)


        let [orgTrafficRes, orgClientsRes, orgTicketRes, orgBillingRes, orgOptCountZoneRes, orgCloudConnectivityRes, orgTasksRes, orgOnlineVenueRes, orgClientsCountRes]: any = await Promise.all([
            traffic ? this.graphService.getTrafficForOrgs([orgId], new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
            clients ? this.graphService.getClientsForOrgs([orgId], new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
            ticket ? this.apiClient.interMicroServiceCall({method:'GET', url:`${process.env.TICKET_URL}/ticket/orglist/count?orgIds=${orgId}`}) : Promise.resolve({ data: null, error: null }),
            (proposedAmt || proposedSubscription) ? this.apiClient.interMicroServiceCall({method:'GET', url:`${process.env.BILLING_URL}/orglist/proposal/count?orgIds=${orgId}`}) : Promise.resolve({ data: null, error: null }),
            (getOptCount || getZone) ? await this.getOptCount([orgId], 'org', {getOptCount, getZone}) : Promise.resolve({}),
            getCloudConnectivity ? await this.graphService.getCloudConnectivityForOrgs([orgId], startDate, endDate, timezoneOffset) : Promise.resolve({}),
            getTasks ? await this.getTasksCount([orgId],'org') : Promise.resolve({}),
            getOnlineVenueCount ? await this.getOnlineVenueCount([orgId], 'org') : Promise.resolve({}),
            getClientsCount ? this.graphService.getClientsCountForOrgs([orgId]) : Promise.resolve({})
        ]);

        result = result.map((it: any) => {
                return Util._objectWithProperties(it, this.extractKeys(Array.from(orgColumnsSet.keys()), false))  
        })

        result = await this.fetchOrgData(result, {traffic, clients, ticket, proposedAmt, proposedSubscription, traverseVenues, getOnlineVenueCount, getOptCount, getZone, getCloudConnectivity, getTasks, getRebootTrend, getClientsCount}, null, null, orgTrafficRes, orgClientsRes, orgTicketRes?.data, null, orgBillingRes?.data, null, null, orgOnlineVenueRes, null, orgOptCountZoneRes, null, orgCloudConnectivityRes, null, orgTasksRes, null, null, orgClientsCountRes, null)
        return result
    }

    getCurrentOrgDataAlarmDashboard = async(params:any) => {
        let {orgId, columns, orgColumnsSet, orgColumnsSetDesc, orgJoinClauseSet, orgCTESetDesc, getAlarms, traffic, clients, ticket, proposedAmt, proposedSubscription, getOptCount, getZone, timezoneOffset, getCloudConnectivity, startDate, endDate, getUptime, getTasks, getRebootTrend, viewType} = params       

        let getOnlineVenueCount = false
        let orgCTESet: Set<string> = new Set([])
        orgCTESetDesc = orgCTESetDesc ?? new Map([])
        orgColumnsSetDesc = orgColumnsSetDesc ?? this.orgFieldSelector.orgAlarmColumnsSetDesc

        if(columns?.includes('traffic')) traffic = true
        if(columns?.includes('clients')) clients = true
        if(columns?.includes('proposedamt')) proposedAmt = true
        if(columns?.includes('proposedsubscription')) proposedSubscription = true
        if(columns?.includes('operations')) getOptCount = true
        if(columns?.includes('orgaddress')) orgColumnsSet.add('orgAddress')
        if(columns?.includes('country')) orgColumnsSet.add('country')
        if(columns?.includes('infrastructure')) {
            orgColumnsSet.add(`onlineInfras`)
            orgColumnsSet.add(`totalInfras`)
        }
        if(columns?.includes('venue')) {
            orgColumnsSet.add(`totalVenue`)
            getOnlineVenueCount = true
        }
        if(columns?.includes('deploymentsites')) {
            orgColumnsSet.add(`deploymentSites`)
        }
        if(columns?.includes('designsites')) {
            orgColumnsSet.add(`designSites`)
        }
        if(columns?.includes('livesites')) {
            orgColumnsSet.add(`liveSites`)
        }
        if(columns?.includes('state')) {
            orgColumnsSet.add(`orgState`)
        }
        if(columns?.includes('connectivity')) {
            getCloudConnectivity = true
        }
        if(columns?.includes('uptime')) {
            orgColumnsSet.add(`uptimeReported`)
            orgColumnsSet.add(`realInfras`)
        }
        if(columns?.includes('tasks')) {
            getTasks = true
        }
        var getClientsCount = false;
        if(columns?.includes('clientscount')) {
            getClientsCount = true;
        }

        let traverseVenues=false
        orgColumnsSet.add('highlighted')

        // Handle CTE
        orgCTESet.add(`
            org_list as (
                select unnest(array_append(children, ${orgId})) as org_id from "Organization" where org_id = ${orgId} and is_active = true
            ),
            org_scope AS (
                SELECT
                    ol.org_id AS root_org_id,
                    ol.org_id AS target_org_id
                FROM org_list ol
                JOIN "Organization" o
                ON o.org_id = ol.org_id
                WHERE o.is_active = true
                AND o.org_type_id <> 4

                UNION ALL

                SELECT
                    s.root_org_id,
                    c.org_id AS target_org_id
                FROM org_scope s
                JOIN "Organization" c
                ON c.parent_org_id = s.target_org_id
                AND c.is_active = true
                AND c.org_type_id <> 4
            )
        `)

        if(viewType == 'Network' || columns?.includes('alarms')) orgCTESet.add('alert_org_agg')
        if(viewType == 'Network' || columns?.includes('infrastructure')) {
            orgCTESet.add('infra_base')
            orgCTESet.add('infra_org_agg')
        }
        if(columns?.includes('venue')) {
            orgCTESet.add(`
                venue_infra_counts as (select venue.venue_id, venue.org_id,
                count(distinct infra_item_id)::integer as _totalinfras,
                  count(distinct infra_item_id) filter(where real_infra = true) as _totalrealinfras,
                count(distinct infra_item_id) filter(where status = 'connected' and enabled = true) as _onlineinfras
                from "Venue" venue
                       left join (select * from "Infrastructure" where is_active = true) infras
                          on(venue.venue_id = infras.venue_id or infras.venue_id  = any(venue.children))
                       where venue.is_active = true
                group by venue.venue_id, venue.org_id
               )
            `)
        }
        if(getAlarms) {
            orgCTESet.add(`
               alert as ( 
                select id, org_id, venue_id, affected_venues, alert_impact, alert_type from alerts where alert_status = 'open'
            )     
            `)
        }   

        let orgCTE = orgCTESet.size > 0 ? `with recursive ${(await this.buildOrgFields(orgCTESet, orgCTESetDesc)).join(',\n')} ` : ''

        let query = 
        `
        ${orgCTE} 
        select ${(await this.buildOrgFields(orgColumnsSet, orgColumnsSetDesc)).join(',\n')}
        from "Organization" org ${Array.from(orgJoinClauseSet).join('\n')}
        where org.org_id = ${orgId} and org.is_active = true and org.org_type_id != 4
        `

        let result = await this.dataSource.execute(query)


        let [orgTrafficRes, orgClientsRes, orgTicketRes, orgBillingRes, orgOptCountZoneRes, orgCloudConnectivityRes, orgTasksRes, orgOnlineVenueRes, orgClientsCountRes]: any = await Promise.all([
            traffic ? this.graphService.getTrafficForOrgs([orgId], new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
            clients ? this.graphService.getClientsForOrgs([orgId], new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
            ticket ? this.apiClient.interMicroServiceCall({method:'GET', url:`${process.env.TICKET_URL}/ticket/orglist/count?orgIds=${orgId}`}) : Promise.resolve({ data: null, error: null }),
            (proposedAmt || proposedSubscription) ? this.apiClient.interMicroServiceCall({method:'GET', url:`${process.env.BILLING_URL}/orglist/proposal/count?orgIds=${orgId}`}) : Promise.resolve({ data: null, error: null }),
            (getOptCount || getZone) ? await this.getOptCount([orgId], 'org', {getOptCount, getZone}) : Promise.resolve({}),
            getCloudConnectivity ? await this.graphService.getCloudConnectivityForOrgs([orgId], startDate, endDate, timezoneOffset) : Promise.resolve({}),
            getTasks ? await this.getTasksCount([orgId],'org') : Promise.resolve({}),
            getOnlineVenueCount ? await this.getOnlineVenueCount([orgId], 'org') : Promise.resolve({}),
            getClientsCount ? this.graphService.getClientsCountForOrgs([orgId]) : Promise.resolve({})
        ]);

        result = result.map((it: any) => {
                return Util._objectWithProperties(it, this.extractKeys(Array.from(orgColumnsSet.keys()), false))  
        })

        result = await this.fetchOrgData(result, {traffic, clients, ticket, proposedAmt, proposedSubscription, traverseVenues, getOnlineVenueCount, getOptCount, getZone, getCloudConnectivity, getTasks, getRebootTrend, getClientsCount}, null, null, orgTrafficRes, orgClientsRes, orgTicketRes?.data, null, orgBillingRes?.data, null, null, orgOnlineVenueRes, null, orgOptCountZoneRes, null, orgCloudConnectivityRes, null, orgTasksRes, null, null, orgClientsCountRes, null)
        return result
    }
}