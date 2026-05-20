import { injectable, BindingScope, inject } from "@loopback/core";
import { DbDataSource } from "../../../datasources";
import { BaseLogger } from "../../../logging";
import { InfraFieldSelector, VenueFieldSelector } from "../..";
import { GraphService } from "../../graph.service";
import { APIClient, APIClientBindings } from "../../../components";
import { CacheBindings, InfraFirmwareCache } from "../../../components";

@injectable({ scope: BindingScope.SINGLETON })
export class InfraAssociationGrid extends BaseLogger {
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject("services.graph-service") private graphService: GraphService,
        @inject("services.infra-field-selector") private infraFieldSelector: InfraFieldSelector,
        @inject("services.venue-field-selector") private venueFieldSelector: VenueFieldSelector,
        @inject(CacheBindings.INFRA_FIRMWARE_CACHE) private infraFirmwareCache: InfraFirmwareCache,

    ) {
        super({ identifier: 'infra-association-grid' })
    }


    async getInfras(params: any) {
        try {
            let { orgId, offset,
                limit, viewType, timezoneOffset,
                columns, filter, order, infraIds,
                infraType, operations, macAddress,
                orderBy, search, firmwareVersion, firmwareStatus, firmwareVersionType,
                infraCategory, status, tasks,
                allowedVenues, identityLevel, venueCategory } = params;
            if (columns.includes('Venue')) {
                columns.splice(columns.indexOf('Venue'), 1);
            }
            if (columns.includes('Organization-Venue')) {
                columns.splice(columns.indexOf('Organization-Venue'), 1);
            }
            orderBy = columns.includes(orderBy) ? orderBy : 'Name';
            const orglist = [orgId]

            const viewVenueFields: Set<string> = new Set([...this.venueFieldSelector.VenueDefaultFields]);

            const viewVenueFieldsDesc: object = {
                ...this.venueFieldSelector.VenueViewFieldsDesc,
                'highlighted': `false as highlighted`
            }
            const selectVenueFields: Set<string> = new Set([...viewVenueFields]);
            const selectVenueFieldsDesc: object = this.venueFieldSelector.VenueSelectFieldsDesc;

            const viewVenueFilter: Set<string> = new Set();


            let viewVenueInfraJoin: string = '';
            let viewVenueOptJoin: string = '';
            let groupBySelectedInfra: boolean = false;

            const viewInfraJoinList: string[] = [];

            const viewInfraFields: Set<string> = new Set(this.infraFieldSelector.InfraEssentialFields);
            const viewInfraFieldsDesc: object = this.infraFieldSelector.InfraAggregationMap;
            const viewInfraHavingFilter: Set<string> = new Set();


            const selectInfraFields: Set<string> = new Set([...viewInfraFields]);
            const selectInfraFieldsDesc: object = this.infraFieldSelector.InfraColumnAliasMap;
            const viewInfraFilter: Set<string> = new Set<string>();

            const buildCaptionForNetandDeploy = (hideCaption: boolean = false) => {
                viewVenueInfraJoin = `left join infra_cte on
                (infra_cte.venue_id = venues.venue_id or infra_cte.venue_id = any(venues.children))`;

                ['onlineinfras', 'totalinfras', 'offlineap', 'offlineswitch', 'ap_count', 'switch_count']
                    .forEach(viewVenueFields.add, viewVenueFields);

                if (hideCaption) {
                    viewVenueFields.delete('offlineap')
                    viewVenueFields.delete('offlineswitch')
                }
            }
            const buildOptForNet = () => {
                viewVenueOptJoin = `left join alert on
                (alert.venue_id = venues.venue_id or alert.venue_id = any(venues.children) or venues.venue_id = any(alert.affected_venues) or ((venues.children) && (alert.affected_venues)))`;

                ['ticket', 'alarm', 'notification', 'zone']
                    .forEach(viewVenueFields.add, viewVenueFields);

            }
            const buildTask = () => {
                viewVenueInfraJoin = `left join infra_cte on
                (infra_cte.venue_id = venues.venue_id or infra_cte.venue_id = any(venues.children))`;

                ['installed', 'photos', 'initialized', 'validated']
                    .forEach(viewInfraFields.add, viewInfraFields);

                ['pendingtasks', 'totaltasks']
                    .forEach(viewVenueFields.add, viewVenueFields);

            }

            const _ = (() => {
                switch (viewType) {
                    case 'Network':
                        buildCaptionForNetandDeploy();
                        buildOptForNet();
                        break;
                    case 'Deployment':
                        buildCaptionForNetandDeploy(true);
                        buildOptForNet();
                        buildTask();
                        break;
                    case 'Business':
                        buildCaptionForNetandDeploy(true);
                    default:
                }
            })();

            columns.reduce((acc: string[], column: string) => {
                const columnMapping = this.infraFieldSelector.InfraAttrColumnMap[column];
                if (column == 'Operations') {
                    columnMapping.forEach(selectInfraFields.add, selectInfraFields);
                    return acc;
                }
                return acc.concat(columnMapping);
            }, []).forEach(viewInfraFields.add, viewInfraFields);


            const orderVenueQuery: string = `lower(name) ${order}`
            // if (orderBy == 'UpTime') {
            //     if (order == 'ASC') order = 'DESC'; else if (order == 'DESC') order = 'ASC';
            // }
            let orderInfraQuery = this.infraFieldSelector.InfraSortColumnMap[orderBy]
                .map((field: string, index: number) => {
                    if (orderBy != 'UpTime') {
                        return `${field} ${order}`
                    }
                    if (index == 0) {
                        return `${field} asc`
                    } else if (index == 1) {
                        return `${field} ${order} nulls last`
                    }
                    return `${field} ${order.toLowerCase() == 'asc' ? 'desc' : 'asc'}`
                }
                ).join(', ');

            var offsetLimitQuery = `offset ${offset} limit ${limit}`

            const quickFilter = this.infraFieldSelector.infraQuickFilter(filter)
            if (filter == 'Issues') {
                viewInfraHavingFilter.add(quickFilter)
            } else {
                viewInfraFilter.add(quickFilter)
            }
            if (allowedVenues?.length > 0) {
                viewInfraFilter.add(`infras.venue_id in (${allowedVenues.join(',')})`)
                viewVenueFilter.add(`venues.venue_id in (${allowedVenues.join(',')})`)
            }
            if (venueCategory) {
                if (venueCategory == 'legacy') {
                    viewVenueFilter.add(`venues.vstack = false`);
                } else if (venueCategory == 'vstack') {
                    viewVenueFilter.add(`venues.vstack = true`);
                }
            }
            const optFilter = this.infraFieldSelector.infraOperationFilter(operations)
            if (optFilter) {
                viewInfraHavingFilter.add(optFilter)
            }
            if (columns.includes('Operations') || filter == 'Issues' || optFilter) {
                groupBySelectedInfra = true;
                viewInfraJoinList.push(`left join (select id, alert_type, infra_id, alert_impact, affected_infras from alert) alert on (infra_item_id = ANY(alert.affected_infras) or infra_item_id = alert.infra_id)`)
            }
            const requiredVersion = await this.infraFieldSelector.firmwareFilter('infra_item_id', firmwareVersion, `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${orgId}/infras?orgs=${orglist?.join(',')}`, firmwareVersionType, firmwareStatus)
            if (!requiredVersion)
                return [];
            if (requiredVersion != 'ignore') {
                offsetLimitQuery = '';
                viewInfraFilter.add(requiredVersion);
            }
            const infraSchedule = await this.infraFieldSelector.infraScheduleFilter(search, orgId)
            if (!infraSchedule)
                return [];
            if (infraSchedule != 'ignore') {
                if (offset > 0)
                    return [];
                offsetLimitQuery = '';
                search = '';
                viewInfraFilter.add(infraSchedule);
            }

            [
                this.infraFieldSelector.infraCategoryFilter(infraCategory),
                this.infraFieldSelector.infraIdsFilter(infraIds),
                this.infraFieldSelector.statusFilter(status),
                this.infraFieldSelector.infraTypeFilter(infraType),
                this.infraFieldSelector.taskFilter(tasks),
                this.infraFieldSelector.macAddressFilter(macAddress),
                this.infraFieldSelector.infraSearchFilter(search, columns),
            ].forEach(viewInfraFilter.add, viewInfraFilter);

            let highlightVenue: string = ''
            let disableVenue: string = ''
            if (search) {

                highlightVenue = `, true as highlighted`
                disableVenue = `, false as highlighted`
                if (filter == 'All')
                    viewVenueFilter.add(`name ilike '%${search}%'`);
            }
            viewInfraFilter.delete('');
            viewInfraHavingFilter.delete('');

            if (filter != 'All' || viewInfraFilter.size > 1) {
                selectInfraFields.add('highlighted');
                if (venueCategory) {
                    if (venueCategory == 'legacy') {
                        viewInfraJoinList.push(`join venue_cte on (infras.venue_id = venue_cte.venue_id and venue_cte.vstack = false)`)
                    } else if (venueCategory == 'vstack') {
                        viewInfraJoinList.push(`join venue_cte on (infras.venue_id = venue_cte.venue_id and venue_cte.vstack = true)`)
                    }
                }

            }

            const orgCTE: string = `org_list as (select ${orgId} as org_id)`;

            const venueCTE: string = `venue_cte as (select venues.* from "Venue" venues 
                                            join org_list on (org_list.org_id = venues.org_id and venues.is_active = true)
                                        )`
            const infraCTE: string = `infra_cte as ( select * from "Infrastructure" where is_active = true and org_id in(${orglist.join(',')}))`

            const optCTE: string = (() => {
                if (groupBySelectedInfra || viewVenueOptJoin)
                    return `alert as ( 
                        select id, venue_id, affected_venues, infra_id, affected_infras, alert_type,alert_impact from alerts where alert_status = 'open'
                    )`
                return ''
            })()


            var offsetLimitQuery = `offset ${offset} limit ${limit}`
            const cteList = [orgCTE, venueCTE, infraCTE, optCTE]
            const joinList = [viewVenueInfraJoin, viewVenueOptJoin].filter((it: string) => it)


            viewVenueFields.forEach(selectVenueFields.add, selectVenueFields);
            const viewVenueFieldsArr: string[] = this.infraFieldSelector.buildFields(selectVenueFields, viewVenueFieldsDesc)
            if (disableVenue) {
                selectVenueFields.add('highlighted')
            }
            const selectVenueFieldsArr: string[] = this.infraFieldSelector.buildFields(selectVenueFields, selectVenueFieldsDesc)

            const groupByVenueFields = this.venueFieldSelector.buildFields(new Set(this.venueFieldSelector.VenueDefaultFields), viewVenueFieldsDesc).join(', ')

            viewInfraFields.forEach(selectInfraFields.add, selectInfraFields);

            const viewInfraFieldsArr: string[] = this.infraFieldSelector.buildFields(selectInfraFields, viewInfraFieldsDesc)
            const selectInfraFieldsArr: string[] = this.infraFieldSelector.buildFields(selectInfraFields, selectInfraFieldsDesc)

            const resultFields: { venueFields: string[], infraFields: string[] } = this.infraFieldSelector.buildSelector({ venueFields: selectVenueFields, infraFields: selectInfraFields, venueFieldsDesc: selectVenueFieldsDesc, infraFieldsDesc: selectInfraFieldsDesc })

            if (!(filter != 'All' || (viewInfraFilter.size > 1))) {
                viewVenueFilter.add('venue_type = 1')
                viewInfraFilter.add('infra_item_id = -1')
            }

            const infraResultCTE: string = `
                infra_result as (select ${viewInfraFieldsArr.join(', ')} from infra_cte infras
                    ${viewInfraJoinList.join(' \n')}
                    ${viewInfraFilter.size ? `where ${Array.from(viewInfraFilter).join(' and ')}` : ''} 
                    ${groupBySelectedInfra ? `group by ${this.infraFieldSelector.buildFields(viewInfraFields, viewInfraFieldsDesc).join(', ')}` : ''}
                    ${viewInfraHavingFilter.size ? `having ${Array.from(viewInfraHavingFilter).join(' and ')}` : ''}
                    order by ${orderInfraQuery} nulls last)
                `
            const venueResultCTE: string = (() => {
                if (viewVenueFilter.size == 0)
                    return ''
                return `
                        venue_result as (
                            select ${viewVenueFieldsArr.join(',\n')} ${highlightVenue}
                            from venue_cte venues
                            ${joinList.join('\n')}
                            ${viewVenueFilter.size ? `where ${Array.from(viewVenueFilter).join(' and ')}` : ''}
                            group by ${groupByVenueFields}
                        )`

            })()
            const combinedResultCTE: string = (() => {
                if (viewVenueFilter.size == 0)
                    return `
                        combine_result as (
                            select ${viewVenueFieldsArr.join(',\n')} ${disableVenue}
                            from venue_cte venues
                            join (select distinct venue_id from infra_result) as infrare on infrare.venue_id = venues.venue_id
                            ${joinList.join('\n')}
                            group by ${groupByVenueFields}
                        )`
                return `
                        combine_result as (
                            select ${viewVenueFieldsArr.join(',\n')} ${disableVenue}
                            from venue_cte venues
                            join (select distinct venue_id from infra_result) as infrare on infrare.venue_id = venues.venue_id
                            ${joinList.join('\n')}
                            where venues.venue_id not in(select venue_id from venue_result)
                            group by ${groupByVenueFields}
                            union all
                            select venue_result.*
                            from venue_result
                        )`
            })();
            cteList.push(infraResultCTE)
            cteList.push(venueResultCTE)
            cteList.push(combinedResultCTE)

            const mainQuery = `with
                ${cteList.filter((it: string) => it).join(', \n')},
                required_venue as (
                    select parent_list.venue_id
                    from (
                    select distinct _venue_id as venue_id from combine_result, unnest(parent_path)  _venue_id
                    ) as parent_list
                    left join combine_result
                    on(parent_list.venue_id = combine_result.venue_id)
                    where combine_result.venue_id is null
                ),
                prefix_venue_list as (
                    select ${viewVenueFieldsArr} ${disableVenue}
                    from venue_cte venues
                    ${joinList.join('\n')}
                    where venues.venue_id in(select venue_id from required_venue) and venues.is_active = true
                    group by ${groupByVenueFields}
                ),
                combined_list_without_sort as (
                    select combine_result.*
                    from combine_result
                    union all
                    select prefix_venue_list.*
                    from prefix_venue_list
                ),
                combined_list as (
                    select *,coalesce(array_length(parent_path, 1),0) as len
                    from combined_list_without_sort
                    order by len asc, ${orderVenueQuery}
                ),
                site_list as (
                                select venue_id from combined_list where len = 0
                                ${offsetLimitQuery}
                ),
                venue_list as (
                    select
                    combined_list.venue_id,
                    ${Array.from(viewVenueFields).filter((it: string) => it != 'venue_id').join(',\n')} ${disableVenue ? ',highlighted' : ''}
                    from combined_list
                    join site_list
                    on (combined_list.venue_id = site_list.venue_id or site_list.venue_id = combined_list.parent_path[1])
                )
                select ${resultFields.infraFields.join(', ')} from infra_result where venue_id in (select venue_id from venue_list)
                    union all
                select ${resultFields.venueFields.join(', ')} from venue_list
                `


           // console.log(mainQuery);
            const res = await this.dataSource.execute(mainQuery);
            var result = res;
            if (result?.length > 0) {
                result = result.map((it: any) => {
                    if (it.infraItemId) {
                        return Util._objectWithProperties(it, this.infraFieldSelector.transformKeysArr(selectInfraFieldsArr, false))
                    } else if (it.venueId) {
                        return Util._objectWithProperties(it, this.infraFieldSelector.transformKeysArr(selectVenueFieldsArr, false))
                    }
                })

                var ticket = false, firmware = false, infraFirmware = false, cost = false, quoted = false, proposals = false, traffic = false, clients = false, connectivity = false, temperature = false, statistics = false;
                var venueIds = [] as any;
                var infraArray = [] as any;
                var infraItems = [] as any;
                var nonShellInfraArray = [] as any;
                let startDate = '';
                let endDate = '';

                for (let i = 0; i < result?.length; i++) {
                    if (result[i]['infraItemId'] != null) {
                        const infraItemId = result[i]['infraItemId'];
                        if(result[i]['status'] != 'shell'){
                            nonShellInfraArray.push(infraItemId);
                        }
                        infraArray.push(infraItemId);
                        infraItems.push(Util._objectWithProperties(result[i], ['macAddress', 'status', 'venueId', 'infraItemId']))
                    }
                }
                for (let i = 0; i < result?.length; i++) {
                    if (!result[i]['infraItemId'] && result[i]['venueId']) {
                        venueIds.push(result[i]['venueId']);
                        if (infraCategory == 'AP') {
                            result[i]['leafNode'] = result[i]['apCount'] > 0 ? false : result[i]['leafNode'];
                        } else if (infraCategory == 'SWITCH') {
                            result[i]['leafNode'] = result[i]['switchCount'] > 0 ? false : result[i]['leafNode'];
                        } else {
                            result[i]['leafNode'] = result[i]['totalInfras'] > 0 ? false : result[i]['leafNode'];
                        }

                    }
                }
                if (columns?.includes('Firmware')) {
                    if (infraArray?.length > 0) {
                        infraFirmware = true;
                    }
                }
                if (identityLevel < 3 && viewType == 'Network') {
                    if (venueIds?.length > 0) {
                        ticket = true;
                    }
                }
                if (columns?.includes('Traffic')) {
                    traffic = true;
                }
                if (columns?.includes('Clients')) {
                    clients = true;
                }
                if (columns?.includes('Connectivity')) {
                    connectivity = true;

                    let result = Util.getDatesWithDaysGap(parseInt(timezoneOffset), 7)
                    startDate = result.startDate
                    endDate = result.endDate
                }
                if (columns?.includes('Temperature')) {
                    temperature = true;
                }
                if (columns?.includes('Statistics')) {
                    statistics = true;
                }
                let [ticketRes, trafficResInfra, clientResInfra, firmwareInfraRes, connectivityRes, temperatureRes, statisticsRes]: any = await Promise.all([
                    ticket ? this.apiClient.interMicroServiceCall({ method: 'GET', url: `${process.env.SUPPORT_URL}/ticket/venuelist/count?venueIds=${venueIds.join(',')}` }) : Promise.resolve({ data: null, error: null }),
                    traffic ? this.graphService.getTrafficForInfras(infraItems, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                    clients ? this.graphService.getClientsForInfras(infraItems, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                    infraFirmware ? this.infraFirmwareCache.get(infraArray) : Promise.resolve({}),
                    connectivity ? this.graphService.getCloudConnectivityForInfras(infraItems, startDate, endDate, timezoneOffset) : Promise.resolve({}),
                    temperature ? this.graphService.getTemperatureForInfras(infraItems) : Promise.resolve({}),
                    statistics ? this.apiClient.interMicroServiceCall({ method: 'POST', url: `${process.env.ACCESS_URL}/infrastructure/statistics`, data: { infraIds: nonShellInfraArray, infraCategory } }) : Promise.resolve({ data: null, error: null }),
                ]);
                if (ticketRes && ticketRes?.error) {
                    this.error(`getVenues: Error in fetching ticket data: ${ticketRes?.error}`);
                    ticketRes = null;
                } else if (ticketRes && ticketRes?.data) {
                    ticketRes = ticketRes?.data;
                }
                result = this.infraFieldSelector.fetchData(result, { traffic, clients, ticket, infraFirmware, connectivity, temperature, statistics }, { ticketRes, trafficResInfra, clientResInfra, firmwareInfraRes, connectivityRes, temperatureRes, statisticsRes });
            }

            return this.infraFieldSelector.buildHierarchy(allowedVenues?.length > 0 ? this.infraFieldSelector.denyParentVenue(result, new Set(allowedVenues), orgId) : result, { includeOrgs: false });
        } catch (error: any) {
            this.error(` getVenueList: Error: `, error)
            Util.throwInternalError(error)
        }
    }
    async getInfrasForVenue(params: any) {
        let { venueId, orgId, offset,
            limit, timezoneOffset,
            columns, filter, order,
            infraType, viewType, includeCurrentVenue,
            orderBy, search, firmwareVersion, firmwareStatus, firmwareVersionType,
            infraCategory, status, tasks, parentPath,
            allowedVenues, macAddress, operations } = params;
        if (columns.includes('Venue')) {
            columns.splice(columns.indexOf('Venue'), 1);
        }
        if (columns.includes('Organization-Venue')) {
            columns.splice(columns.indexOf('Organization-Venue'), 1);
        }
        orderBy = columns.includes(orderBy) ? orderBy : 'Name';
        let buildHierarchy: boolean = false;
        let level: number = includeCurrentVenue ? (parentPath?.length || 0) : (parentPath?.length || 0) + 1;


        // For venue
        const viewVenueFields: Set<string> = new Set(this.venueFieldSelector.VenueDefaultFields);

        const viewVenueFieldsDesc: object = {
            ...this.venueFieldSelector.VenueViewFieldsDesc,
            'highlighted': `false as highlighted`
        }
        const selectVenueFields: Set<string> = new Set([...viewVenueFields]);
        const selectVenueFieldsDesc: object = this.venueFieldSelector.VenueSelectFieldsDesc;
        const viewVenueFilter: Set<string> = new Set<string>();
        const viewVenueJoinList: string[] = [
            'join venue_cte on (venue_cte.venue_id = venues.venue_id and venues.is_active = true)',
            `left join infra_cte on (venues.venue_id = infra_cte.venue_id or infra_cte.venue_id = ANY(venues.children))`
        ];

        (() => {
            ['onlineinfras', 'totalinfras', 'ap_count', 'switch_count']
                .forEach(viewVenueFields.add, viewVenueFields);

            switch (viewType) {
                case 'Network':
                    ['offlineap', 'offlineswitch', 'ticket', 'alarm', 'notification']
                        .forEach(viewVenueFields.add, viewVenueFields);
                    break;
                case 'Deployment':
                    ['pendingtasks', 'totaltasks', 'ticket', 'alarm', 'notification']
                        .forEach(viewVenueFields.add, viewVenueFields);
                    break;
                case 'Business':
                    break;
                default:
            }
        })();
        // For infra 
        const viewInfraFields: Set<string> = new Set(this.infraFieldSelector.InfraEssentialFields);
        const viewInfraFieldsDesc = this.infraFieldSelector.InfraAggregationMap;

        const viewInfraHavingFilter: Set<string> = new Set();

        const selectInfraFields: Set<string> = new Set([...viewInfraFields]);
        const selectInfraFieldsDesc = this.infraFieldSelector.InfraColumnAliasMap;

        const viewInfraFilter: Set<string> = new Set<string>();
        const viewInfraJoinList: string[] = ['join venue_cte on (venue_cte.venue_id = infras.venue_id and infras.is_active = true)'];
        let groupBySelectedInfra: boolean = false;

        columns.reduce((acc: string[], column: string) => {
            const columnMapping = this.infraFieldSelector.InfraAttrColumnMap[column];
            if (column == 'Operations') {
                columnMapping.forEach(selectInfraFields.add, selectInfraFields);
                return acc;
            }
            return acc.concat(columnMapping);
        }, []).forEach(viewInfraFields.add, viewInfraFields);


        const orderVenueQuery: string = `lower(name) ${order}`
        // if (orderBy == 'UpTime') {
        //     if (order == 'ASC') order = 'DESC'; else if (order == 'DESC') order = 'ASC';
        // }
        let orderInfraQuery = this.infraFieldSelector.InfraSortColumnMap[orderBy]
            .map((field: string, index: number) => {
                if (orderBy != 'UpTime') {
                    return `${field} ${order}`
                }
                if (index == 0) {
                    return `${field} asc`
                } else if (index == 1) {
                    return `${field} ${order} nulls last`
                }
                return `${field} ${order.toLowerCase() == 'asc' ? 'desc' : 'asc'}`
            }
            ).join(', ');
        var offsetLimitQuery = `offset ${offset} limit ${limit}`


        if (allowedVenues?.length > 0) {
            viewInfraFilter.add(`infras.venue_id in (${allowedVenues.join(',')})`)
        }

        if (columns.includes('Operations') || filter == 'Issues') {
            groupBySelectedInfra = true;
            viewInfraJoinList.push(`left join (select id, alert_type, infra_id, alert_impact,affected_infras from alert) alert on (infra_item_id = ANY(alert.affected_infras) or infra_item_id = alert.infra_id)`)
        }


        [
            this.infraFieldSelector.infraCategoryFilter(infraCategory),
        ].forEach(viewInfraFilter.add, viewInfraFilter);


        viewInfraFilter.delete('');
        viewInfraHavingFilter.delete('');
        viewInfraFilter.add(`infras.venue_id = ${venueId}`)
        viewVenueFilter.add(`venues.parent_venue_id = ${venueId}`)

        if (viewType != 'Business') {
            viewVenueJoinList.push(`left join alert 
            on (alert.venue_id = venues.venue_id or alert.venue_id = any(venues.children) or venues.venue_id = any(alert.affected_venues) or ((venues.children) && (alert.affected_venues)))`)
        }
        const infraCTE: string = `infra_cte as (select * from "Infrastructure" where is_active = true and org_id  = ${orgId})`

        const venueCTE: string = `venue_cte as (select unnest(array_append(children, ${venueId})) as venue_id from "Venue" where venue_id = ${venueId} and is_active = true)`

        const optCTE: string = (() => {
            if (groupBySelectedInfra || viewType != 'Business')
                return `alert as (select id, infra_id, affected_infras, venue_id, affected_venues, alert_type, alert_impact from alerts where alert_status = 'open')`
            return ''
        })()

        const cteList = [infraCTE, venueCTE, optCTE];
        viewInfraFields.forEach(selectInfraFields.add, selectInfraFields);
        const viewInfraFieldsArr: string[] = this.infraFieldSelector.buildFields(selectInfraFields, viewInfraFieldsDesc)
        const selectInfraFieldsArr: string[] = this.infraFieldSelector.buildFields(selectInfraFields, selectInfraFieldsDesc)

        viewVenueFields.forEach(selectVenueFields.add, selectVenueFields);
        const viewVenueFieldsArr: string[] = this.infraFieldSelector.buildFields(selectVenueFields, viewVenueFieldsDesc)
        const selectVenueFieldsArr: string[] = this.infraFieldSelector.buildFields(selectVenueFields, selectVenueFieldsDesc)

        const resultFields: { venueFields: string[], infraFields: string[] } = this.infraFieldSelector.buildSelector({ venueFields: selectVenueFields, infraFields: selectInfraFields, venueFieldsDesc: selectVenueFieldsDesc, infraFieldsDesc: selectInfraFieldsDesc })

        const infraResult: string = `
        infra_result as (select ${viewInfraFieldsArr.join(', ')} from infra_cte infras
            ${viewInfraJoinList.join(' \n')}
            ${viewInfraFilter.size ? `where ${Array.from(viewInfraFilter).join(' and ')}` : ''} 
            ${groupBySelectedInfra ? `group by ${this.infraFieldSelector.buildFields(viewInfraFields, viewInfraFieldsDesc).join(', ')}` : ''}
            ${viewInfraHavingFilter.size ? `having ${Array.from(viewInfraHavingFilter).join(' and ')}` : ''}
            order by ${orderInfraQuery} nulls last)
        `

        const venueResult: string = `
        venue_result as (select ${viewVenueFieldsArr.join(', ')},coalesce(array_length(parent_path, 1),0) as len from "Venue" venues
            ${viewVenueJoinList.join(' \n')}
            ${viewVenueFilter.size ? `where ${Array.from(viewVenueFilter).join(' or ')}` : ''} 
            group by venues.venue_id
            order by len asc, ${orderVenueQuery})
        `

        const mainQuery = `with
                ${cteList.filter((it: string) => it).join(', \n')},
                ${infraResult},
                ${venueResult}
                select ${resultFields.infraFields.join(', ')} from infra_result
                    union all
                select ${resultFields.venueFields.join(', ')} from venue_result
                ${offsetLimitQuery}
                `
        //console.log(mainQuery);

        const res = await this.dataSource.execute(mainQuery);
        var result = res;
        if (result?.length > 0) {

            var infraFirmware = false, traffic = false, clients = false, ticket = false, connectivity = false, temperature = false, statistics = false;

            var infraArray = [] as any;
            var infraItems = [] as any;
            var venueArray = [] as any;
            var nonShellInfraArray = [] as any;
            let startDate = '';
            let endDate = '';

            result = result.map((it: any) => {
                if (it.infraItemId) {
                    const infraItemId = it['infraItemId'];
                    if(it['status'] != 'shell'){
                        nonShellInfraArray.push(infraItemId);
                    }
                    infraArray.push(infraItemId);
                    infraItems.push(Util._objectWithProperties(it, ['macAddress', 'status', 'venueId', 'infraItemId']))

                    return Util._objectWithProperties(it, this.infraFieldSelector.transformKeysArr(selectInfraFieldsArr, false))
                } else if (it.venueId) {
                    venueArray.push(it['venueId']);
                    if (infraCategory == 'AP')
                        it['leafNode'] = it['apCount'] > 0 ? false : it['leafNode'];
                    else if (infraCategory == 'SWITCH')
                        it['leafNode'] = it['switchCount'] > 0 ? false : it['leafNode'];
                    else
                        it['leafNode'] = it['totalInfras'] > 0 ? false : it['leafNode'];


                    return Util._objectWithProperties(it, this.infraFieldSelector.transformKeysArr(selectVenueFieldsArr, false))
                }
            })
            if (infraArray.length) {
                if (columns?.includes('Firmware')) {
                    infraFirmware = true;
                }
                if (columns?.includes('Traffic')) {
                    traffic = true;
                }
                if (columns?.includes('Clients')) {
                    clients = true;
                }
                if (columns?.includes('Connectivity')) {
                    connectivity = true;

                    let result = Util.getDatesWithDaysGap(parseInt(timezoneOffset), 7)
                    startDate = result.startDate
                    endDate = result.endDate
                }
                if (columns?.includes('Temperature')) {
                    temperature = true;
                }
                if (columns?.includes('Statistics')) {
                    statistics = true;
                }
            }
            if (viewType == 'Network' && venueArray?.length > 0) {
                ticket = true;
            }

            let [ticketRes, trafficResInfra, clientResInfra, firmwareInfraRes, connectivityRes, temperatureRes, statisticsRes]: any = await Promise.all([
                ticket ? this.apiClient.interMicroServiceCall({ method: 'GET', url: `${process.env.SUPPORT_URL}/ticket/venuelist/count?venueIds=${venueArray.join(',')}` }) : Promise.resolve({ data: null, error: null }),
                traffic ? this.graphService.getTrafficForInfras(infraItems, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                clients ? this.graphService.getClientsForInfras(infraItems, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                infraFirmware ? this.infraFirmwareCache.get(infraArray) : Promise.resolve({}),
                connectivity ? this.graphService.getCloudConnectivityForInfras(infraItems, startDate, endDate, timezoneOffset) : Promise.resolve({}),
                temperature ? this.graphService.getTemperatureForInfras(infraItems) : Promise.resolve({}),
                statistics ? this.apiClient.interMicroServiceCall({ method: 'POST', url: `${process.env.ACCESS_URL}/infrastructure/statistics`, data: { infraIds: nonShellInfraArray, infraCategory } }) : Promise.resolve({ data: null, error: null }),
            ]);

            result = this.infraFieldSelector.fetchData(result, { ticket, traffic, clients, infraFirmware, connectivity, temperature, statistics }, { ticketRes, trafficResInfra, clientResInfra, firmwareInfraRes, connectivityRes, temperatureRes, statisticsRes });
            return buildHierarchy ? this.infraFieldSelector.buildHierarchy(result, { topVenueParentLength: level }) : result;
        }
        return result;
    }
}