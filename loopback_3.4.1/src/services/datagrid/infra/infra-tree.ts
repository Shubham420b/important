import { injectable, BindingScope, inject } from "@loopback/core";
import { DbDataSource } from "../../../datasources";
import { BaseLogger } from "../../../logging";
import { InfraFieldSelector, VenueFieldSelector } from "../..";
import { GraphService } from "../../graph.service";
import { APIClient, APIClientBindings } from "../../../components";
import { CacheBindings, InfraFirmwareCache, OrgCache } from "../../../components";

@injectable({ scope: BindingScope.SINGLETON })
export class InfraTreeGrid extends BaseLogger {
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject("services.graph-service") private graphService: GraphService,
        @inject("services.infra-field-selector") private infraFieldSelector: InfraFieldSelector,
        @inject("services.venue-field-selector") private venueFieldSelector: VenueFieldSelector,
        @inject(CacheBindings.INFRA_FIRMWARE_CACHE) private infraFirmwareCache: InfraFirmwareCache,
        @inject(CacheBindings.ORG_CACHE)
        private orgCache: OrgCache,
    ) {
        super({ identifier: 'infra-tree-grid' })
    }

    private getDuration(subscription: any): string | null {
        if (subscription.monthly > 0) {
            subscription.monthly--;
            return 'Month';
        }
        if (subscription.oneYear > 0) {
            subscription.oneYear--;
            return '1Yr';
        }
        if (subscription.threeYear > 0) {
            subscription.threeYear--;
            return '3Yr';
        }
        if (subscription.fiveYear > 0) {
            subscription.fiveYear--;
            return '5Yr';
        }
        return null;
    }

    transformBillingHierarchy(
        hierarchyRes: any[],
        billingVenueMap: Map<number, any>,
        columns: string[]
    ) {
        const hasPrepaidUsage =
            columns.includes('Prepaid Usage');
    
        const hasPostpaidUsage =
            columns.includes('Postpaid Usage');
    
        const hasPostpaidPrice =
            columns.includes('Postpaid Price');
    
        const hasPostpaidTotal =
            columns.includes('Postpaid Total');
    
        const transformNode = (node: any): any => {
    
            // remove infra rows
            if (node.infraItemId) {
                return null;
            }
    
            // venue node
            if (node.venueId) {
    
                const billing =
                    billingVenueMap.get(node.venueId);
    
                if (!billing) {
                    return null;
                }
    
                const skuChildren =
                    (billing.skuDetails || [])
                        .filter((sku: any) =>
                            (sku.prepaidUsage || 0) > 0 ||
                            (sku.postpaidUsage || 0) > 0
                        )
                        .map((sku: any) => {
    
                            const skuNode: any = {
                                skuType: sku.skuType,
                                leafNode: true
                            };
    
                            if (hasPrepaidUsage) {
                                skuNode.prepaidUsage =
                                    sku.prepaidUsage || 0;
                            }
    
                            if (hasPostpaidUsage) {
                                skuNode.postpaidUsage =
                                    sku.postpaidUsage || 0;
                            }
    
                            if (hasPostpaidPrice) {
                                skuNode.postpaidUnitPrice =
                                    sku.postpaidUnitPrice || 0;
                            }
    
                            if (hasPostpaidTotal) {
                                skuNode.postpaidTotal =
                                    sku.postpaidAmount || 0;
                            }
    
                            return skuNode;
                        });
    
                if (!skuChildren.length) {
                    return null;
                }
    
                node.children = skuChildren;
    
                if (hasPrepaidUsage) {
                    node.prepaidUsage =
                        billing.totalPrepaidUsage || 0;
                }
    
                if (hasPostpaidUsage) {
                    node.postpaidUsage =
                        billing.totalPostpaidUsage || 0;
                }
    
                if (hasPostpaidTotal) {
                    node.postpaidTotal =
                        billing.totalAmount || 0;
                }
    
                return node;
            }
    
            // org node
            if (node.children?.length) {
    
                let prepaid = 0;
                let postpaid = 0;
                let total = 0;
    
                const updatedChildren = [];
    
                for (const child of node.children) {
    
                    const transformed =
                        transformNode(child);
    
                    if (!transformed) {
                        continue;
                    }
    
                    updatedChildren.push(transformed);
    
                    prepaid += transformed.prepaidUsage || 0;
                    postpaid += transformed.postpaidUsage || 0;
                    total += transformed.postpaidTotal || 0;
                }
    
                if (!updatedChildren.length) {
                    return null;
                }
    
                node.children = updatedChildren;
    
                if (hasPrepaidUsage) {
                    node.prepaidUsage = prepaid;
                }
    
                if (hasPostpaidUsage) {
                    node.postpaidUsage = postpaid;
                }
    
                if (hasPostpaidTotal) {
                    node.postpaidTotal = total;
                }
    
                return node;
            }
    
            return null;
        };
    
        return hierarchyRes
            .map((node: any) => transformNode(node))
            .filter(Boolean);
    }

    rollupCountsForBilling(node: any): any {
        if (node.infraItemId) {
            return node.enabled ? 1 : 0;
        }
        if (!node.children) {
            node.prepaidUsage = 0;
            return 0;
        }
        let count = 0;
        for (const child of node.children) {
            count += this.rollupCountsForBilling(child);
        }
        node.prepaidUsage = count;
        return count;
    }


    async getInfras(params: any) {

        let { orgId, offset,
            limit, viewType, timezoneOffset, exportData,
            columns, filter, order, infraIds,
            infraType, operations, macAddress,
            orderBy, search, firmwareVersion, firmwareStatus, firmwareVersionType,
            infraCategory, status, tasks,
            orgIds, includeCurrentOrg,
            allowedVenues, identityLevel, billingMode } = params;

        if (columns.includes('Venue')) {
            columns.splice(columns.indexOf('Venue'), 1);
        }
        if (columns.includes('Organization-Venue')) {
            columns.splice(columns.indexOf('Organization-Venue'), 1);
        }
        orderBy = columns.includes(orderBy) ? orderBy : 'Name';
        const { parentPath } = await this.orgCache.get(orgId) || {};
        if (!parentPath) {
            return [];
        }
        const viewOrgFields: Set<string> = new Set(['org_id', 'org_type_id', 'display_name', 'leaf_node', 'parent_path'])
        const viewOrgFieldsDesc: object = {
            'onlineinfras': `count(distinct infra_item_id) filter (where status = 'connected' and enabled = true)::integer as onlineinfras`,
            'totalinfras': `count(distinct infra_item_id)::integer as totalinfras`,
        }
        const selectOrgFieldsDesc: object = {
            'org_id': 'org_id as "orgId"',
            'org_type_id': 'org_type_id as "orgTypeId"',
            'display_name': 'display_name as "orgName"',
            'leaf_node': 'leaf_node as "leafNode"',
            'parent_path': 'parent_path as "parentPath"',
            'onlineinfras': 'onlineinfras as "onlineInfras"',
            'totalinfras': 'totalinfras as "totalInfras"',
        }
        const viewVenueFields: Set<string> = new Set(this.venueFieldSelector.VenueDefaultFields);

        const viewVenueFieldsDesc: any = {
            ...this.venueFieldSelector.VenueViewFieldsDesc,
            'highlighted': `false as highlighted`,
        }
        
        const selectVenueFields: Set<string> = new Set([...viewVenueFields]);
        const selectVenueFieldsDesc: any = this.venueFieldSelector.VenueSelectFieldsDesc;

        const viewVenueFilter: Set<string> = new Set();

        let viewOrgInfraJoin: string = '';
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
        const requiredOrgIds = Util.toArray(orgIds);

        let billingVenueMap = new Map<number, any>();

        if (billingMode) {
        const billingSummary = await this.infraFieldSelector.billingPrepaidUsageByOrg(orgId);
        if (!billingSummary || Object.keys(billingSummary).length === 0) {
        return [];
        }

        for (const [venueId, billingData] of Object.entries(billingSummary)) {

        billingVenueMap.set(Number(venueId), billingData);
            }
        }
        const buildCaptionForNetandDeploy = (hideCaption: boolean = false) => {
            viewVenueInfraJoin = `left join infra_cte on
                (infra_cte.venue_id = venues.venue_id or infra_cte.venue_id = any(venues.children))`;

            ['onlineinfras', 'totalinfras', 'offlineap', 'offlineswitch', 'ap_count', 'switch_count']
                .forEach(viewVenueFields.add, viewVenueFields);
            viewOrgInfraJoin = `left join infra_cte on
                    (infra_cte.org_id = org_list.org_id or infra_cte.org_id = any(org_list.children))`;

            ['onlineinfras', 'totalinfras']
                .forEach(viewOrgFields.add, viewOrgFields);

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
                    //buildOptForNet();
                    break;
                case 'Deployment':
                    buildCaptionForNetandDeploy(true);
                    //buildOptForNet();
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
                const configFields = this.infraFieldSelector.InfraAttrColumnMap['Configuration'];
                configFields.forEach(viewInfraFields.add, viewInfraFields);
                return acc;
            }
            return acc.concat(columnMapping);
        }, []).forEach(viewInfraFields.add, viewInfraFields);


        const orderVenueQuery: string = `lower(name) ${order}`
        const orderOrgQuery: string = `lower(display_name) ${order}`
        // if (orderBy == 'UpTime') {
        //     if (order == 'ASC') order = 'DESC'; else if (order == 'DESC') order = 'ASC';
        // }
        let orderInfraQuery = await this.infraFieldSelector.resolveInfraOrderQuery({
            orderBy, order, columns, orgId,
        });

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
        const optFilter = this.infraFieldSelector.infraOperationFilter(operations)
        if (optFilter) {
            viewInfraHavingFilter.add(optFilter)
        }
        if (columns.includes('Operations') || filter == 'Issues' || optFilter) {
            groupBySelectedInfra = true;
            viewInfraJoinList.push(`left join (select id, alert_type, infra_id,alert_impact, affected_infras from alert) alert on (infra_item_id = ANY(alert.affected_infras) or infra_item_id = alert.infra_id)`)
        }
        if (firmwareVersion || firmwareStatus) {
            const _orgListQuery: string = (() => {
                if (requiredOrgIds.length) {
                    return `select array_agg(org_id) as org_ids from (select  unnest(array_append(children, ${orgId})) as org_id from "Organization" where org_id = ${orgId} and is_active = true) org where org_id in (${requiredOrgIds.join(',')})`;
                } else {
                    return `select array_append(children, ${orgId}) as org_ids from "Organization" where org_id = ${orgId} and is_active = true`
                }
            })();
            const orgs = (await this.dataSource.execute(_orgListQuery))[0]?.org_ids || [];
            if (!orgs.length) {
                return [];
            }
            const requiredVersion = await this.infraFieldSelector.firmwareFilter('infra_item_id', firmwareVersion, `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${orgId}/infras?orgs=${orgs.join(',')}`, firmwareVersionType, firmwareStatus);
            if (!requiredVersion)
                return [];
            if (requiredVersion != 'ignore') {
                if(offset > 0)
                    return [];
                offsetLimitQuery = '';
                viewInfraFilter.add(requiredVersion);
            }
        }
        const infraSchedule = await this.infraFieldSelector.infraScheduleFilter(search, orgId)
        if (!infraSchedule)
            return [];
        if (infraSchedule != 'ignore') {
            if(offset > 0)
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


        viewInfraFilter.delete('');
        viewInfraHavingFilter.delete('');

        let searchOnInfra = false;
        if (filter != 'All' || viewInfraFilter.size > 0) {
            selectInfraFields.add('highlighted')
            searchOnInfra = true;
        }

        const orgCTE: string = (() => {
            if (requiredOrgIds.length) {
                return `org_list as (select org_id, org_type_id, display_name, leaf_node, parent_path, children from "Organization" join (select  unnest(array_append(children, ${orgId})) as _org_id from "Organization" where org_id = ${orgId} and is_active = true) org on org_id = org._org_id where is_active = true and org_id in(${requiredOrgIds.join(',')}) )`;
            } else {
                return `org_list as (select org_id, org_type_id, display_name, leaf_node, parent_path, children from "Organization" join (select  unnest(array_append(children, ${orgId})) as _org_id from "Organization" where org_id = ${orgId} and is_active = true) org on org_id = org._org_id where is_active = true)`;
            }
        })();

        const venueCTE: string = `venue_cte as (select venues.* from "Venue" venues 
                                            join org_list on (org_list.org_id = venues.org_id and venues.is_active = true)
                                        )`
        const infraCTE: string = `infra_cte as ( select infras.* from "Infrastructure" infras
                                            join org_list on (org_list.org_id = infras.org_id and infras.is_active = true)
                                        )`

        const optCTE: string = (() => {
            if (groupBySelectedInfra || viewVenueOptJoin)
                return `alert as ( 
                        select id, venue_id, affected_venues, infra_id, affected_infras, alert_type,alert_impact from alerts where alert_status = 'open'
                    )`
            return ''
        })()

        const siteCTEFun: Function = () => {
            return `site_venues as (select venues.venue_id as _venue_id from venue_cte venues
                where venues.venue_type = 1
                )`
        }
        var offsetLimitQuery = `offset ${offset} limit ${limit}`
        if (billingMode) {
            offsetLimitQuery = ''
            if (offset > 0)
                return []
        }
        const cteList = [orgCTE, venueCTE, infraCTE, optCTE]
        const joinList = [viewVenueInfraJoin, viewVenueOptJoin].filter((it: string) => it)
        const orgJoinList = ['join distinct_orgs on (org_list.org_id = distinct_orgs.org_id)', viewOrgInfraJoin].filter((it: string) => it)

        const selectOrgFieldsArr = this.infraFieldSelector.buildFields(viewOrgFields, selectOrgFieldsDesc)
        const viewOrgFieldsArr: string[] = this.infraFieldSelector.buildFields(viewOrgFields, viewOrgFieldsDesc)

        viewVenueFields.forEach(selectVenueFields.add, selectVenueFields);
        const viewVenueFieldsArr: string[] = this.infraFieldSelector.buildFields(selectVenueFields, viewVenueFieldsDesc)
        const selectVenueFieldsArr: string[] = this.infraFieldSelector.buildFields(selectVenueFields, selectVenueFieldsDesc)

        const groupByVenueFields = this.venueFieldSelector.buildFields(new Set(this.venueFieldSelector.VenueDefaultFields), viewVenueFieldsDesc).join(', ')

        viewInfraFields.forEach(selectInfraFields.add, selectInfraFields);

        const viewInfraFieldsArr: string[] = this.infraFieldSelector.buildFields(selectInfraFields, viewInfraFieldsDesc)
        const selectInfraFieldsArr: string[] = this.infraFieldSelector.buildFields(selectInfraFields, selectInfraFieldsDesc)

        const resultFields: { venueFields: string[], infraFields: string[], orgFields: string[] } = this.infraFieldSelector.buildSelector({ venueFields: selectVenueFields, infraFields: selectInfraFields, venueFieldsDesc: selectVenueFieldsDesc, infraFieldsDesc: selectInfraFieldsDesc, orgFields: viewOrgFields, orgFieldsDesc: selectOrgFieldsDesc })

        if (filter == 'All') {
            if (viewInfraFilter.size == 0 && viewVenueFilter.size == 0) {
                if (!exportData) {
                    viewInfraJoinList.push(`join site_venues on (infras.venue_id = site_venues._venue_id)`);
                    viewVenueFilter.add('(venues.parent_venue_id in (select _venue_id from site_venues) or venues.venue_id in (select _venue_id from site_venues))');
                    cteList.push(siteCTEFun())
                }
            }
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
            if (searchOnInfra)
                return ''
            return `
                        venue_result as (
                            select ${viewVenueFieldsArr.join(',\n')}
                            from venue_cte venues
                            ${joinList.join('\n')}
                            ${viewVenueFilter.size ? `where ${Array.from(viewVenueFilter).join(' and ')}` : ''}                            group by ${groupByVenueFields}
                        )`

        })()
        const combinedResultCTE: string = (() => {
            if (searchOnInfra)
                return `
                        combine_result as (
                            select ${viewVenueFieldsArr.join(',\n')}
                            from venue_cte venues
                            join (select distinct venue_id from infra_result) as infrare on infrare.venue_id = venues.venue_id
                            ${joinList.join('\n')}
                            group by ${groupByVenueFields}
                        )`
            return `
                        combine_result as (
                            select ${viewVenueFieldsArr.join(',\n')}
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
                    select ${viewVenueFieldsArr}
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
                distinct_orgs as (
                    select distinct org_id from combined_list_without_sort where org_id != ${orgId}
                ),
                org_result as (
                    select org_list.org_id, ${viewOrgFieldsArr.filter((it: string) => it != 'org_id').join(',')}  from org_list
                    ${orgJoinList.join('\n')}
                    group by org_list.org_id,org_type_id,display_name,leaf_node,parent_path
                    
                ),
				required_org as (
                    select parent_list.org_id
                    from (
                    select distinct _org_id as org_id from org_result, unnest(parent_path)  _org_id
                    ) as parent_list
                    left join org_result
                    on(parent_list.org_id = org_result.org_id)
                    where org_result.org_id is null
                ),
				org_combined as (
                    select org.org_id,  ${viewOrgFieldsArr.filter((it: string) => it != 'org_id').join(',')}  from "Organization" org
                        join required_org on (required_org.org_id = org.org_id)
                        left join infra_cte on (infra_cte.org_id = org.org_id or infra_cte.org_id = any(org.children))
                            where org.is_active = true and (${orgId} = org.parent_path[${parentPath.length + 1}] ${includeCurrentOrg ? 'or org.org_id = ' + orgId : ''})
                        group by org.org_id,org_type_id,display_name,leaf_node,parent_path

                        union all
                    select * from org_result
				),
				org_combined_list as (
                    select *,coalesce(array_length(parent_path, 1),0) as len
                    from org_combined
                    order by len asc, ${orderOrgQuery}
                ),
				union_venue_org as (
                    select venue_id, cast(null as integer) as org_id from combined_list where org_id = ${orgId} and len = 0
                    union all
                    select cast(null as integer) as venue_id, org_id from org_combined_list where len = ${parentPath.length + 1}
                    ${offsetLimitQuery}
                ),
				org_list_sort as (
                    select distinct org_combined_list.org_id as __org_id,org_combined_list.* from org_combined_list
                        join (select org_id from union_venue_org where org_id != ${orgId}) unique_org
                    on (org_combined_list.org_id = unique_org.org_id or
                    unique_org.org_id = any(org_combined_list.parent_path) ${includeCurrentOrg ? 'or org_combined_list.org_id = ' + orgId : ''}
                    )
				),
                final_org_venue as (
				select venue_id as _venue_id, cast(null as integer) as org_id from union_venue_org where venue_id is not null
					union all
				select cast(null as integer) as _venue_id, org_id from org_list_sort
				),
                venue_list as (
                    select
                    combined_list.org_id,
                    ${Array.from(viewVenueFields).filter((it: string) => it != 'org_id').join(',\n')}
                    from combined_list
                    join final_org_venue
					on ((final_org_venue._venue_id is null and final_org_venue.org_id = combined_list.org_id) or
					   (final_org_venue._venue_id is not null and (
					   combined_list.venue_id = final_org_venue._venue_id or
						   final_org_venue._venue_id = combined_list.parent_path[1]
					   ))
					   )
                )

                ${billingMode ? '' : `select ${resultFields.infraFields.join(', ')} from infra_result where venue_id in (select venue_id from venue_list) union all`}
                select ${resultFields.venueFields.join(', ')} from venue_list
                    union all
                select ${resultFields.orgFields.join(', ')} from org_list_sort
                `


          //console.log(mainQuery);
        const res = await this.dataSource.execute(mainQuery);
        var result = res;
        if (result?.length > 0) {
            result = result.map((it: any) => {
                if (it.infraItemId) {
                    return Util._objectWithProperties(it, this.infraFieldSelector.transformKeysArr(selectInfraFieldsArr, false))
                } else if (it.venueId) {
                    return Util._objectWithProperties(it, this.infraFieldSelector.transformKeysArr(selectVenueFieldsArr, false))
                } else {
                    return Util._objectWithProperties(it, this.infraFieldSelector.transformKeysArr(selectOrgFieldsArr, false))
                }
            })

            var ticket = false, firmware = false, infraFirmware = false, cost = false, quoted = false, proposals = false, traffic = false, clients = false, connectivity = false, temperature = false, venueOpts = false, speed = false, connectedTo = false, clientsCount = false;
            var venueIds = [] as any;
            var infraArray = [] as any;
            var infraItems = [] as any;
            var onlineInfraItems = [] as any;
            let startDate = '';
            let endDate = '';

            for (let i = 0; i < result?.length; i++) {
                if (result[i]['infraItemId'] != null) {
                    const infraItemId = result[i]['infraItemId'];
                    infraArray.push(infraItemId);
                    const infraItem = Util._objectWithProperties(result[i], ['macAddress', 'status', 'venueId', 'infraItemId', 'infraCategory']);
                    infraItems.push(infraItem);
                    // Filter for online infrastructures only (status = 'connected')
                    if (infraItem.status === 'connected') {
                        onlineInfraItems.push(infraItem);
                    }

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
            if((viewType === 'Network' || viewType === 'Deployment') && venueIds?.length > 0) {
                venueOpts = true;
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
            if (columns?.includes('Speed')) {
                speed = true;
            }
            if (columns?.includes('Connected To')) {
                connectedTo = true;
            }
            if (columns?.includes('Clients Count')) {
                clientsCount = true;
            }
            const hasConfiguration = columns?.some(
                (col: string) => col === "Configuration" || col === "Operations"
            );
            let [ticketRes, trafficResInfra, clientResInfra, firmwareInfraRes, connectivityRes, temperatureRes, venueOptsRes, speedRes, connectedToRes, clientsCountRes]: any = await Promise.all([
                ticket ? this.apiClient.interMicroServiceCall({ method: 'GET', url: `${process.env.SUPPORT_URL}/ticket/venuelist/count?venueIds=${venueIds.join(',')}` }) : Promise.resolve({ data: null, error: null }),
                traffic ? this.graphService.getTrafficForInfras(infraItems, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                clients ? this.graphService.getClientsForInfras(infraItems, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                infraFirmware ? this.infraFirmwareCache.get(infraArray) : Promise.resolve({}),
                connectivity ? this.graphService.getCloudConnectivityForInfras(infraItems, startDate, endDate, timezoneOffset) : Promise.resolve({}),
                temperature ? this.graphService.getTemperatureForInfras(infraItems) : Promise.resolve({}),
                venueOpts ? this.dataSource.execute(this.venueFieldSelector.getOptQueryForVenues(venueIds)) : Promise.resolve([]),
                speed ? this.graphService.getSpeedForInfras(infraItems) : Promise.resolve({}),
                connectedTo ? this.graphService.getConnectedToForInfras(infraItems) : Promise.resolve({}),
                clientsCount ? this.graphService.getClientsCountForInfras(onlineInfraItems) : Promise.resolve({}),
            ]);
            if (ticketRes && ticketRes?.error) {
                this.error(`getVenues: Error in fetching ticket data: ${ticketRes?.error}`);
                ticketRes = null;
            } else if (ticketRes && ticketRes?.data) {
                ticketRes = ticketRes?.data;
            }
            result = this.infraFieldSelector.fetchData(result, { billingMode, traffic, clients, ticket, infraFirmware, connectivity, temperature, venueOpts, configuration: hasConfiguration, speed, connectedTo, clientsCount }, { ticketRes, trafficResInfra, clientResInfra, firmwareInfraRes, connectivityRes, temperatureRes, venueOptsRes, speedRes, connectedToRes, clientsCountRes });
        }
        let hierarchyRes = await this.infraFieldSelector.buildHierarchy(result, { includeOrgs: true, orgId, topOrgParentLength: includeCurrentOrg ? parentPath.length : parentPath.length + 1 });
        if (billingMode) {
            hierarchyRes =
                this.transformBillingHierarchy(
                    hierarchyRes,
                    billingVenueMap,
                    columns
                );
        }
        return hierarchyRes;
    }
    async getInfrasForVenue(params: any) {
        let { venueId, orgId, offset,
            limit, timezoneOffset, exportData,
            columns, filter, order,
            infraType, viewType, includeCurrentVenue,
            orderBy, search, firmwareVersion, firmwareVersionType, firmwareStatus,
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

        const viewVenueFieldsDesc: any = {
            ...this.venueFieldSelector.VenueViewFieldsDesc,
            'highlighted': `false as highlighted`
        }
        
        if (columns.includes('CreatedAt')) {
            viewVenueFields.add('created_at');
        }

        const selectVenueFields: Set<string> = new Set([...viewVenueFields]);
        const selectVenueFieldsDesc: any = this.venueFieldSelector.VenueSelectFieldsDesc;

        const viewVenueFilter: Set<string> = new Set<string>();
        const viewVenueJoinList: string[] = [
            'join venue_cte on (venue_cte.venue_id = venues.venue_id and venues.is_active = true)',
            `left join infra_cte on (venues.venue_id = infra_cte.venue_id or infra_cte.venue_id = ANY(venues.children))`
        ];

        (() => {
            ['onlineinfras', 'totalinfras']
                .forEach(viewVenueFields.add, viewVenueFields);

            switch (viewType) {
                case 'Network':
                    ['offlineap', 'offlineswitch', 'ap_count', 'switch_count', 'zone', 'ticket', 'alarm', 'notification']
                        .forEach(viewVenueFields.add, viewVenueFields);
                    break;
                case 'Deployment':
                    ['pendingtasks', 'totaltasks', 'zone', 'ticket', 'alarm', 'notification']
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
                const configFields = this.infraFieldSelector.InfraAttrColumnMap['Configuration'];
                configFields.forEach(viewInfraFields.add, viewInfraFields);
                return acc;
            }
            return acc.concat(columnMapping);
        }, []).forEach(viewInfraFields.add, viewInfraFields);


        let orderVenueQuery: string = `lower(name) ${order}`
        if (columns.includes('CreatedAt')) {
            orderVenueQuery = `created_at ${order}`
        }
        // if (orderBy == 'UpTime') {
        //     if (order == 'ASC') order = 'DESC'; else if (order == 'DESC') order = 'ASC';
        // }
        let orderInfraQuery = await this.infraFieldSelector.resolveInfraOrderQuery({
            orderBy, order, columns, orgId, venueId,
        });
        var offsetLimitQuery = `offset ${offset} limit ${limit}`

        const quickFilter = this.infraFieldSelector.infraQuickFilter(filter)
        if (filter == 'Issues') {
            viewInfraHavingFilter.add(quickFilter)
        } else {
            viewInfraFilter.add(quickFilter)
        }
        if (allowedVenues?.length > 0) {
            viewInfraFilter.add(`infras.venue_id in (${allowedVenues.join(',')})`)
        }
        const optFilter = this.infraFieldSelector.infraOperationFilter(operations)
        if (optFilter) {
            viewInfraHavingFilter.add(optFilter)
        }
        if (columns.includes('Operations') || filter == 'Issues' || optFilter) {
            groupBySelectedInfra = true;
            viewInfraJoinList.push(`left join (select id, alert_type, infra_id, alert_impact, affected_infras from alert) alert on (infra_item_id = ANY(alert.affected_infras) or infra_item_id = alert.infra_id)`)
        }
        if (firmwareVersion || firmwareStatus) {
            const _venueListQuery: string = `select array_append(children, ${venueId}) as venue_ids from "Venue" where venue_id = ${venueId} and is_active = true`
            const venues = (await this.dataSource.execute(_venueListQuery))[0]?.venue_ids || [];
            if (!venues.length) {
                return [];
            }
            const requiredVersion = await this.infraFieldSelector.firmwareFilter('infra_item_id', firmwareVersion, `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${orgId}/infras?venues=${venues.join(',')}`, firmwareVersionType, firmwareStatus);
            if (!requiredVersion)
                return [];
            if (requiredVersion != 'ignore') {
                if(offset > 0)
                    return [];
                offsetLimitQuery = '';
                viewInfraFilter.add(requiredVersion);
            }
        }

        [
            this.infraFieldSelector.infraCategoryFilter(infraCategory),
            this.infraFieldSelector.statusFilter(status),
            this.infraFieldSelector.infraTypeFilter(infraType),
            this.infraFieldSelector.taskFilter(tasks),
            this.infraFieldSelector.macAddressFilter(macAddress),
            this.infraFieldSelector.infraSearchFilter(search, columns),
        ].forEach(viewInfraFilter.add, viewInfraFilter);


        viewInfraFilter.delete('');
        viewInfraHavingFilter.delete('');
        if (viewInfraFilter.size || filter != 'All') {
            viewVenueJoinList.push(`join (select distinct venue_id from infra_result) distinct_venue on (venues.venue_id = distinct_venue.venue_id or distinct_venue.venue_id = any(venues.children))`)
            if (!includeCurrentVenue) {
                viewVenueFilter.add(`venues.venue_id != ${venueId}`)
            }
            selectInfraFields.add('highlighted')
            viewVenueFields.add('highlighted')
            buildHierarchy = true;
        } else if (exportData) {
            if (includeCurrentVenue) {
                buildHierarchy = true;
            }
        } else {
            viewInfraFilter.add(`infras.venue_id = ${venueId}`)
            viewVenueFilter.add(`venues.parent_venue_id = ${venueId}`)
            if (includeCurrentVenue) {
                viewVenueFilter.add(`venues.venue_id = ${venueId}`)
                buildHierarchy = true;
            }
        }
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
                ${venueResult},
                union_venue_infra as (
                select infra_item_id as _infra_item_id, venue_id as _venue_id from infra_result where venue_id = ${venueId}
                    union all
                select cast(null as integer) as _infra_item_id, venue_id as _venue_id from venue_result where parent_venue_id = ${venueId}
                ${offsetLimitQuery}
                ),
                final_venue as (
                select venue_id from venue_result
                    join (select _venue_id from union_venue_infra where _infra_item_id is null) union_venue_infra
                    on (venue_result.venue_id = _venue_id or _venue_id = venue_result.parent_path[${parentPath?.length + 2}])
                )
                
                select ${resultFields.infraFields.join(', ')} from infra_result
                                    where infra_item_id in (select _infra_item_id from union_venue_infra where _infra_item_id is not null) or venue_id in (select venue_id from final_venue)
                    union all
                select ${resultFields.venueFields.join(', ')} from venue_result
                	where venue_id in (select venue_id from final_venue) ${includeCurrentVenue ? `or venue_id = ${venueId}` : ''}
                `
        //console.log(mainQuery);

        const res = await this.dataSource.execute(mainQuery);
        var result = res;
        if (result?.length > 0) {

            var infraFirmware = false, traffic = false, clients = false, ticket = false, connectivity = false, temperature = false, speed = false, connectedTo = false;

            var infraArray = [] as any;
            var infraItems = [] as any;
            var onlineInfraItems = [] as any;
            var venueArray = [] as any;
            let startDate = '';
            let endDate = '';
            let hasConfiguration = false;

            result = result.map((it: any) => {
                if (it.infraItemId) {
                    const infraItemId = it['infraItemId'];
                    infraArray.push(infraItemId);
                    const infraItem = Util._objectWithProperties(it, ['macAddress', 'status', 'venueId', 'infraItemId', 'infraCategory']);
                    infraItems.push(infraItem);
                    // Filter for online infrastructures only (status = 'connected')
                    if (infraItem.status === 'connected') {
                        onlineInfraItems.push(infraItem);
                    }
                    return Util._objectWithProperties(it, this.infraFieldSelector.transformKeysArr(selectInfraFieldsArr, false))
                } else if (it.venueId) {
                    venueArray.push(it['venueId']);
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
                if (columns?.includes('Speed')) {
                    speed = true;
                }
                if (columns?.includes('Connected To')) {
                    connectedTo = true;
                }

                hasConfiguration = columns?.some(
                    (col: string) => col === "Configuration" || col === "Operations"
                );
            }
            if (viewType == 'Network' && venueArray?.length > 0) {
                ticket = true;
            }
            var clientsCount = false;
            if (columns?.includes('Clients Count')) {
                clientsCount = true;
            }

            let [ticketRes, trafficResInfra, clientResInfra, firmwareInfraRes, connectivityRes, temperatureRes, speedRes, connectedToRes, clientsCountRes]: any = await Promise.all([
                ticket ? this.apiClient.interMicroServiceCallWithSingleFlight({ method: 'GET', url: `${process.env.SUPPORT_URL}/ticket/venuelist/count?venueIds=${venueArray.sort().join(',')}` }) : Promise.resolve({ data: null, error: null }),
                traffic ? this.graphService.getTrafficForInfras(infraItems, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                clients ? this.graphService.getClientsForInfras(infraItems, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                infraFirmware ? this.infraFirmwareCache.get(infraArray) : Promise.resolve({}),
                connectivity ? this.graphService.getCloudConnectivityForInfras(infraItems, startDate, endDate, timezoneOffset) : Promise.resolve({}),
                temperature ? this.graphService.getTemperatureForInfras(infraItems) : Promise.resolve({}),
                speed ? this.graphService.getSpeedForInfras(infraItems) : Promise.resolve({}),
                connectedTo ? this.graphService.getConnectedToForInfras(infraItems) : Promise.resolve({}),
                clientsCount ? this.graphService.getClientsCountForInfras(onlineInfraItems) : Promise.resolve({}),
            ]);
            if (ticketRes && ticketRes?.error) {
                this.error(`getVenues: Error in fetching ticket data: ${ticketRes?.error}`);
                ticketRes = null;
            } else if (ticketRes && ticketRes?.data) {
                ticketRes = ticketRes?.data;
            }
            result = this.infraFieldSelector.fetchData(result, { ticket, traffic, clients, infraFirmware, connectivity, temperature, configuration: hasConfiguration, speed, connectedTo, clientsCount }, { ticketRes, trafficResInfra, clientResInfra, firmwareInfraRes, connectivityRes, temperatureRes, speedRes, connectedToRes, clientsCountRes });
            return buildHierarchy ? this.infraFieldSelector.buildHierarchy(result, { topVenueParentLength: level }) : result;
        }
        return result;
    }
}