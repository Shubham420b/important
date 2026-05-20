/*
- Telemtery Infra APIs
*/
import { BindingScope, inject, injectable } from '@loopback/core';
import { BaseLogger } from '../../../logging';
import { DbDataSource } from '../../../datasources';
import { InfraFieldSelector, GraphService } from '../..';
import { APIClient, APIClientBindings, CacheBindings, InfraFirmwareCache } from '../../../components';

@injectable({ scope: BindingScope.SINGLETON })
export class InfraFlatGrid extends BaseLogger {
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,

        @inject("services.graph-service") private graphService: GraphService,
        @inject("services.infra-field-selector") private infraFieldSelector: InfraFieldSelector,
        @inject(CacheBindings.INFRA_FIRMWARE_CACHE) private infraFirmwareCache: InfraFirmwareCache,
    ) {
        super({ identifier: 'infra-flat-grid' })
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

    async getInfras(params: any) {
        let { orgId, infraIds, orderInfras, offset, macAddress, tasks, operations, limit, timezoneOffset, infraType, columns, filter, order, orderBy, search, orgIds, firmwareVersion, firmwareVersionType, firmwareStatus, infraCategory, status, allowedVenues, venueIds, searchWithVWHInfra } = params
        if (columns.includes('Venue')) {
            columns.splice(columns.indexOf('Venue'), 1);
        }
        if (!(orderBy?.includes('Model') || orderBy?.includes('Type')))
            orderBy = columns.includes(orderBy) ? orderBy : 'Name';




        const orderBySelectedInfra: string = (() => {
            const infraids = Util.toArray(orderInfras);
            if (infraids.length > 0) {
                return `case when infras.infra_item_id in (${infraids.join(',')}) then 0 else 1 end,`
            }
            return ''
        })();



        const infraRelationJoins = ['join org_cte on (org_cte.org_id = infras.org_id and infras.is_active = true)'];
        let groupBySelectedInfra: boolean = false;
        const infraEssentialFieldsSet = new Set(this.infraFieldSelector.InfraEssentialFields);
        const infraAggregationMap = this.infraFieldSelector.InfraAggregationMap;
        const infraColumnAliasMap = this.infraFieldSelector.InfraColumnAliasMap;
        const infraHavingFilterSet: Set<string> = new Set();
        const infraEnrichedFieldsSet = new Set([...infraEssentialFieldsSet]);
        const infraFilterSet: Set<string> = new Set<string>();

        const infraHeavyTaskRelationJoins: string[] = [];

        const infraEnrichedHeavyTaskRelationJoins: string[] = [];
        const infraHeavyTaskFieldsSet = new Set<string>();

        let heavyColumns: string[] = [];
        const requiredOrgIds = Util.toArray(orgIds);
        const optFilter = this.infraFieldSelector.infraOperationFilter(operations)
        if (optFilter) {
            infraHavingFilterSet.add(optFilter)
        }

        if (!optFilter && filter != 'Issues' && columns?.includes('Operations')) {
            heavyColumns.push('Operations');
        }


        columns.reduce((acc: string[], column: string) => {
            const columnMapping = this.infraFieldSelector.InfraAttrColumnMap[column];
            if (column == 'Operations') {
                columnMapping.forEach(infraEnrichedFieldsSet.add, infraEnrichedFieldsSet);
                if (heavyColumns.length)
                    columnMapping.forEach(infraHeavyTaskFieldsSet.add, infraHeavyTaskFieldsSet);

                const configFields = this.infraFieldSelector.InfraAttrColumnMap['Configuration'];
                configFields.forEach(infraEssentialFieldsSet.add, infraEssentialFieldsSet);
                return acc;
            }
            if (columnMapping) {
                return acc.concat(columnMapping);
            }
            return acc;
        }, []).forEach(infraEssentialFieldsSet.add, infraEssentialFieldsSet);


        let orderInfraQuery = await this.infraFieldSelector.resolveInfraOrderQuery({
            orderBy, order, columns, orgId,
        });

        var offsetLimitQuery = `offset ${offset} limit ${limit}`

        const quickFilter = this.infraFieldSelector.infraQuickFilter(filter)
        if (filter == 'Issues') {
            infraHavingFilterSet.add(quickFilter)
        } else {
            infraFilterSet.add(quickFilter)
        }
        if (allowedVenues?.length > 0) {
            infraFilterSet.add(`infras.venue_id in (${allowedVenues.join(',')})`)
        }

        if (columns.includes('Operations') || filter == 'Issues' || optFilter) {
            if (heavyColumns.length) {
                infraHeavyTaskRelationJoins.push(`left join (select id, alert_type, infra_id, alert_impact, affected_infras from alert) alert on (infra_item_id = ANY(alert.affected_infras) or infra_item_id = alert.infra_id)`)
            } else {
                groupBySelectedInfra = true;
                infraRelationJoins.push(`left join (select id, alert_type, infra_id, alert_impact, affected_infras from alert) alert on (infra_item_id = ANY(alert.affected_infras) or infra_item_id = alert.infra_id)`)
            }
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
                if (offset > 0)
                    return [];
                offsetLimitQuery = '';
                infraFilterSet.add(requiredVersion);
            }
        }

        const infraSchedule = search ? await this.infraFieldSelector.infraScheduleFilter(search, orgId) : 'ignore';
        if (!infraSchedule)
            return [];
        if (infraSchedule != 'ignore') {
            if (offset > 0)
                return [];
            offsetLimitQuery = '';
            search = '';
            infraFilterSet.add(infraSchedule);
        }
        [
            this.infraFieldSelector.infraVenueFilter(venueIds),
            this.infraFieldSelector.infraIdsFilter(infraIds),
            this.infraFieldSelector.infraCategoryFilter(infraCategory),
            this.infraFieldSelector.statusFilter(status),
            this.infraFieldSelector.infraTypeFilter(infraType),
            this.infraFieldSelector.taskFilter(tasks),
            this.infraFieldSelector.macAddressFilter(macAddress),
            this.infraFieldSelector.infraSearchFilter(search, columns),
        ].forEach(infraFilterSet.add, infraFilterSet);

        infraFilterSet.delete('');
        infraHavingFilterSet.delete('');
        const orgCTE: string = (() => {
            if (requiredOrgIds.length) {
                if (columns.includes('Organization-Venue'))
                    return `org_cte as (select org_id, org_type_id, display_name as org_name from "Organization" join (select  unnest(array_append(children, ${orgId})) as _org_id from "Organization" where org_id = ${orgId} and is_active = true) org on org_id = org._org_id where is_active = true and org_id in(${requiredOrgIds.join(',')}) )`;
                return `org_cte as (select org_id from (select  unnest(array_append(children, ${orgId})) as org_id from "Organization" where org_id = ${orgId} and is_active = true) org where org_id in (${requiredOrgIds.join(',')}) )`;
            } else {
                if (searchWithVWHInfra && search) {
                    if (columns.includes('Organization-Venue'))
                        return `org_cte as (select org_id, org_type_id, display_name as org_name from "Organization" where is_active = true)`;
                    return `org_cte as (select org_id from "Organization" where is_active = true)`;
                } else {
                    if (columns.includes('Organization-Venue'))
                        return `org_cte as (select org_id, org_type_id, display_name as org_name from "Organization" join (select  unnest(array_append(children, ${orgId})) as _org_id from "Organization" where org_id = ${orgId} and is_active = true) org on org_id = org._org_id where is_active = true)`;
                    return `org_cte as (select unnest(array_append(children, ${orgId})) as org_id from "Organization" where org_id = ${orgId} and is_active = true)`
                }
            }
        })();
        const venueCTE: string = (() => {
            if (columns.includes('Organization-Venue')) {
                infraRelationJoins.push('left join venue_cte on (venue_cte.venue_id = infras.venue_id and infras.is_active = true)');
                return `venue_cte as (select venue_id, venue_type, name as venue_name from "Venue" where is_active = true)`
            }
            return ''
        })();
        const optCTE: string = (() => {
            if (groupBySelectedInfra || heavyColumns.length)
                return `alert as ( 
                        select id, infra_id, affected_infras, alert_type, alert_impact from alerts where alert_status = 'open'
                    )`
            return ''
        })()
        let useInfraTypeGroup = ''
        if (infraHeavyTaskFieldsSet.size) {
            infraEnrichedHeavyTaskRelationJoins.push(`join withheavy_cte on infra_item_id = withheavy_cte._infra_item_id `)
        }
        // if (orderBy.includes('Model')) {
        //     useInfraTypeGroup = 'infratypes.infra_type,'
        //     infraRelationJoins.push(` join (select infra_type, infra_type_id as _infra_type_id from "InfraType") infratypes on (infratypes._infra_type_id = infras.infra_type_id and infras.is_active = true)`)
        //     if (infraHeavyTaskFieldsSet.size) {
        //         infraEnrichedHeavyTaskRelationJoins.push(` join (select infra_type, infra_type_id as _infra_type_id from "InfraType") infratypes on (infratypes._infra_type_id = infra_type_id) `)
        //     }
        // }
        const cteList = [orgCTE, venueCTE, optCTE];
        infraEssentialFieldsSet.forEach(infraEnrichedFieldsSet.add, infraEnrichedFieldsSet);
        return await this.getDataFromDb({ useInfraTypeGroup, columns, timezoneOffset, cteList, infraRelationJoins, viewInfraFields: infraEssentialFieldsSet, infraFilterSet, selectInfraFields: infraEnrichedFieldsSet, viewInfraFieldsDesc: infraAggregationMap, selectInfraFieldsDesc: infraColumnAliasMap, infraHavingFilterSet, groupBySelectedInfra, orderBySelectedInfra, orderInfraQuery, offsetLimitQuery, infraHeavyTaskFieldsSet, infraHeavyTaskRelationJoins, infraEnrichedHeavyTaskRelationJoins, searchWithVWHInfra })
    }

    async getInfrasForVenue(params: any) {
        let { venueId, orgId, offset,
            limit, timezoneOffset,
            columns, filter, order,
            infraType, orderInfras,
            orderBy, search, firmwareVersion, firmwareVersionType, firmwareStatus,
            infraCategory, status, tasks,
            allowedVenues, venueIds, infraIds
            , macAddress, operations, billingMode } = params;
        if (columns.includes('Organization-Venue')) {
            columns.splice(columns.indexOf('Organization-Venue'), 1);
        }

        orderBy = columns.includes(orderBy) ? orderBy : 'Name';

        const requiredVenueIds = Util.toArray(venueIds);
        // const { venuelist, proceed } = this.getVenueList({ venueId, children, venueIds })
        // if (!proceed) return [];

        const orderBySelectedInfra: string = (() => {
            const infraids = Util.toArray(orderInfras);
            if (infraids.length > 0) {
                return `array_position(ARRAY[${infraids.join(',')}]::int[], infra_item_id),`
                //return `case when infra_item_id in (${infraids.join(',')}) then 0 else 1 end,`
            }
            return ''
        })();


        const infraRelationJoins: string[] = ['join venue_cte on (venue_cte.venue_id = infras.venue_id and infras.is_active = true)'];
        let groupBySelectedInfra: boolean = false;
        const infraFilterSet: Set<string> = new Set<string>();
        const infraEssentialFieldsSet: Set<string> = new Set(this.infraFieldSelector.InfraEssentialFields);
        const infraAggregationMap = this.infraFieldSelector.InfraAggregationMap;

        const infraHavingFilterSet: Set<string> = new Set();

        const infraEnrichedFieldsSet: Set<string> = new Set([...infraEssentialFieldsSet]);
        const infraColumnAliasMap = this.infraFieldSelector.InfraColumnAliasMap;

        const infraHeavyTaskRelationJoins: string[] = [];
        const infraHeavyTaskFieldsSet = new Set<string>();
        const infraEnrichedHeavyTaskRelationJoins: string[] = [];
        if (orderBy.includes('Model')) {
            infraEnrichedFieldsSet.add('infra_type');
        }
        let heavyColumns: string[] = [];
        let prepaidUsage: any;
        let infraSkuMap = new Map<string, object>();

        const venueCTE1: string = (() => {
            if (requiredVenueIds.length) {
                if (columns.includes('Venue'))
                    return `venue_cte as (select venue_id, venue_type, name as venue_name from "Venue" where venue_id in (${requiredVenueIds.join(',')}) and is_active = true)`;
                return `venue_cte as (select venue_id from (select  unnest(array_append(children, ${venueId})) as venue_id from "Venue" where venue_id = ${venueId} and is_active = true) venue where venue_id in (${requiredVenueIds.join(',')}) )`;
            } else {
                if (columns.includes('Venue'))
                    return `venue_cte as (select venue_id, venue_type, name as venue_name from "Venue" where venue_id in (${requiredVenueIds.join(',')}) and is_active = true)`;
                return `venue_cte as (select unnest(array_append(children, ${venueId})) as venue_id from "Venue" where venue_id = ${venueId} and is_active = true)`
            }
        })();
        const venueCTE: string = (() => {
            if (requiredVenueIds.length) {
                if (columns.includes('Venue'))
                    return `venue_cte as (select venue_id, venue_type, name as venue_name from "Venue" join (select  unnest(array_append(children, ${venueId})) as _venue_id from "Venue" where venue_id = ${venueId} and is_active = true) venue on venue_id = venue._venue_id where is_active = true and venue_id in(${requiredVenueIds.join(',')}) )`;
                return `venue_cte as (select venue_id from (select  unnest(array_append(children, ${venueId})) as venue_id from "Venue" where venue_id = ${venueId} and is_active = true) venue where venue_id in (${requiredVenueIds.join(',')}) )`;
            } else {
                if (columns.includes('Venue'))
                    return `venue_cte as (select venue_id, venue_type, name as venue_name from "Venue" join (select  unnest(array_append(children, ${venueId})) as _venue_id from "Venue" where venue_id = ${venueId} and is_active = true) venue on venue_id = venue._venue_id where is_active = true)`;
                return `venue_cte as (select unnest(array_append(children, ${venueId})) as venue_id from "Venue" where venue_id = ${venueId} and is_active = true)`
            }
        })();
        if (billingMode) {
            if (offset > 0) {
                return [];
            }
            // calling billing service to get prepaid usage
            prepaidUsage = await this.infraFieldSelector.billingPrepaidUsage(venueId);
            if (!prepaidUsage?.length) return [];
            let allSubscriptions: any[] = [];
            prepaidUsage.filter((item: any) => item.venueId === venueId)
                .forEach((item: any) => {
                    if (item.subscriptions) {
                        allSubscriptions.push(...item.subscriptions);
                    }
                });
            prepaidUsage = allSubscriptions;

            const skuTypes = new Set(prepaidUsage.map((sub: any) => sub.type));
            const skuTypesStr = Array.from(skuTypes).map(s => `'${s}'`).join(', ');
            const prepaidValues = prepaidUsage
                .map((sub: any) => `('${sub.type}', ${sub?.monthly || 0 + sub?.oneYear || 0 + sub?.threeYear || 0 + sub?.fiveYear || 0})`)
                .join(', ');
            const infraQuery = `WITH ${venueCTE},
            infra_ranked AS (
              SELECT 
                ii.infra_item_id,
                it.sku_name as "skuName",
                ROW_NUMBER() OVER (PARTITION BY it.sku_name ORDER BY ii.infra_item_id) AS rn
              FROM "Infrastructure" ii
              JOIN "InfraType" it ON ii.infra_type_id = it.infra_type_id
              JOIN venue_cte av ON ii.venue_id = av.venue_id
              WHERE ii.status NOT IN ('demo') AND ii.is_active = true
                AND it.sku_name IN (${skuTypesStr})
            ),
            limits AS (
              SELECT * FROM (VALUES 
                ${prepaidValues}
              ) AS t(type, limit_count)
            )
            SELECT ir.infra_item_id, ir."skuName"
            FROM infra_ranked ir
            JOIN limits l ON ir."skuName" = l.type
            WHERE ir.rn <= l.limit_count 
            order by infra_item_id desc`
            const infraList = await this.dataSource.execute(infraQuery);

            const billingInventory = new Map<string, any>();
            for (const item of prepaidUsage) {
                billingInventory.set(item.type, { ...item });
            }

            if (!infraList?.length) {
                this.debug('No sku relayed infra found for venue', venueId);
                return [];
            }
            infraList.forEach(({ infra_item_id, skuName }: any) => {
                const inventory = billingInventory.get(skuName);
                if (!inventory) return;

                const entry: Record<string, any> = {};

                if (columns.includes('Sku')) {
                    const duration = this.getDuration(inventory);
                    if (duration) {
                        entry.sku = `${skuName.replace('-', '')}-${duration}`;
                    }
                }
                if (columns.includes('Prepaid Usage')) {
                    entry.prepaidUsage = 1;
                }
                infraSkuMap.set(infra_item_id, entry);

            });

            // Add to where clause
            const validInfraIds = Array.from(infraSkuMap.keys()).join(',');
            infraFilterSet.add(`infras.infra_item_id IN (${validInfraIds})`);
        }
        const optFilter = this.infraFieldSelector.infraOperationFilter(operations)
        if (optFilter) {
            infraHavingFilterSet.add(optFilter)
        }
        if (!optFilter && filter != 'Issues' && columns?.includes('Operations')) {
            heavyColumns.push('Operations');
        }
        columns.reduce((acc: string[], column: string) => {
            const columnMapping = this.infraFieldSelector.InfraAttrColumnMap[column];
            if (column == 'Operations') {
                columnMapping.forEach(infraEnrichedFieldsSet.add, infraEnrichedFieldsSet);
                if (heavyColumns.length)
                    columnMapping.forEach(infraHeavyTaskFieldsSet.add, infraHeavyTaskFieldsSet);

                const configFields = this.infraFieldSelector.InfraAttrColumnMap['Configuration'];
                configFields.forEach(infraEssentialFieldsSet.add, infraEssentialFieldsSet);
                return acc;
            }
            if (columnMapping) {
                return acc.concat(columnMapping);
            }
            return acc;
        }, []).forEach(infraEssentialFieldsSet.add, infraEssentialFieldsSet);


        // if (orderBy == 'UpTime') {
        //     if (order == 'ASC') order = 'DESC'; else if (order == 'DESC') order = 'ASC';
        // }
            let orderInfraQuery = await this.infraFieldSelector.resolveInfraOrderQuery({
                orderBy, order, columns, orgId, venueId,
            });
        var offsetLimitQuery = `offset ${offset} limit ${limit}`

        const quickFilter = this.infraFieldSelector.infraQuickFilter(filter)
        if (filter == 'Issues') {
            infraHavingFilterSet.add(quickFilter)
        } else {
            infraFilterSet.add(quickFilter)
        }
        if (allowedVenues?.length > 0) {
            infraFilterSet.add(`infras.venue_id in (${allowedVenues.join(',')})`)
        }

        if (columns.includes('Operations') || filter == 'Issues' || optFilter) {
            if (heavyColumns.length) {
                infraHeavyTaskRelationJoins.push(`left join (select id, alert_type, infra_id, alert_impact, affected_infras from alert) alert on (infra_item_id = ANY(alert.affected_infras) or infra_item_id = alert.infra_id)`)
            } else {
                groupBySelectedInfra = true;
                infraRelationJoins.push(`left join (select id, alert_type, infra_id, alert_impact, affected_infras from alert) alert on (infra_item_id = ANY(alert.affected_infras) or infra_item_id = alert.infra_id)`)
            }
        }
        if (firmwareVersion || firmwareStatus) {
            const _venueListQuery: string = (() => {
                if (requiredVenueIds.length) {
                    return `select array_agg(venue_id) as venue_ids from (select  unnest(array_append(children, ${venueId})) as venue_id from "Venue" where venue_id = ${venueId} and is_active = true) venue where venue_id in (${requiredVenueIds.join(',')})`;
                } else {
                    return `select array_append(children, ${venueId}) as venue_ids from "Venue" where venue_id = ${venueId} and is_active = true`
                }
            })();
            const venues = (await this.dataSource.execute(_venueListQuery))[0]?.venue_ids || [];
            if (!venues.length) {
                return [];
            }
            const requiredVersion = await this.infraFieldSelector.firmwareFilter('infra_item_id', firmwareVersion, `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${orgId}/infras?venues=${venues.join(',')}`, firmwareVersionType, firmwareStatus);
            if (!requiredVersion)
                return [];
            if (requiredVersion != 'ignore') {
                if (offset > 0)
                    return [];
                offsetLimitQuery = '';
                infraFilterSet.add(requiredVersion);
            }
        }
        if (billingMode) {
            offsetLimitQuery = '';
        }
        [
            this.infraFieldSelector.infraCategoryFilter(infraCategory),
            this.infraFieldSelector.statusFilter(status),
            this.infraFieldSelector.infraTypeFilter(infraType),
            this.infraFieldSelector.taskFilter(tasks),
            this.infraFieldSelector.macAddressFilter(macAddress),
            this.infraFieldSelector.infraSearchFilter(search, columns),
            this.infraFieldSelector.infraIdsFilter(infraIds),
        ].forEach(infraFilterSet.add, infraFilterSet);

        infraFilterSet.delete('');
        infraHavingFilterSet.delete('');

        // const venueCTE1: string = (() => {
        //     if (columns.includes('Venue'))
        //         return `venue_cte as (select venue_id, venue_type, name as venue_name from "Venue" where venue_id in (${venuelist.join(',')}) and is_active = true)`
        //     return `venue_cte as (select unnest(Array[${venuelist.join(',')}]) as venue_id)`
        // })();

        const optCTE: string = (() => {
            if (groupBySelectedInfra || heavyColumns.length)
                return `alert as ( 
                        select id, infra_id, affected_infras, alert_type, alert_impact from alerts where alert_status = 'open'
                    )`
            return ''
        })()
        if (infraHeavyTaskFieldsSet.size) {
            infraEnrichedHeavyTaskRelationJoins.push(`join withheavy_cte on infra_item_id = withheavy_cte._infra_item_id `)
        }
        const cteList = [venueCTE, optCTE];
        infraEssentialFieldsSet.forEach(infraEnrichedFieldsSet.add, infraEnrichedFieldsSet);
        return await this.getDataFromDb({ columns, timezoneOffset, cteList, infraRelationJoins, viewInfraFields: infraEssentialFieldsSet, infraFilterSet, selectInfraFields: infraEnrichedFieldsSet, viewInfraFieldsDesc: infraAggregationMap, selectInfraFieldsDesc: infraColumnAliasMap, infraHavingFilterSet, groupBySelectedInfra, orderBySelectedInfra, orderInfraQuery, offsetLimitQuery, prepaidUsage, billingMode, infraSkuMap, infraHeavyTaskFieldsSet, infraHeavyTaskRelationJoins, infraEnrichedHeavyTaskRelationJoins, infraCategory })

    }
    async getInfrasCount(params: any) {
        let { orgId, forAssociation, infraIds, macAddress, tasks, operations, infraType, columns, search, orgIds, firmwareVersion, firmwareVersionType, firmwareStatus, infraCategory, status, allowedVenues, venueIds, venueCategory, searchWithVWHInfra } = params
        if (columns.includes('Venue')) {
            columns.splice(columns.indexOf('Venue'), 1);
        }
        const defaultRes = { "all": 0, "issues": 0, "offline": 0, "online": 0, "notInitialized": 0, "notInstalled": 0, "installed": 0, "noPhotos": 0, "notValidated": 0, shell: 0, "pending": 0 }
        if (forAssociation) {
            orgIds = `${orgId}`
        }


        const infraRelationJoins: string[] = [
            'join org_cte on (org_cte.org_id = infras.org_id and infras.is_active = true)',
            'left join (select id, alert_type, infra_id,affected_infras from alert ) alert on (infra_item_id = ANY(alert.affected_infras) or infra_item_id = alert.infra_id)'
        ];
        const viewInfraFields: Set<string> = new Set(this.infraFieldSelector.InfraQuickFilterFields);
        const viewInfraFieldsDesc = this.infraFieldSelector.InfraAggregationMap;
        const infraHavingFilterSet: Set<string> = new Set();

        const selectInfraFields: Set<string> = new Set([...viewInfraFields]);
        const selectInfraFieldsDesc = this.infraFieldSelector.InfraColumnAliasMap;
        const infraFilterSet: Set<string> = new Set<string>();
        const requiredOrgIds = Util.toArray(orgIds);

        if (allowedVenues?.length > 0) {
            infraFilterSet.add(`infras.venue_id in (${allowedVenues.join(',')})`)
        }
        infraHavingFilterSet.add(this.infraFieldSelector.infraOperationFilter(operations))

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
                return defaultRes;
            if (requiredVersion != 'ignore') {
                infraFilterSet.add(requiredVersion);
            }
        }

        const infraSchedule = await this.infraFieldSelector.infraScheduleFilter(search, orgId)
        if (!infraSchedule)
            return defaultRes;
        if (infraSchedule != 'ignore') {
            search = '';
            infraFilterSet.add(infraSchedule);
        }

        [
            this.infraFieldSelector.infraVenueFilter(venueIds),
            this.infraFieldSelector.infraIdsFilter(infraIds),
            this.infraFieldSelector.infraCategoryFilter(infraCategory),
            this.infraFieldSelector.statusFilter(status),
            this.infraFieldSelector.infraTypeFilter(infraType),
            this.infraFieldSelector.taskFilter(tasks),
            this.infraFieldSelector.macAddressFilter(macAddress),
            this.infraFieldSelector.infraSearchFilter(search, columns),
        ].forEach(infraFilterSet.add, infraFilterSet);

        infraFilterSet.delete('');
        infraHavingFilterSet.delete('');
        const orgCTE: string = (() => {
            if (requiredOrgIds.length) {
                if (columns.includes('Organization-Venue'))
                    return `org_cte as (select org_id, org_type_id, display_name as org_name from "Organization" join (select  unnest(array_append(children, ${orgId})) as _org_id from "Organization" where org_id = ${orgId} and is_active = true) org on org_id = org._org_id where is_active = true and org_id in(${requiredOrgIds.join(',')}) )`;
                return `org_cte as (select org_id from (select  unnest(array_append(children, ${orgId})) as org_id from "Organization" where org_id = ${orgId} and is_active = true) org where org_id in (${requiredOrgIds.join(',')}) )`;
            } else {
                if (searchWithVWHInfra && search) {
                    if (columns.includes('Organization-Venue'))
                        return `org_cte as (select org_id, org_type_id, display_name as org_name from "Organization" where is_active = true)`;
                    return `org_cte as (select org_id from "Organization" where is_active = true)`;
                } else {
                    if (columns.includes('Organization-Venue'))
                        return `org_cte as (select org_id, org_type_id, display_name as org_name from "Organization" join (select  unnest(array_append(children, ${orgId})) as _org_id from "Organization" where org_id = ${orgId} and is_active = true) org on org_id = org._org_id where is_active = true)`;
                    return `org_cte as (select unnest(array_append(children, ${orgId})) as org_id from "Organization" where org_id = ${orgId} and is_active = true)`
                }
            }
        })();
        const venueCTE: string = (() => {
            if(venueCategory && venueCategory != 'all'){
                infraRelationJoins.push(`join venue_cte on (venue_cte.vstack = ${venueCategory == 'legacy' ? 'false' : 'true'} and venue_cte.venue_id = infras.venue_id and infras.is_active = true)`);
                return `venue_cte as (select venue_id, venue_type, name as venue_name, vstack from "Venue" where is_active = true)`
           
            }
            if (columns.includes('Organization-Venue')) {
                infraRelationJoins.push('left join venue_cte on (venue_cte.venue_id = infras.venue_id and infras.is_active = true)');
                return `venue_cte as (select venue_id, venue_type, name as venue_name from "Venue" where is_active = true)`
            }
            return ''
        })();
        const optCTE: string = `alert as (select id, infra_id, affected_infras, alert_type, alert_impact from alerts where alert_status = 'open')`

        const cteList = [orgCTE, venueCTE, optCTE];
        viewInfraFields.forEach(selectInfraFields.add, selectInfraFields);

        const viewInfraFieldsArr: string[] = this.infraFieldSelector.buildFields(selectInfraFields, viewInfraFieldsDesc)
        const selectInfraFieldsArr: string[] = this.infraFieldSelector.buildFields(selectInfraFields, selectInfraFieldsDesc)

        const mainQuery = `with
                ${cteList.filter((it: string) => it).join(', \n')},
                infra_result as (select ${viewInfraFieldsArr.join(', ')} from "Infrastructure" infras 
                    ${infraRelationJoins.join(' \n')}
                    ${infraFilterSet.size ? `where ${Array.from(infraFilterSet).join(' and ')}` : ''} 
                    ${infraHavingFilterSet.size ? `having ${Array.from(infraHavingFilterSet).join(' and ')}` : ''}
                )
                    select ${selectInfraFieldsArr.join(', ')} from infra_result
                `
        //console.log(mainQuery);
        const res = await this.dataSource.execute(mainQuery);
        return res?.length ? res[0] : defaultRes;


    }
    async getInfraCountForVenue(params: any) {
        let { venueId, orgId,
            columns,
            infraType, search, firmwareVersion, firmwareVersionType, firmwareStatus,
            infraCategory, status, tasks,
            allowedVenues, venueIds, macAddress, operations } = params;
        if (columns.includes('Organization-Venue')) {
            columns.splice(columns.indexOf('Organization-Venue'), 1);
        }
        const defaultRes = { "all": 0, "issues": 0, "offline": 0, "online": 0, "notInitialized": 0, "notInstalled": 0, "installed": 0, "noPhotos": 0, "notValidated": 0, "shell": 0, "pending": 0 }
        const requiredVenueIds = Util.toArray(venueIds);


        let viewInfraVenueJoin: string = 'join venue_cte on (venue_cte.venue_id = infras.venue_id and infras.is_active = true)';
        let viewInfraOptJoin: string = 'left join (select id, alert_type, infra_id,affected_infras from alert ) alert on (infra_item_id = ANY(alert.affected_infras) or infra_item_id = alert.infra_id)';

        const viewInfraFields: Set<string> = new Set(this.infraFieldSelector.InfraQuickFilterFields);
        const viewInfraFieldsDesc = this.infraFieldSelector.InfraAggregationMap;
        const infraHavingFilterSet: Set<string> = new Set();

        const selectInfraFields: Set<string> = new Set([...viewInfraFields]);
        const selectInfraFieldsDesc = this.infraFieldSelector.InfraColumnAliasMap;

        const infraFilterSet: Set<string> = new Set<string>();
        if (allowedVenues?.length > 0) {
            infraFilterSet.add(`infras.venue_id in (${allowedVenues.join(',')})`)
        }
        infraHavingFilterSet.add(this.infraFieldSelector.infraOperationFilter(operations))

        if (firmwareVersion || firmwareStatus) {
            const _venueListQuery: string = (() => {
                if (requiredVenueIds.length) {
                    return `select array_agg(venue_id) as venue_ids from (select  unnest(array_append(children, ${venueId})) as venue_id from "Venue" where venue_id = ${venueId} and is_active = true) venue where venue_id in (${requiredVenueIds.join(',')})`;
                } else {
                    return `select array_append(children, ${venueId}) as venue_ids from "Venue" where venue_id = ${venueId} and is_active = true`
                }
            })();
            const venues = (await this.dataSource.execute(_venueListQuery))[0]?.venue_ids || [];
            if (!venues.length) {
                return defaultRes;
            }
            const requiredVersion = await this.infraFieldSelector.firmwareFilter('infra_item_id', firmwareVersion, `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${orgId}/infras?venues=${venues.join(',')}`, firmwareVersionType, firmwareStatus);
            if (!requiredVersion)
                return defaultRes;
            if (requiredVersion != 'ignore') {
                infraFilterSet.add(requiredVersion);
            }
        }
        [
            this.infraFieldSelector.infraCategoryFilter(infraCategory),
            this.infraFieldSelector.statusFilter(status),
            this.infraFieldSelector.infraTypeFilter(infraType),
            this.infraFieldSelector.taskFilter(tasks),
            this.infraFieldSelector.macAddressFilter(macAddress),
            this.infraFieldSelector.infraSearchFilter(search, columns),
        ].forEach(infraFilterSet.add, infraFilterSet);

        infraFilterSet.delete('');
        infraHavingFilterSet.delete('');

        const venueCTE: string = (() => {
            if (requiredVenueIds.length) {
                if (columns.includes('Venue'))
                    return `venue_cte as (select venue_id, venue_type, name as venue_name from "Venue" join (select  unnest(array_append(children, ${venueId})) as _venue_id from "Venue" where venue_id = ${venueId} and is_active = true) venue on venue_id = venue._venue_id where is_active = true and venue_id in(${requiredVenueIds.join(',')}) )`;
                return `venue_cte as (select venue_id from (select  unnest(array_append(children, ${venueId})) as venue_id from "Venue" where venue_id = ${venueId} and is_active = true) venue where venue_id in (${requiredVenueIds.join(',')}) )`;
            } else {
                if (columns.includes('Venue'))
                    return `venue_cte as (select venue_id, venue_type, name as venue_name from "Venue" join (select  unnest(array_append(children, ${venueId})) as _venue_id from "Venue" where venue_id = ${venueId} and is_active = true) venue on venue_id = venue._venue_id where is_active = true)`;
                return `venue_cte as (select unnest(array_append(children, ${venueId})) as venue_id from "Venue" where venue_id = ${venueId} and is_active = true)`
            }
        })();
        const optCTE: string = `alert as (select id, infra_id, affected_infras, alert_type, alert_impact from alerts where alert_status = 'open')`


        const cteList = [venueCTE, optCTE];
        viewInfraFields.forEach(selectInfraFields.add, selectInfraFields);

        const viewInfraFieldsArr: string[] = this.infraFieldSelector.buildFields(selectInfraFields, viewInfraFieldsDesc)
        const selectInfraFieldsArr: string[] = this.infraFieldSelector.buildFields(selectInfraFields, selectInfraFieldsDesc)

        const mainQuery = `with
                ${cteList.filter((it: string) => it).join(', \n')},
                infra_result as (select ${viewInfraFieldsArr.join(', ')} from "Infrastructure" infras 
                    ${viewInfraVenueJoin}
                    ${viewInfraOptJoin}
                    ${infraFilterSet.size ? `where ${Array.from(infraFilterSet).join(' and ')}` : ''} 
                    ${infraHavingFilterSet.size ? `having ${Array.from(infraHavingFilterSet).join(' and ')}` : ''}
                )
                    select ${selectInfraFieldsArr.join(', ')} from infra_result
                `
        //console.log(mainQuery);
        const res = await this.dataSource.execute(mainQuery);
        return res?.length ? res[0] : defaultRes;

    }
    private fetchData(data: any, fields: any, ticketRes: any, trafficResInfra: any, clientResInfra: any, firmwareInfraRes: any, connectivityRes: any, infraSkuMap?: any, temperatureRes?: any, statisticsRes?: any, speedRes?: any, connectedToRes?: any, mspInfoRes?: any, clientsCountRes?: any) {
        return data.map((item: any) => {
            const { traffic, clients, ticket, infraFirmware, connectivity, billingMode, temperature, statistics, configuration, speed, connectedTo, mspInfo, clientsCount } = fields;

            if (item.infraItemId) {


                if (billingMode) {
                    let sku = infraSkuMap.get(item.infraItemId);
                    item = { ...item, ...sku }
                }

                if (configuration) {
                    item.configuration = {
                        'status': item.configStatus,
                        'lastUpdatedAt': item.configStatusUpdatedAt
                    };
                    delete item.configStatus;
                    delete item.configStatusUpdatedAt;
                }

                if (infraFirmware && firmwareInfraRes) {
                    let firmwareItem = firmwareInfraRes[item?.infraItemId] || {};
                    if (firmwareItem) {
                        item['firmwareVersion'] = firmwareItem?.firmwareVersion;
                        item['firmwareStatus'] = firmwareItem?.firmwareStatus;
                        item['scheduleId'] = firmwareItem?.scheduleId;
                        item['scheduleDate'] = firmwareItem?.scheduleDate;
                        item['scheduleSnoozed'] = firmwareItem?.scheduleSnoozed;
                        item['defaultSchedule'] = firmwareItem?.defaultSchedule;
                        item['venueTimezone'] = firmwareItem?.venueTimezone;
                    }
                }
                if (traffic) {
                    const _trafficRes = trafficResInfra[item?.macAddress];
                    if (_trafficRes && _trafficRes?.length == 2) {
                        item['uplink'] = _trafficRes[0]
                        item['downlink'] = _trafficRes[1]
                    }
                }
                if (clients) {
                    item["clients"] = clientResInfra[item?.macAddress] || [];
                }

                if (connectivity) {
                    item["connectivity"] = {};
                    item["connectivity"]["data"] = connectivityRes[item?.macAddress] || [];
                    let overallConnected = 0
                    let length = item["connectivity"]["data"].length
                    for (let i = 0; i < length; i++) {
                        overallConnected += item["connectivity"]["data"][i]["percentageConnected"]
                    }
                    item["connectivity"]["percentageOverallConnected"] = length > 0 ? Math.round(overallConnected / length) : 0;
                }

                if (temperature) {
                    const _temperatureRes = temperatureRes[item?.infraItemId];
                    if (_temperatureRes) {
                        item['temperatureData'] = _temperatureRes[0]
                    }
                }

                if (statistics && statisticsRes?.data) {
                    const _statisticsRes = statisticsRes?.data?.[item?.infraItemId];
                    if (_statisticsRes) {
                        item['statisticsData'] = _statisticsRes
                    }
                }

                if (speed) {
                    const _speedRes = speedRes[item?.infraItemId][0];
                    if (_speedRes) {
                        item['speed'] = _speedRes['speed']
                    }
                }

                if (connectedTo) {
                    const _connectedToRes = connectedToRes[item?.infraItemId];
                    if (_connectedToRes) {
                        item['connectedTo'] = _connectedToRes['connectedTo']
                    }
                }

                if (clientsCount) {
                    item['clientsCount'] = item?.status === 'connected'
                         ? (clientsCountRes[item?.macAddress] ?? 0)
                         : null;
                }

                if (mspInfo && mspInfoRes) {
                    const mspData = mspInfoRes[item?.orgId];
                    if (mspData) {
                        item['mspInfo'] = mspData;
                    }
                }

                return item;
            } else if (item.venueId) {
                if (ticket && ticketRes) {
                    for (let i = 0; i < ticketRes?.length; i++) {
                        if (ticketRes[i]?.venueId == item.venueId) {
                            item['tickets'] = ticketRes[i]?.tickets;
                        }
                    }
                }
            }
            return item;

        })
    }
    private async getDataFromDb(params: { useInfraTypeGroup?: string, columns: string[], timezoneOffset: string, cteList: string[], infraRelationJoins: string[], viewInfraFields: Set<string>, infraFilterSet: Set<string>, selectInfraFields: Set<string>, viewInfraFieldsDesc: object, selectInfraFieldsDesc: object, infraHavingFilterSet: Set<string>, groupBySelectedInfra: boolean, orderBySelectedInfra: string, orderInfraQuery: string, offsetLimitQuery: string, infraHeavyTaskFieldsSet?: Set<string>, infraHeavyTaskRelationJoins?: string[], prepaidUsage?: any, billingMode?: boolean, infraSkuMap?: Map<string, object>, infraEnrichedHeavyTaskRelationJoins?: string[], infraCategory?: string, searchWithVWHInfra?: boolean }) {
        let { useInfraTypeGroup, columns, timezoneOffset, cteList, infraRelationJoins, viewInfraFields, infraFilterSet, selectInfraFields, viewInfraFieldsDesc, selectInfraFieldsDesc, infraHavingFilterSet, groupBySelectedInfra, orderBySelectedInfra, orderInfraQuery, offsetLimitQuery, infraHeavyTaskFieldsSet, infraHeavyTaskRelationJoins, billingMode, infraSkuMap, infraEnrichedHeavyTaskRelationJoins, infraCategory, searchWithVWHInfra } = params;
        const viewInfraFieldsArr: string[] = this.infraFieldSelector.buildFields(selectInfraFields, viewInfraFieldsDesc, infraHeavyTaskFieldsSet)
        const selectInfraFieldsArr: string[] = this.infraFieldSelector.buildFields(selectInfraFields, selectInfraFieldsDesc)

        cteList.push(
            `
            infra_result as (select ${viewInfraFieldsArr.join(', ')} from "Infrastructure" infras 
                    ${infraRelationJoins.join(' \n')}
                    ${infraFilterSet.size ? `where ${Array.from(infraFilterSet).join(' and ')}` : ''} 
                    ${groupBySelectedInfra ? `group by ${useInfraTypeGroup ? useInfraTypeGroup : ''}${this.infraFieldSelector.buildFields(viewInfraFields, viewInfraFieldsDesc).join(', ')}` : ''}
                    ${infraHavingFilterSet.size ? `having ${Array.from(infraHavingFilterSet).join(' and ')}` : ''}
                    order by ${orderBySelectedInfra} ${orderInfraQuery} nulls last
                    ${offsetLimitQuery})
            `
        )
        let _orderInfraQuery = '';
        if (infraHeavyTaskRelationJoins && infraHeavyTaskRelationJoins.length && infraHeavyTaskFieldsSet?.size) {
            const infraHeavyTaskFieldsArr: string[] = this.infraFieldSelector.buildFields(infraHeavyTaskFieldsSet, viewInfraFieldsDesc)
            cteList.push(
                `withheavy_cte as (select infra_item_id as _infra_item_id, ${infraHeavyTaskFieldsArr.join(', ')} from infra_result infras
                    ${infraHeavyTaskRelationJoins.join(' \n')}
                    
                    group by ${this.infraFieldSelector.buildFields(viewInfraFields, viewInfraFieldsDesc).join(', ')})
                    `
            )
            _orderInfraQuery = ` order by ${orderBySelectedInfra} ${orderInfraQuery} nulls last`
        }
        const mainQuery = `with
            ${cteList.filter((it: string) => it).join(', \n')}
                select ${selectInfraFieldsArr.join(', ')} from infra_result
                ${infraEnrichedHeavyTaskRelationJoins ? infraEnrichedHeavyTaskRelationJoins.join(' \n') : ''}
                ${_orderInfraQuery}`

        //console.log(mainQuery)
        const res = await this.dataSource.execute(mainQuery);
        var result = res;
        if (result?.length > 0) {
            var infraFirmware = false;
            var traffic = false;
            var clients = false;
            var connectivity = false;
            var temperature = false;
            var statistics = false;
            var speed = false;
            var connectedTo = false;
            var clientsCount = false;
            var infraArray = [] as any;
            var infraItems = [] as any;
            var onlineInfraItems = [] as any;
            var nonShellInfraArray = [] as any;
            let startDate = '';
            let endDate = '';

            const vwOrgIdSet: Set<number> = new Set();
            for (let i = 0; i < result?.length; i++) {
                const infraItemId = result[i]['infraItemId'];
                if(result[i]['status'] != 'shell'){
                    nonShellInfraArray.push(infraItemId);
                }
                infraArray.push(infraItemId);
                const infraItem = Util._objectWithProperties(result[i], ['macAddress', 'status', 'venueId', 'infraItemId', 'infraCategory']);
                infraItems.push(infraItem);
                // Filter for online infrastructures only (status = 'connected')
                if (infraItem.status === 'connected') {
                    onlineInfraItems.push(infraItem);
                }
                if (searchWithVWHInfra && result[i]['orgTypeId'] === 4 && infraItemId) {
                    vwOrgIdSet.add(result[i]['orgId']);
                }
            }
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

            let [trafficResInfra, clientResInfra, firmwareInfraRes, connectivityRes, temperatureRes, statisticsRes, speedRes, connectedToRes, mspInfoRes, clientsCountRes]: any = await Promise.all([
                traffic ? this.graphService.getTrafficForInfras(infraItems, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                clients ? this.graphService.getClientsForInfras(infraItems, new Date().toISOString(), new Date().toISOString(), timezoneOffset) : Promise.resolve({}),
                infraFirmware ? this.infraFirmwareCache.get(infraArray) : Promise.resolve({}),
                connectivity ? this.graphService.getCloudConnectivityForInfras(infraItems, startDate, endDate, timezoneOffset) : Promise.resolve({}),
                temperature ? this.graphService.getTemperatureForInfras(infraItems) : Promise.resolve({}),
                statistics ? this.apiClient.interMicroServiceCall({method: 'POST', url:`${process.env.ACCESS_URL}/infrastructure/statistics`, data: {infraIds: nonShellInfraArray, infraCategory}}) : Promise.resolve({ data: null, error: null }),
                speed ? this.graphService.getSpeedForInfras(infraItems) : Promise.resolve({}),
                connectedTo ? this.graphService.getConnectedToForInfras(infraItems) : Promise.resolve({}),
                vwOrgIdSet.size ? this.getMspDataForVWOrgs([...vwOrgIdSet]) : Promise.resolve({}),
                clientsCount ? this.graphService.getClientsCountForInfras(onlineInfraItems) : Promise.resolve({}),
            ]);
            return this.fetchData(result, { billingMode, traffic, clients, infraFirmware, connectivity, temperature,statistics, configuration: hasConfiguration, speed, connectedTo, mspInfo: vwOrgIdSet.size > 0, clientsCount }, null, trafficResInfra, clientResInfra, firmwareInfraRes, connectivityRes, infraSkuMap, temperatureRes, statisticsRes, speedRes, connectedToRes, mspInfoRes, clientsCountRes);
        }
        return result;
    }
    private async getMspDataForVWOrgs(vwOrgIds: number[]): Promise<Record<number, any>> {
        const query = `
            SELECT o1.org_id as "vwOrgId", o2.org_id as "orgId", o2.org_type_id as "orgTypeId", o2.display_name as "orgName"
            FROM "Organization" o1
            JOIN "Organization" o2 ON o2.org_id = o1.parent_org_id AND o2.is_active = true
            WHERE o1.is_active = true AND o1.org_id = ANY($1::int[])
        `;
        const res = await this.dataSource.execute(query, [vwOrgIds]);
        return res.reduce((map: Record<number, any>, row: any) => {
            map[row.vwOrgId] = { orgId: row.orgId, orgTypeId: row.orgTypeId, orgName: row.orgName };
            return map;
        }, {});
    }

    private getVenueList(params: { venueId: number, children: number[], venueIds: string }): { venuelist: number[], proceed: boolean } {
        const { venueId, children, venueIds } = params;
        let venuelist = Util.toArray(venueIds);
        if (!venuelist?.length)
            return { venuelist: [venueId, ...children], proceed: true };
        const venue_set: Set<number> = new Set([venueId, ...children]);
        venuelist = Array.from(new Set(venuelist.filter((it: number) => venue_set.has(it))));
        return { venuelist, proceed: venuelist?.length > 0 }
    }
}