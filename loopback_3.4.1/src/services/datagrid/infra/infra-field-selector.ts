import { injectable, BindingScope, inject } from "@loopback/core";
import { BaseSelector } from "../utility";
import { APIClient, APIClientBindings } from "../../../components";

@injectable({ scope: BindingScope.SINGLETON })
export class InfraFieldSelector extends BaseSelector {
    constructor(
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
    ) {
        super();
    } 

    billingPrepaidUsageByOrg = async (orgId: number): Promise<Record<string, any>> => {
        if (!orgId) return {};
        //const url = `${process.env.BILLING_URL}/organization/${orgId}/prepaid-subscriptions/sku-details`;
        const url = `http://localhost:5010/api/v1/organization/${orgId}/prepaid-subscriptions/sku-details`;
        const res: MAPI = await this.apiClient.interMicroServiceCallWithSingleFlight({method: 'GET', url});    
        if (res?.error) {
            console.log(`billingPrepaidUsageByOrg: ${orgId} Error: `,res?.error)
            return {};
        }
        return res.data;
    }   
    billingPrepaidUsage = async (venueId: number): Promise<Record<string, any>> => {
        if (!venueId) return {};
    
        const url = `${process.env.BILLING_URL}/venues/prepaid-subscriptions/count?venueIds=${venueId}&columns=${encodeURIComponent('Prepaid Usage')}`;
        const res: MAPI = await this.apiClient.interMicroServiceCallWithSingleFlight({method: 'GET', url});
    
        if (res?.error) {
            console.log(`billingPrepaidUsage: ${venueId} Error: `,res?.error)
            return {};
        }
        return res.data;
    }    
    firmwareFilter = async (key: string, firmwareVersion: string[] | string, url: string, firmwareVersionType: string, firmwareStatus: string): Promise<string> => {
        return new Promise(async (resolve, reject) => {
            if (!url) {
                return resolve('ignore');
            }
            const params = new URLSearchParams();

            const _firmwareVersion = Array.isArray(firmwareVersion) ? firmwareVersion : Util.toArray(firmwareVersion, false);
            if (_firmwareVersion?.length) {
                //return resolve('ignore');
                params.set('firmwareVersion', _firmwareVersion.join(','));
            }

            if (firmwareVersionType) {
                params.set('firmwareVersionType', firmwareVersionType);
            }

            if (firmwareStatus) {
                params.set('firmwareStatus', firmwareStatus);
            }

            if (!params.toString()) {
                return resolve('ignore');
            }

            const hasQuery = url.includes('?');
            const queryString = params.toString();
            const finalUrl = queryString ? (hasQuery ? `${url}&${queryString}` : `${url}?${queryString}`) : url;

            const res: any = await this.apiClient.interMicroServiceCall({ method: 'GET', url: finalUrl });
            if (!res?.data?.length)
                return resolve('');
            resolve(`${key} in(${res?.data?.join(',')})`);
        })
    }
    infraVenueFilter = (venueIds: number[] | string) => {
        const _venueIds = Array.isArray(venueIds) ? venueIds : Util.toArray(venueIds);
        if (!_venueIds?.length) {
            return '';
        }
        return `infras.venue_id in(${_venueIds.join(',')})`
    }
    infraIdsFilter = (infraIds: number[] | string) => {
        const _infraIds = Array.isArray(infraIds) ? infraIds : Util.toArray(infraIds);
        if (!_infraIds?.length) {
            return '';
        }
        return `infras.infra_item_id in(${_infraIds.join(',')})`
    }
    macAddressFilter = (macAddress: string[] | string) => {
        const _macAddress = Array.isArray(macAddress) ? macAddress : Util.toArray(macAddress, false, true);
        if (!_macAddress?.length) {
            return '';
        }
        return `mac_address in(${_macAddress.map((it: any) => `'${it.replace(/\:/g, '')}'`).join(',')})`
    }
    statusFilter = (status: string[] | string) => {
        const _status = Array.isArray(status) ? status : Util.toArray(status, false, true);
        if (!_status?.length) {
            return '';
        }
        const _status_without_disable = _status.filter((it: string) => it != 'disabled')
        const _status_with_disable = _status.filter((it: string) => it == 'disabled')

        const arr = []
        if (_status_without_disable.length) {
            arr.push(`(status in(${_status.map((it: string) => it == 'online' ? "'connected'" : (it == 'offline' ? "'disconnected'" : (it == '3rd party' ? "'demo'" : `'${it}'`)))}) and enabled = true)`)
        }
        if (_status_with_disable.length) {
            arr.push(`enabled = false`)
        }
        if (arr.length == 2) {
            return `(${arr.join(' or ')})`
        }
        return arr.join(' or ')

    }
    infraTypeFilter = (infraType: number[] | string) => {
        const _infraType = Array.isArray(infraType) ? infraType : Util.toArray(infraType);
        if (!_infraType?.length) {
            return '';
        }
        return `infra_type_id in(${_infraType.join(',')})`

    }
    infraCategoryFilter = (infraCategory: string) => {
        if (infraCategory == 'AP') {
            return 'infra_category = 1'
        } else if (infraCategory == 'SWITCH') {
            return 'infra_category = 2'
        }
        return ''
    }
    taskFilter = (tasks: string[] | string) => {
        const _tasks = Array.isArray(tasks) ? tasks : Util.toArray(tasks, false, true);
        if (!_tasks?.length) {
            return '';
        }
        const taskDesc: { [attribute: string]: string } = {
            'initialized': 'initialized = true',
            'installed': 'installed = true',
            'photos': 'photos = true',
            'validated': 'validated = true',
            'not initialized': 'initialized = false',
            'not installed': 'installed = false',
            'no photos': 'photos = false',
            'not validated': 'validated = false',
        }
        const query = _tasks.reduce((acc: string[], task: string) => {
            const value = taskDesc[task];
            if (value)
                acc.push(value);
            return acc;
        }, []).join(' or ');
        return query ? `(${query})` : '';
    }
    infraOperationFilter = (operations: string[] | string): string => {
        const _operations = Array.isArray(operations) ? operations : Util.toArray(operations, false, true);
        if (!_operations?.length) {
            return '';
        }
        const query = ['ticket', 'alarm', 'notification']
            .filter((it: string) => _operations.includes(it))
            .map((it: string) => `'${it}'`)
            .join(' ,');
        return query ? `(count(alert.id) filter (where alert.alert_type in(${query})) > 0)` : '';
    }
    infraQuickFilter = (filter: string) => {
        switch (filter) {
            case 'Issues':
                return `count(alert.id) filter (where alert.alert_type = 'alarm') > 0`;
            case 'Offline':
                return "status = 'disconnected' and enabled = true"
            case 'Online':
                return "status = 'connected' and enabled = true"
            case 'Not Installed':
                return "installed = false"
            case 'Installed':
                return "installed = true"    
            case 'No Photos':
                return "photos = false"
            case 'Not Initialized':
                return "initialized = false"
            case 'Not Validated':
                return "validated = false"
            case 'Shell':
                return "status = 'shell' and enabled = true"
            case 'Pending':
                return "status = 'pending' and enabled = true"    
            default:
        }
        return '';
    }
    infraScheduleFilter = async (search: string, orgId: number): Promise<string> => {
        return new Promise(async (resolve, reject) => {
            if (!search)
                return resolve('ignore');

            if (search.includes('scheduleid') && /\d/.test(search)) {
                var scheduleId: any
                if (search.includes('venues')) {
                    var schedule = search.split('venues:')[0]
                    scheduleId = schedule.match(/\d/g);
                } else {
                    scheduleId = search.match(/\d/g);
                }
                scheduleId = scheduleId.join("");
                var venueIds = search?.split('venues:')[1];
                var venueArr: any = [];
                if (venueIds != undefined) {
                    venueArr = venueIds.split(',').map(function (el: any) { return +el; });
                }
                var url = `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${orgId}/infras?scheduleId=${scheduleId}`
                if (search.includes('schedulestatus') && search.includes('failed')) {
                    url = `${process.env.FIRMWARE_URL}/firmware/upgrade/org/${orgId}/infras?scheduleId=${scheduleId}&&status=Failed`
                }

                let infrasScheduledRes = await this.apiClient.interMicroServiceCall({ method: 'GET', url })
                if (infrasScheduledRes?.data?.length != 0) {
                    if (venueArr?.length > 0)
                        return resolve(` infras.infra_item_id in (${infrasScheduledRes?.data?.join()}) and infras.venue_id in (${venueArr?.join()})`);
                    return resolve(` infras.infra_item_id in (${infrasScheduledRes?.data?.join()})`);

                } else if (infrasScheduledRes?.data?.length == 0) {
                    return resolve('');
                }
            } else if (search.includes('venues') && search.includes('infras') && /\d/.test(search)) {
                var infraIds = search.split('infras:')[1]
                var venueIds = search.split('infras:')[0]
                venueIds = venueIds.split('venues:')[1];
                const filter = [];
                if (venueIds?.trim() && venueIds?.length > 0) {
                    filter.push(`infras.venue_id in (${venueIds})`)
                }
                if (infraIds?.trim() && infraIds?.length > 0) {
                    filter.push(`infras.infra_item_id in (${infraIds})`)
                }
                return resolve(filter.join(' and ') ?? 'ignore')
            }
            return resolve('ignore');
        })

    }
    infraSearchFilter = (search: string, columns: string[]): string => {
        if (!search) return '';
        const searchFilterInfra: string[] = [`infra_display_name ilike '%${search}%'`, `type ilike '%${search}%'`, `infra_type ilike '%${search}%'`];
        if (columns.includes('Status')) {
            if ('online'.includes(search)) {
                searchFilterInfra.push(`(status = 'connected' and enabled = true)`)
            }
            if ('3rd party'.includes(search)) {
                searchFilterInfra.push(`(status = 'demo' and enabled = true)`)
            }
            if ('offline'.includes(search)) {
                searchFilterInfra.push(`(status = 'disconnected' and enabled = true)`)
            }
            if ('pending'.includes(search)) {
                searchFilterInfra.push(`(status = 'pending' and enabled = true)`)
            }
            if ('shell'.includes(search)) {
                searchFilterInfra.push(`(status = 'shell' and enabled = true)`)
            }
        }

        if (columns.includes('MAC Address')) {
            searchFilterInfra.push(`mac_address ilike '%${search.replace(/\:/g, '')}%'`)
        }
        if (columns.includes('Room')) {
            searchFilterInfra.push(`room ilike '%${search}%'`)
        }
        if (columns.includes('Location')) {
            searchFilterInfra.push(`location ilike '%${search}%'`)
        }
        if (columns.includes('Private IP')) {
            searchFilterInfra.push(`private_ip ilike '%${search}%'`)
        }
        if (columns.includes('Public IP')) {
            searchFilterInfra.push(`public_ip ilike '%${search}%'`)
        }
        if (columns.includes('AP Profile')) {
            searchFilterInfra.push(`ap_profile ilike '%${search}%'`)
        }
        if (columns.includes('Switch Profile')) {
            searchFilterInfra.push(`switch_profile ilike '%${search}%'`)
        }
        if (columns.includes('RF Profile')) {
            searchFilterInfra.push(`rf_profile ilike '%${search}%'`)
        }
        if (columns.includes('Radio 2G')) {
            searchFilterInfra.push(`(radio_2g->>'tx_power')::text ilike '%${search}%'`)
            searchFilterInfra.push(`(radio_2g->>'channel')::text ilike '%${search}%'`)
            searchFilterInfra.push(`(radio_2g->>'channel_width')::text ilike '%${search}%'`)
        }
        if (columns.includes('Radio 5G')) {
            searchFilterInfra.push(`(radio_5g->>'tx_power')::text ilike '%${search}%'`)
            searchFilterInfra.push(`(radio_5g->>'channel')::text ilike '%${search}%'`)
            searchFilterInfra.push(`(radio_5g->>'channel_width')::text ilike '%${search}%'`)
        }
        if (columns.includes('Radio 6G')) {
            searchFilterInfra.push(`(radio_6g->>'tx_power')::text ilike '%${search}%'`)
            searchFilterInfra.push(`(radio_6g->>'channel')::text ilike '%${search}%'`)
            searchFilterInfra.push(`(radio_6g->>'channel_width')::text ilike '%${search}%'`)
        }
        if (columns.includes('Serial Number')) {
            searchFilterInfra.push(`serial_number ilike '%${search}%'`)
        }
        if (columns.includes('Asset Tag')) {
            searchFilterInfra.push(`asset_tag ilike '%${search}%'`)
        }
        if (columns.includes('Venue')) {
            searchFilterInfra.push(`venue_name ilike '%${search}%'`)
        }
        if (columns.includes('Organization-Venue')) {
            searchFilterInfra.push(`venue_name ilike '%${search}%'`)
            searchFilterInfra.push(`org_name ilike '%${search}%'`)
        }
        if(columns.includes('DHCP VSI')){
            searchFilterInfra.push(`dhcp_vsi->>'value' ilike '%${search}%'`)
        }
        return `(${searchFilterInfra.join(' or ')})`
    }

    fetchData(data: any, fields: { billingMode?: boolean, traffic?: boolean, clients?: boolean, ticket?: boolean, infraFirmware?: boolean, connectivity: boolean, temperature?: boolean, statistics?: boolean, venueOpts?: boolean, configuration?: boolean, speed?: boolean, connectedTo?: boolean, clientsCount?: boolean }, res: { ticketRes?: any, trafficResInfra?: any, clientResInfra?: any, firmwareInfraRes?: any, connectivityRes: any, temperatureRes?: any, statisticsRes?: any, venueOptsRes?: any, speedRes?: any, connectedToRes?: any, clientsCountRes?: any }) {
        const { traffic, clients, ticket, infraFirmware, connectivity, temperature, statistics, venueOpts, configuration, speed, connectedTo, clientsCount } = fields;
        const { ticketRes, trafficResInfra, clientResInfra, firmwareInfraRes, connectivityRes, temperatureRes, statisticsRes, venueOptsRes, speedRes, connectedToRes, clientsCountRes } = res;
        return data.map((item: any) => {

            if (item.infraItemId) {
                if (infraFirmware && firmwareInfraRes) {
                    let firmwareItem = firmwareInfraRes[item?.infraItemId] || {};
                    if(firmwareItem){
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

                if (configuration) {
                    item.configuration = {
                        'status': item.configStatus,
                        'lastUpdatedAt': item.configStatusUpdatedAt
                    };
                    delete item.configStatus;
                    delete item.configStatusUpdatedAt;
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

                if (statistics) {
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
                return item;
            } else if (item.venueId) {
                if (ticket && ticketRes) {
                    for (let i = 0; i < ticketRes?.length; i++) {
                        if (ticketRes[i]?.venueId == item.venueId) {
                            item['tickets'] = ticketRes[i]?.tickets;
                        }
                    }
                }
                if (venueOpts && venueOptsRes) {
                    const venueOpt = venueOptsRes.find((opt: any) => opt.venueId === item.venueId);
                    if (venueOpt) {
                        item = {...item, ...venueOpt};
                    }
                }
            }
            return item;

        })
    }

    /**
     * Essential fields required for infrastructure entities.
     * 
     * @description
     * This array defines the minimum set of database fields that should always be included
     * when querying infrastructure data. These fields represent the core attributes needed
     * for basic infrastructure entity representation.
     */
    public readonly InfraEssentialFields: string[] = ['infra_item_id', 'org_id', 'venue_id', 'infra_display_name', 'infra_category', 'type', 'infra_type_id', 'source_id', 'enabled','infra_type'];

    /**
     * Quick filter options available in the infrastructure data table UI.
     * 
     * @description
     * This array defines all the possible quick filter count options that users can
     * select in the infrastructure data table. Each option allows users to quickly
     * filter the table to show infrastructure items matching specific criteria.
     * 
     * These filters provide both count displays (showing how many items match each criteria)
     * and filtering functionality when a user clicks on one of these options.
     * 
     * @example
     * - 'all' - Total count of all infrastructure items
     * - 'issues' - Items with active issues/alarms
     * - 'offline' - Items that are currently offline
     * - 'online' - Items that are currently online
     * - 'not_initialized' - Items that haven't been initialized
     * - 'not_installed' - Items that haven't been installed
     * - 'no_photos' - Items without photos
     * - 'not_validated' - Items that haven't been validated
     */
    public readonly InfraQuickFilterFields: string[] = ['all', 'issues', 'offline', 'online', 'not_initialized', 'not_installed', 'installed_count', 'no_photos', 'not_validated', 'shell', 'pending'];

    /**
     * Maps field names to SQL aggregation expressions for infrastructure reporting.
     * 
     * @description
     * This mapping provides SQL expressions for creating summary views and aggregated statistics
     * of infrastructure data. It includes expressions for counting items by status, counting
     * alerts by type, and other metrics useful for dashboards and reporting.
     * 
     * Each key is a field name, and each value is a SQL expression that typically includes
     * aggregation functions like COUNT with appropriate filters and aliases.
     * 
     * @example Usage Example
     * ```typescript
     * // Select active infrastructure items for a specific organization with counts
     * const orgId = 123;
     * 
     * // Building the query using InfraAggregationMap
     * const query = `
     *   SELECT 
     *     infra_item_id,
     *     infra_display_name,
     *     status,
     *     ${this.InfraAggregationMap['online']},
     *     ${this.InfraAggregationMap['offline']}
     *   FROM infrastructure
     *   WHERE is_active = true AND org_id = ${orgId}
     *   GROUP BY infra_item_id, infra_display_name, status
     * `;
     * 
     * console.log(query);
     * // Console output would show the exact SQL query:
     * // SELECT 
     * //   infra_item_id,
     * //   infra_display_name,
     * //   status,
     * //   count(distinct infra_item_id) filter (where status = 'connected' and enabled = true)::integer as online,
     * //   count(distinct infra_item_id) filter (where status = 'disconnected' and enabled = true)::integer as offline
     * // FROM infrastructure
     * // WHERE is_active = true AND org_id = 123
     * // GROUP BY infra_item_id, infra_display_name, status
     * ```
     * */
    public readonly InfraAggregationMap: object = {
        'venue_id': 'infras.venue_id',
        'org_id': 'infras.org_id',
        'infra_category': 'infras.infra_category',
        'infra_type_id': 'infras.infra_type_id',
        'sku_name': 'infra_type.sku_name',
        'ticket': `count(distinct alert.id) filter (where alert.alert_type = 'ticket')::integer as ticket`,
        'alarm': `count(distinct alert.id) filter (where alert.alert_type = 'alarm')::integer as alarm`,
        'notification': `count(distinct alert.id) filter (where alert.alert_type = 'notification')::integer as notification`,

        'all': 'count(distinct infra_item_id):: integer as all',
        'issues': `count(distinct infra_item_id) filter (where alert.alert_type = 'alarm')::integer as issues`,
        'offline': `count(distinct infra_item_id) filter (where status = 'disconnected' and enabled = true)::integer as offline`,
        'online': `count(distinct infra_item_id) filter (where status = 'connected' and enabled = true)::integer as online`,
        'not_initialized': `count(distinct infra_item_id) filter (where initialized = false)::integer as not_initialized`,
        'not_installed': `count(distinct infra_item_id) filter (where installed = false)::integer as not_installed`,
        'installed_count': `count(distinct infra_item_id) filter (where installed = true)::integer as installed_count`,
        'no_photos': `count(distinct infra_item_id) filter (where photos = false)::integer as no_photos`,
        'not_validated': `count(distinct infra_item_id) filter (where validated = false)::integer as not_validated`,
        'zone': `case when count(distinct alert.id) filter (where alert.alert_impact = 2 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.RED_ZONE}' else case when count(distinct alert.id) filter (where alert.alert_impact = 1 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.ORANGE_ZONE}' else case when count(distinct alert.id) filter (where alert.alert_impact = 0 and alert.alert_type = 'alarm')::integer > 0 then '${CONSTANT.ALARM_ZONE.YELLOW_ZONE}' else '${CONSTANT.ALARM_ZONE.GREEN_ZONE}' end end end zone`,
        'highlighted': `true as highlighted`,
        'shell': `count(distinct infra_item_id) filter (where status = 'shell' and enabled = true)::integer as shell`,
        'pending': `count(distinct infra_item_id) filter (where status = 'pending' and enabled = true)::integer as pending`,

    }

    /**
     * Maps infrastructure database column names to their SQL alias expressions.
     * 
     * @description
     * This mapping provides SQL column expressions that transform snake_case database
     * column names to camelCase JSON property names using SQL's "as" keyword.
     * It's primarily used when building SELECT statements for infrastructure queries.
     * 
     * Note that this map only includes columns that need camelCase conversion. Simple column
     * names like 'status', 'type', 'enabled', etc. are not included as they can be used
     * directly in queries without aliasing.
     * 
     * @example Basic Usage
     * ```typescript
     * // Get the aliased column expression for a specific field
     * const macAddressField = this.InfraColumnAliasMap['mac_address'];
     * console.log(macAddressField); // Output: 'mac_address as "macAddress"'
     * 
     * // Use in a SELECT statement
     * const query = `SELECT ${macAddressField} FROM infrastructure WHERE venue_id = 123`;
     * // Result: 'SELECT mac_address as "macAddress" FROM infrastructure WHERE venue_id = 123'
     * ```
     * 
     * @example Building a Query with Multiple Fields
     * ```typescript
     * // Select multiple infrastructure fields with proper aliases
     * const fieldsToSelect = ['infra_item_id', 'infra_display_name', 'mac_address'];
     * 
     * const selectClause = fieldsToSelect
     *   .map(field => this.InfraColumnAliasMap[field])
     *   .join(', ');
     *   
     * const query = `SELECT ${selectClause} FROM infrastructure`;
     * // Result: 'SELECT infra_item_id as "infraItemId", infra_display_name as "infraName", 
     * //         mac_address as "macAddress" FROM infrastructure'
     * ```
     * 
     * @example Dynamic Query Building
     * ```typescript
     * // Build a query based on user-selected columns
     * function buildInfrastructureQuery(selectedColumns: string[], venueId: number) {
     *   const validColumns = [];
     *   
     *   selectedColumns.forEach(col => {
     *     // For columns that need aliasing (snake_case to camelCase)
     *     if (col in this.InfraColumnAliasMap) {
     *       validColumns.push(this.InfraColumnAliasMap[col]);
     *     }
     *     // For simple columns that can be used directly
     *     else if (['status', 'type', 'enabled'].includes(col)) {
     *       validColumns.push(col);
     *     }
     *   });
     *     
     *   if (validColumns.length === 0) {
     *     // Default to ID and name if no valid columns selected
     *     return `SELECT ${this.InfraColumnAliasMap['infra_item_id']}, 
     *            ${this.InfraColumnAliasMap['infra_display_name']} 
     *            FROM infrastructure WHERE venue_id = ${venueId}`;
     *   }
     *   
     *   return `SELECT ${validColumns.join(', ')} 
     *          FROM infrastructure WHERE venue_id = ${venueId}`;
     * }
     * ```
     * 
     * @example Mixing Direct Columns and Aliased Columns
     * ```typescript
     * // Combine both direct columns and columns that need aliasing
     * const directColumns = ['status', 'type', 'enabled'];
     * const aliasedColumns = ['infra_item_id', 'mac_address', 'venue_id'].map(
     *   col => this.InfraColumnAliasMap[col]
     * );
     * 
     * const allColumns = [...directColumns, ...aliasedColumns];
     * const query = `SELECT ${allColumns.join(', ')} FROM infrastructure`;
     * 
     * // Result: 'SELECT status, type, enabled, infra_item_id as "infraItemId", 
     * //         mac_address as "macAddress", venue_id as "venueId" FROM infrastructure'
     * ```
     */
    public readonly InfraColumnAliasMap: object = {
        'infra_item_id': 'infra_item_id as "infraItemId"',
        'venue_id': 'venue_id as "venueId"',
        'org_id': 'org_id as "orgId"',
        'infra_type': 'infra_type as "model"',
        'infra_display_name': 'infra_display_name as "infraName"',
        'mac_address': 'mac_address as "macAddress"',
        'infra_category': 'infra_category as "infraCategory"',
        'infra_type_id': 'infra_type_id as "infraTypeId"',
        'sku_name': 'sku_name as "skuName"', 
        'prepaidUsage': 'prepaidUsage',
        'source_id': 'source_id as "sourceId"',
        'last_status_at': 'last_status_at as "lastStatusAt"',
        'uptime_reported': 'uptime_reported as "uptimeReported"',
        'last_disconnected_at': 'last_disconnected_at as "lastDisconnectedAt"',
        'speed_test_result': 'speed_test_result as "speedTestResult"',
        'first_connected_at': 'first_connected_at as "firstConnectedAt"',
        'private_ip': 'private_ip as "privateIP"',
        'public_ip': 'public_ip as "publicIP"',
        'ap_profile': 'ap_profile as "apProfile"',
        'ap_profile_id': 'ap_profile_id as "apProfileId"',
        'switch_profile': 'switch_profile as "switchProfile"',
        'switch_profile_id': 'switch_profile_id as "switchProfileId"',
        'rf_profile': 'rf_profile as "rfProfile"',
        'rf_profile_id': 'rf_profile_id as "rfProfileId"',
        'radio_2g': 'radio_2g as "radio2G"',
        'radio_5g': 'radio_5g as "radio5G"',
        'radio_6g': 'radio_6g as "radio6G"',
        'serial_number': 'serial_number as "serialNumber"',
        'asset_tag': 'asset_tag as "assetTag"',
        'ticket': `ticket as "optTicketCount"`,
        'alarm': `alarm as "optAlarmCount"`,
        'notification': `notification as "optScheduleCount"`,
        'venue_name': 'venue_name as "venueName"',
        'venue_type': 'venue_type as "venueType"',
        'org_name': 'org_name as "orgName"',
        'org_type_id': 'org_type_id as "orgTypeId"',
        'dhcp_vsi': 'dhcp_vsi as "dhcpVSI"',
        'created_at': 'created_at as "createdAt"',

        'all': '"all"',
        'not_initialized': 'not_initialized as "notInitialized"',
        'not_installed': 'not_installed as "notInstalled"',
        'installed_count': 'installed_count as "installed"',
        'no_photos': 'no_photos as "noPhotos"',
        'not_validated': 'not_validated as "notValidated"',
        'config_status': `config_status as "configStatus"`,
        'config_status_updated_at': `config_status_updated_at as "configStatusUpdatedAt"`,

    }

    /**
     * @description
     * This mapping translates user-facing attribute names to their corresponding database column names.
     * It serves as a critical layer of abstraction between the UI/API and the underlying database schema.
     * 
     * Each key represents a user-friendly attribute name (e.g., 'Status', 'MAC Address'),
     * while the corresponding value is an array of database column names that store this information.
     * 
     * The map is implemented as a Proxy to gracefully handle missing attributes by returning
     * an empty array instead of throwing errors, making it safe to use in dynamic queries.
     * 
     * This design pattern allows for:
     * 1. Decoupling UI/API terminology from database schema
     * 2. Supporting multiple database columns for a single logical attribute
     * 3. Centralizing column mapping logic for infrastructure entities
     * 4. Enabling safe dynamic query building without runtime errors
     * 
     * @example Success Scenarios
     * ```typescript
     * // 1. Basic attribute lookup for Infrastructure table columns
     * const statusColumns = this.InfraAttrColumnMap['Status'];
     * console.log(statusColumns);  // Output: ['status']
     * 
     * // 2. Building SELECT clause for Infrastructure query
     * const selectedFields = ['Status', 'MAC Address', 'Room'];
     * const selectColumns = [];
     * 
     * selectedFields.forEach(field => {
     *   const columns = this.InfraAttrColumnMap[field];
     *   columns.forEach(column => {
     *     selectColumns.push(column);
     *   });
     * });
     * 
     * const selectClause = `SELECT ${selectColumns.join(', ')} FROM infrastructure`;
     * console.log(selectClause);  // Output: "SELECT status, mac_address, room FROM infrastructure"
     * 
     * // 3. Creating WHERE conditions for Infrastructure filtering
     * const macAddress = '00:11:22:33:44:55';
     * const macColumns = this.InfraAttrColumnMap['MAC Address'];
     * 
     * if (macColumns.length > 0) {
     *   const whereClause = `WHERE ${macColumns[0]} = '${macAddress}'`;
     *   console.log(whereClause);  // Output: "WHERE mac_address = '00:11:22:33:44:55'"
     * }
     * 
     * // 4. Checking if a specific attribute is available for filtering
     * const hasLocationAttribute = this.InfraAttrColumnMap['Location'].length > 0;
     * console.log(hasLocationAttribute);  // Output: true
     * ```
     * 
     * @example Failure Handling
     * ```typescript
     * // 1. Handling non-existent Infrastructure attributes gracefully
     * const unknownColumns = this.InfraAttrColumnMap['Unknown-Attribute'];
     * console.log(unknownColumns);  // Output: []
     * 
     * // 2. Safely building Infrastructure queries with user-provided attributes
     * function buildInfraQuery(userSelectedAttributes: string[]) {
     *   const validColumns = [];
     *   
     *   userSelectedAttributes.forEach(attr => {
     *     const columns = this.InfraAttrColumnMap[attr];
     *     if (columns.length > 0) {
     *       validColumns.push(...columns);
     *     }
     *   });
     *   
     *   if (validColumns.length === 0) {
     *     // Fallback to default columns if no valid attributes were found
     *     return `SELECT infra_item_id, infra_display_name FROM infrastructure`;
     *   }
     *   
     *   return `SELECT ${validColumns.join(', ')} FROM infrastructure`;
     * }
     * 
     * // Query with invalid attribute still works by ignoring it
     * const query = buildInfraQuery(['Status', 'NonExistentAttribute']);
     * console.log(query);  // Output: "SELECT status FROM infrastructure"
     * ```
     */
    public readonly InfraAttrColumnMap: { [attribute: string]: string[] } = (() => {
        const key_value = {
            // Status of the infrastructure, e.g., connected, disconnected
            'Status': ['status'],
    
            // Uptime information, including last status and reported uptime
            'UpTime': ['last_status_at', 'uptime_reported', 'last_disconnected_at'],
    
            // Room information associated with the infrastructure
            'Room': ['room'],
    
            // Location details of the infrastructure
            'Location': ['location'],
    
            // Private IP address of the infrastructure
            'Private IP': ['private_ip'],
    
            // Public IP address of the infrastructure
            'Public IP': ['public_ip'],
    
            // Access Point profile and its ID
            'AP Profile': ['ap_profile', 'ap_profile_id'],
    
            // Switch profile and its ID
            'Switch Profile': ['switch_profile', 'switch_profile_id'],
    
            // RF (Radio Frequency) profile and its ID
            'RF Profile': ['rf_profile', 'rf_profile_id'],
    
            // MAC address of the infrastructure
            'MAC Address': ['mac_address'],
    
            // Various task statuses related to the infrastructure
            'Tasks': ['initialized', 'installed', 'photos', 'validated', 'speed_test_result', 'first_connected_at'],
    
            // Speed test results
            'Speedtest': ['speed_test_result'],
    
            // Radio 2G configuration details
            'Radio 2G': ['radio_2g'],
    
            // Radio 5G configuration details
            'Radio 5G': ['radio_5g'],
    
            // Radio 6G configuration details
            'Radio 6G': ['radio_6g'],
    
            // Serial number of the infrastructure
            'Serial Number': ['serial_number'],
    
            // Asset tag associated with the infrastructure
            'Asset Tag': ['asset_tag'],
    
            // Operations related to tickets, alarms, notifications, and zones
            'Operations': ['ticket', 'alarm', 'notification', 'zone'],
    
            // Traffic-related information, including MAC address and status
            'Traffic': ['mac_address', 'status'],
    
            // Client-related information, including MAC address and status
            'Clients': ['mac_address', 'status'],
    
            // Venue information, including name and type
            'Venue': ['venue_name', 'venue_type'],
    
            // Organization and venue information, including names and types
            'Organization-Venue': ['org_name', 'venue_name', 'org_type_id', 'venue_type'],

            'Provisioned': ['provisioned'],
            'DHCP VSI': ['dhcp_vsi'],
            'Connectivity': ['mac_address', 'status'],
            'CreatedAt': ['created_at'],
            'Configuration': ['config_status', 'config_status_updated_at']
        };
    
        // Create and return a Proxy to handle missing attributes gracefully
        return new Proxy<{ [attribute: string]: string[] }>(key_value, {
            get: (obj: { [attribute: string]: string[] }, prop: string): string[] => {
                return (prop in obj ? obj[prop] : []) as string[];
            }
        });
    })();

    /**
     * A comprehensive mapping of infrastructure attributes to their corresponding SQL sort expressions.
     * 
     * @description
     * This property provides a robust and flexible mechanism for generating SQL sorting expressions 
     * across various infrastructure data attributes. It leverages a Proxy to ensure type-safe 
     * and graceful handling of sorting requirements.
     * 
     * @key_features
     * - Dynamic SQL expression generation for infrastructure sorting
     * - Intelligent fallback to 'Name' sorting for undefined attributes
     * - Supports complex, custom sorting logic for different attribute types
     * - Immutable and type-safe implementation
     * 
     * @usage_examples
     * ```typescript
     * // Basic usage: Get sort expression for a specific attribute
     * const statusSortExpression = InfraSortColumnMap['Status']
     * // Returns: 
     * // [
     * //   `case when enabled = false then 'Disabled' 
     * //     when status = 'connected' then 'Online' 
     * //     when status = 'disconnected' then 'Offline' 
     * //     when status = 'pending' then 'Pending' 
     * //     when status = 'demo' then '3rd Party' end`
     * // ]
     * 
     * // Fallback to default 'Name' sorting for unknown attributes
     * const unknownAttributeSortExpression = InfraSortColumnMap['UnknownAttribute']
     * // Returns: ['lower(infra_display_name)'] 
     * ```
     * @remarks
     * - Supports lowercased sorting for text-based attributes
     * - Implements custom sorting logic for status and complex attributes
     * - Provides consistent sorting behavior across the infrastructure grid
     * 
     * @returns {string[]} An array of SQL sort expressions for the given attribute
     */
    public readonly InfraSortColumnMap: { [attribute: string]: string[] } = (() => {
        // Key-value mapping of attributes to SQL sort expressions
        const key_value: { [attribute: string]: string[] } = {
            // Sort by the lowercased infrastructure display name
            'Name': ['lower(infra_display_name)'],

            // Sort by status with custom ordering for different statuses
            'Status': [
                `case when enabled = false then 'Disabled' 
                    when status = 'connected' then 'Online' 
                    when status = 'disconnected' then 'Offline' 
                    when status = 'pending' then 'Pending' 
                    when status = 'demo' then '3rd Party'
                    when status = 'shell' then 'Shell'
                    end`
            ],

            // Sort by uptime when the status is connected and enabled
            'UpTime': [`CASE WHEN status = 'connected' and enabled = true THEN 1 WHEN status = 'disconnected' and enabled = true THEN 2 ELSE 3 END`,` (case WHEN status = 'connected' and enabled = true THEN uptime_reported end)`,` (case WHEN status = 'disconnected' and enabled = true THEN last_disconnected_at end) `],

            // Sort by the lowercased room name
            'Room': ['lower(room)'],

            // Sort by the lowercased location name
            'Location': ['lower(location)'],

            // Sort by private IP address using inet type
            'Private IP': ['inet(private_ip)'],

            // Sort by public IP address using inet type
            'Public IP': ['inet(public_ip)'],

            // Sort by the lowercased AP profile name
            'AP Profile': ['lower(ap_profile)'],

            // Sort by the lowercased switch profile name
            'Switch Profile': ['lower(switch_profile)'],

            // Sort by the lowercased RF profile name
            'RF Profile': ['lower(rf_profile)'],

            // Sort by the lowercased MAC address
            'MAC Address': ['lower(mac_address)'],

            // Sort by the lowercased serial number
            'Serial Number': ['lower(serial_number)'],

            // Sort by the lowercased asset tag
            'Asset Tag': ['lower(asset_tag)'],

            // Sort by the lowercased venue name
            'Venue': ['lower(venue_name)'],

            // Sort by the lowercased organization and venue names
            'Organization-Venue': ['lower(org_name)', 'lower(venue_name)'],

            // Sort by the lowercased type
            'Type': ['lower(type)'],

            // Sort by the lowercased model type
            'Model': ['lower(infra_type)'],

            'Provisioned': ['provisioned'],
            'DHCP VSI': ["dhcp_vsi->>'value'"],
            'CreatedAt': ['created_at'],
        };

        // Create and return a Proxy to handle missing attributes gracefully
        return new Proxy<{ [attribute: string]: string[] }>(key_value, {
            get: (obj: { [attribute: string]: string[] }, prop: string): string[] => {
                // Return 'Name' sort expression by default for unknown attributes
                return (prop in obj ? obj[prop] : obj['Name']) as string[];
            }
        });
    })();

    /**
     * Build the infra SQL ORDER BY expression for a given orderBy key.
     *
     * Mirrors the venue Firmware-sort pattern: when `orderBy == 'Firmware'`, fetches
     * the firmware-service-sorted infra id list and returns a
     * `case when ... array_position(...) nulls last` expression. Otherwise delegates
     * to `InfraSortColumnMap`. The caller's `order` variable is not mutated — the
     * returned string already embeds any direction needed.
     */
    public async resolveInfraOrderQuery(params: {
        orderBy: string,
        order: string,
        columns?: string[],
        orgId?: number | string,
        venueId?: number | string,
    }): Promise<string> {
        let { orderBy, order, columns, orgId, venueId } = params;

        if (orderBy == 'Firmware' && columns?.includes('Firmware')) {
            const scopeParam = venueId ? `venueId=${venueId}` : `orgId=${orgId}`;
            const infraFwOrder: any = await this.apiClient.interMicroServiceCall({
                method: 'GET',
                url: `${process.env.FIRMWARE_URL}/firmware/version/sort?${scopeParam}&order=${order}&sortInfra=true`,
            });
            if (infraFwOrder?.data?.length) {
                const fwOrderList = infraFwOrder.data;
                return `case when infra_item_id = any(ARRAY[${fwOrderList}]) then 0 else 1 end, array_position(ARRAY[${fwOrderList}], infra_item_id) nulls last`;
            }
            orderBy = 'Name';
        }

        return this.InfraSortColumnMap[orderBy]
            .map((field: string, index: number) => {
                if (orderBy != 'UpTime') {
                    return `${field} ${order}`;
                }
                if (index == 0) {
                    return `${field} asc`;
                } else if (index == 1) {
                    return `${field} ${order} nulls last`;
                }
                return `${field} ${order.toLowerCase() == 'asc' ? 'desc' : 'asc'}`;
            }).join(', ');
    }

}