/*
- Telemtery Infra APIs
*/
import { BindingScope, inject, injectable } from '@loopback/core';
import { BaseLogger } from '../../../logging';
import { DbDataSource } from '../../../datasources';
import { ClientFieldSelector } from './client-field-selector';

@injectable({ scope: BindingScope.SINGLETON })
export class InfraClientFlatGrid extends BaseLogger {
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
        @inject("services.client-field-selector") private clientFieldSelector: ClientFieldSelector,
    ) {
        super({ identifier: 'infra-client-flat-grid' })
    }


    async getClients(params: any) {
        const { infraId, orgId, clientStatus, clientType, offset, limit, columns, source, order, orderBy, type, band, ssid, failureReason, search, timezoneOffset, infraCategory, bannedValidationCallback } = params


        const clientRelationJoins = [];
        const clientEssentialFieldsSet = new Set(this.clientFieldSelector.ClientEssentialFields);
        const clientAggregationMap = this.clientFieldSelector.ClientAggregationMap;
        const clientColumnAliasMap = this.clientFieldSelector.ClientColumnAliasMap;
        const clientEnrichedFieldsSet = new Set([...clientEssentialFieldsSet]);
        const clientFilterSet: Set<string> = new Set<string>([`connected_devices.org_id = ${orgId}`]);
        const lookForSwitches = infraCategory == 2 && clientType != 'wireless'


        columns.reduce((acc: string[], column: string) => {
            const columnMapping = this.clientFieldSelector.ClientAttrColumnMap[column];
            if (columnMapping) {
                return acc.concat(columnMapping);
            }
            return acc;
        }, []).forEach(clientEssentialFieldsSet.add, clientEssentialFieldsSet);


        let orderField = (columns?.includes(orderBy) || orderBy == 'Mac') ? orderBy : 'Name'; 
        const orderClientQuery = this.clientFieldSelector.ClientSortColumnMap[orderField]
            .map((field: { value: string, swapOrder?: boolean }) => {
                return orderBy == 'Network' ? `case when ssid = '-' then 1 else 0 end, regexp_replace(lower(ssid), '\\d', '', 'g') ${order} nulls last, nullif(regexp_replace(lower(ssid), '\\D', '', 'g'), '')::int ${order} nulls last` :
                    `${field.value} ${field.swapOrder ? (order == 'DESC' ? 'ASC' : 'DESC') : order} nulls last`
            }).join(', ');
        const offsetLimitQuery = `offset ${offset} limit ${limit}`;

        [
            this.clientFieldSelector.clientStatusFilter(clientStatus),
            this.clientFieldSelector.clientTypeFilter(clientType),
            this.clientFieldSelector.clientTypeFilter(type),
            this.clientFieldSelector.bandFilter(band),
            this.clientFieldSelector.ssidFilter(ssid),
            this.clientFieldSelector.sourceFilter(source)
        ].forEach(clientFilterSet.add, clientFilterSet);
        if (lookForSwitches) {
            clientRelationJoins.push('join infra_cte on(connected_devices.device_serial = infra_cte.mac_address or switches @> infra_cte.ic_switch)');
        } else {
            clientRelationJoins.push('join infra_cte on(connected_devices.device_serial = infra_cte.mac_address)');
        }


        clientRelationJoins.push(`left join userdevice_lookup on (userdevice_lookup.mac = connected_devices.mac and userdevice_lookup.org_id = connected_devices.org_id)`)
      

        clientFilterSet.delete('');
        const infraCTE: string = (() => {
            return `infra_cte as (
                select venue_id, mac_address, infra_item_id, infra_display_name, infra_category 
                ${lookForSwitches ? ", json_build_array(json_build_object('mac_address', mac_address))::jsonb as ic_switch" : ''}
                from public."Infrastructure" where
                infra_item_id = ${infraId} and is_active = true
                )`
        })();

        const searchQuery = this.clientFieldSelector.clientSearchFilter(search, columns, clientStatus, clientType);

        const cteList = [infraCTE];
        clientEssentialFieldsSet.forEach(clientEnrichedFieldsSet.add, clientEnrichedFieldsSet);
        const viewInfraFieldsArr: string[] = this.clientFieldSelector.buildFields(clientEnrichedFieldsSet, clientAggregationMap)
        const selectInfraFieldsArr: string[] = this.clientFieldSelector.buildFields(clientEnrichedFieldsSet, clientColumnAliasMap)

        const mainQuery = `
        with ${cteList.join(',')},
        client_result as (
        select ${viewInfraFieldsArr.join(',\n')} from device_realtime_clients_new connected_devices
        ${clientRelationJoins.join(' ')}
        where ${Array.from(clientFilterSet).join(' and ')}
        )
        select ${selectInfraFieldsArr.join(',\n')} from client_result
        ${searchQuery ? `where ${searchQuery}` : ''}
        order by ${orderClientQuery}
        ${offsetLimitQuery}
        `
        const result = await this.dataSource.execute(mainQuery)
        if (!result.length) {
            return [];
        }

        return this.clientFieldSelector.enrichData(result, { columns, orgId, clientStatus, timezoneOffset, bannedValidationCallback, execute: (query: string, params: any) => this.dataSource.execute(query, params) })
    }
    async getClientsCount(params: any) {
        const { infraId, orgId, clientStatus, clientType, columns, source, type, band, ssid, failureReason, search, timezoneOffset, infraCategory, bannedValidationCallback } = params


        const clientRelationJoins = [];
        const clientEssentialFieldsSet = new Set(this.clientFieldSelector.ClientEssentialFields);
        const clientAggregationMap = this.clientFieldSelector.ClientAggregationMap;
        const clientEnrichedFieldsSet = new Set([...clientEssentialFieldsSet]);
        const clientFilterSet: Set<string> = new Set<string>([`connected_devices.org_id = ${orgId}`]);
        const lookForSwitches = infraCategory == 2 && clientType != 'wireless'


        columns.reduce((acc: string[], column: string) => {
            const columnMapping = this.clientFieldSelector.ClientAttrColumnMap[column];
            if (columnMapping) {
                return acc.concat(columnMapping);
            }
            return acc;
        }, []).forEach(clientEssentialFieldsSet.add, clientEssentialFieldsSet);


        [
            this.clientFieldSelector.clientStatusFilter('all'),
            this.clientFieldSelector.clientTypeFilter(type),
            this.clientFieldSelector.bandFilter(band),
            this.clientFieldSelector.ssidFilter(ssid),
            this.clientFieldSelector.sourceFilter(source)
        ].forEach(clientFilterSet.add, clientFilterSet);

        if (lookForSwitches) {
            clientRelationJoins.push('join infra_cte on(connected_devices.device_serial = infra_cte.mac_address or switches @> infra_cte.ic_switch)');
        } else {
            clientRelationJoins.push('join infra_cte on(connected_devices.device_serial = infra_cte.mac_address)');
        }


        clientRelationJoins.push(`left join userdevice_lookup on (userdevice_lookup.mac = connected_devices.mac and userdevice_lookup.org_id = connected_devices.org_id)`)

        clientFilterSet.delete('');
        const infraCTE: string = (() => {
            return `infra_cte as (
                select venue_id, mac_address, infra_item_id, infra_display_name, infra_category 
                ${lookForSwitches ? ", json_build_array(json_build_object('mac_address', mac_address))::jsonb as ic_switch" : ''}
                from public."Infrastructure" where
                infra_item_id = ${infraId} and is_active = true
                )`
        })();

        const searchQuery = this.clientFieldSelector.clientSearchFilter(search, columns, clientStatus, clientType);

        const cteList = [infraCTE];
        clientEssentialFieldsSet.forEach(clientEnrichedFieldsSet.add, clientEnrichedFieldsSet);
        const viewInfraFieldsArr: string[] = this.clientFieldSelector.buildFields(clientEnrichedFieldsSet, clientAggregationMap)
        const selectCountInfraFieldsArr: string[] = this.clientFieldSelector.buildFields(new Set(this.clientFieldSelector.ClientQuickFilterFields), clientAggregationMap)

        const mainQuery = `
        with ${cteList.join(',')},
        client_result as (
        select ${viewInfraFieldsArr.join(',\n')} from device_realtime_clients_new connected_devices
        ${clientRelationJoins.join(' ')}
        where ${Array.from(clientFilterSet).join(' and ')}
        )
        select ${selectCountInfraFieldsArr.join(',\n')} from client_result
        ${searchQuery ? `where ${searchQuery}` : ''}
        `
        const result = await this.dataSource.execute(mainQuery)
        return {
            "all": result[0] ? result[0]?.all : 0,
            "connected": result[0] ? result[0]?.connected : 0,
            "historical": result[0] ? result[0]?.historical : 0,
            "wired": result[0] ? result[0]?.wired : 0,
            "wireless": result[0] ? result[0]?.wireless : 0,
        }

    }
    async getRejectedClients(params: any) {
        const { infraId, orgId, clientStatus, clientType, offset, limit, columns, source, order, orderBy, type, band, ssid, failureReason, search, timezoneOffset, infraCategory } = params
        if (infraCategory == 2 || source == 'Switch') {
            return [];
        }

        const clientRelationJoins = [];
        const clientEssentialFieldsSet = new Set(this.clientFieldSelector.ClientRejectedEssentialFields);
        const clientAggregationMap = this.clientFieldSelector.ClientRejectedAggregationMap;
        const clientColumnAliasMap = this.clientFieldSelector.ClientColumnAliasMap;
        const clientEnrichedFieldsSet = new Set([...clientEssentialFieldsSet]);
        const clientFilterSet: Set<string> = new Set<string>([`userdevice_events.org_id = ${orgId}`]);


        columns.reduce((acc: string[], column: string) => {
            let columnMapping = this.clientFieldSelector.ClientAttrColumnMap[column];
            if (columnMapping) {
                if(columnMapping?.includes('mpsk_metadata')){
                    columnMapping = columnMapping.filter((key: string) => key !== 'mpsk_metadata');
                }
                return acc.concat(columnMapping);
            }
            return acc;
        }, []).forEach(clientEssentialFieldsSet.add, clientEssentialFieldsSet);

        
        let orderField = (columns?.includes(orderBy) || orderBy == 'Mac') ? orderBy : 'Name'; 
        const orderClientQuery = this.clientFieldSelector.ClientRejectedSortColumnMap[orderField]
            .map((field: { value: string, swapOrder?: boolean }) => `${field.value} ${field.swapOrder ? (order == 'DESC' ? 'ASC' : 'DESC') : order} nulls last`).join(', ');
        const offsetLimitQuery = `offset ${offset} limit ${limit}`;

        [
            this.clientFieldSelector.clientStatusFilter('rejected'),
            this.clientFieldSelector.bandFilter(band),
            this.clientFieldSelector.ssidFilter(ssid),
            this.clientFieldSelector.failerEventFilter(failureReason)
        ].forEach(clientFilterSet.add, clientFilterSet);

        clientRelationJoins.push('join infra_cte on(userdevice_events.device_serial = infra_cte.mac_address)');



        if (!columns?.length || columns.includes('Name')) {
            clientRelationJoins.push(`left join userdevice_lookup on (userdevice_lookup.mac = userdevice_events.mac and userdevice_lookup.org_id = userdevice_events.org_id)`)
        }



        clientFilterSet.delete('');
        const infraCTE: string = (() => {
            return `infra_cte as (
                select venue_id, mac_address, infra_item_id, infra_display_name, infra_category 
                from public."Infrastructure" where
                infra_item_id = ${infraId} and is_active = true
                )`
        })();

        const searchQuery = this.clientFieldSelector.clientSearchFilter(search, columns, clientStatus, clientType);

        const cteList = [infraCTE];
        clientEssentialFieldsSet.forEach(clientEnrichedFieldsSet.add, clientEnrichedFieldsSet);
        const viewInfraFieldsArr: string[] = this.clientFieldSelector.buildFields(clientEnrichedFieldsSet, clientAggregationMap)
        const selectInfraFieldsArr: string[] = this.clientFieldSelector.buildFields(clientEnrichedFieldsSet, clientColumnAliasMap)

        const mainQuery = `
        with ${cteList.join(',')},
        client_result as (
        select 
        distinct on (userdevice_events.mac, userdevice_events.device_serial, userdevice_events.event_type)

        ${viewInfraFieldsArr.join(',\n')} from userdevice_events
        ${clientRelationJoins.join(' ')}
        where ${Array.from(clientFilterSet).join(' and ')}
        ORDER BY userdevice_events.mac, userdevice_events.device_serial, userdevice_events.event_type, s3_status nulls last, timestamp DESC
        )
        select ${selectInfraFieldsArr.join(',\n')} from client_result
        ${searchQuery ? `where ${searchQuery}` : ''}
        order by ${orderClientQuery}
        ${offsetLimitQuery}
        `
        const result = await this.dataSource.execute(mainQuery)
        if (!result.length) {
            return [];
        }
        return this.clientFieldSelector.enrichData(result, { columns, timezoneOffset, rejectedClientCall: true })
    }
    async getRejectedClientsCount(params: any) {
        const { infraId, orgId, clientStatus, clientType, columns, source, band, ssid, failureReason, search, infraCategory } = params
        if (infraCategory == 2 || source == 'Switch') {
            return { failed: 0 };
        }

        const clientRelationJoins = [];
        const clientEssentialFieldsSet = new Set(this.clientFieldSelector.ClientRejectedEssentialFields);
        const clientAggregationMap = this.clientFieldSelector.ClientRejectedAggregationMap;
        const clientEnrichedFieldsSet = new Set([...clientEssentialFieldsSet]);
        const clientFilterSet: Set<string> = new Set<string>([`userdevice_events.org_id = ${orgId}`]);

        columns.reduce((acc: string[], column: string) => {
            let columnMapping = this.clientFieldSelector.ClientAttrColumnMap[column];
            if (columnMapping) {
                if(columnMapping?.includes('mpsk_metadata')){
                    columnMapping = columnMapping.filter((key: string) => key !== 'mpsk_metadata');
                }
                return acc.concat(columnMapping);
            }
            return acc;
        }, []).forEach(clientEssentialFieldsSet.add, clientEssentialFieldsSet);



        [
            this.clientFieldSelector.clientStatusFilter('rejected'),
            this.clientFieldSelector.bandFilter(band),
            this.clientFieldSelector.ssidFilter(ssid),
            this.clientFieldSelector.failerEventFilter(failureReason)
        ].forEach(clientFilterSet.add, clientFilterSet);
        clientRelationJoins.push('join infra_cte on(userdevice_events.device_serial = infra_cte.mac_address)');



        if (!columns?.length || columns.includes('Name')) {
            clientRelationJoins.push(`left join userdevice_lookup on (userdevice_lookup.mac = userdevice_events.mac and userdevice_lookup.org_id = userdevice_events.org_id)`)
        }


        clientFilterSet.delete('');
        const infraCTE: string = (() => {
            return `infra_cte as (
                select venue_id, mac_address, infra_item_id, infra_display_name, infra_category 
                from public."Infrastructure" where
                infra_item_id = ${infraId} and is_active = true
                )`
        })();

        const searchQuery = this.clientFieldSelector.clientSearchFilter(search, columns, clientStatus, clientType);

        const cteList = [infraCTE];
        clientEssentialFieldsSet.forEach(clientEnrichedFieldsSet.add, clientEnrichedFieldsSet);
        const viewInfraFieldsArr: string[] = this.clientFieldSelector.buildFields(clientEnrichedFieldsSet, clientAggregationMap)

        const mainQuery = `
        with ${cteList.join(',')},
        client_result as (
        select 
        distinct on (userdevice_events.mac, userdevice_events.device_serial, userdevice_events.event_type)

        ${viewInfraFieldsArr.join(',\n')} from userdevice_events
        ${clientRelationJoins.join(' ')}
        where ${Array.from(clientFilterSet).join(' and ')}
        ORDER BY userdevice_events.mac, userdevice_events.device_serial, userdevice_events.event_type, s3_status nulls last, timestamp DESC
        )
        select count(*)::integer as failed from client_result
        ${searchQuery ? `where ${searchQuery}` : ''}
        `
        const result = await this.dataSource.execute(mainQuery)

        return {
            "failed": result[0] ? result[0]?.failed : 0,
        }
    }


}