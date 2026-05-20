/*
- Network List APIs
*/
import {BindingScope, inject, injectable} from '@loopback/core';
import {DbDataSource} from '../../../datasources';
import {NetworkFieldSelector} from './network-field-selector';

@injectable({scope: BindingScope.SINGLETON})
export class NetworkFlatGrid {
  constructor(
    @inject('datasources.db') private dataSource: DbDataSource,
    @inject("services.network-field-selector") private networkFieldSelector: NetworkFieldSelector,

  ) {
  }
  async getNetworks(params: any) {
    let {orgId, orglist, search, offset, limit, order, orderBy, networkType, bandType, columns} = params


    const viewNetworkJoinList: Set<string> = new Set(['join org_cte on (org_cte.org_id = nets.org_id and nets.is_active = true)']);
    let groupBySelectedNetwork: boolean = false;
    const viewNetworkFields: Set<string> = new Set(this.networkFieldSelector.NetworkDefaultFields);
    const viewNetworkFieldsDesc = this.networkFieldSelector.NetworkViewFieldsDesc;

    const selectNetworkFields: Set<string> = new Set([...viewNetworkFields]);
    const selectNetworkFieldsDesc = this.networkFieldSelector.NetworkSelectFieldsDesc;
    const viewNetworkFilter: Set<string> = new Set<string>();
    columns.reduce((acc: string[], column: string) => {
      const columnMapping = this.networkFieldSelector.NetworkColumnDesc[column];
      if (['Infrastructure', 'Venue'].includes(column)) {
        columnMapping.forEach(selectNetworkFields.add, selectNetworkFields);
        return acc;
      }
      return acc.concat(columnMapping);
    }, []).forEach(viewNetworkFields.add, viewNetworkFields);


    const orderNetworkQuery = this.networkFieldSelector.NetworkSortDesc[orderBy]
      .map((field: string) => `${field} ${order}`).join(', ');
    var offsetLimitQuery = `offset ${offset} limit ${limit}`;

    [
      this.networkFieldSelector.networkTypeFilter(networkType),
      this.networkFieldSelector.bandTypeFilter(bandType),
      this.networkFieldSelector.networkSearchFilter(search, columns),
    ].forEach(viewNetworkFilter.add, viewNetworkFilter);

    viewNetworkFilter.delete('');
    const orgCTE: string = (() => {
      if (columns.includes('Organization'))
        return `org_cte as (select org_id, org_type_id, display_name as org_name from "Organization" where is_active = true and org_id in(${orglist.join(',')}) and org_type_id = ${CONSTANT.LEVEL_TYPE.BUSINESS.ID})`;
      return `org_cte as (select unnest(Array[${orglist.join(',')}]) as org_id)`
    })();
    const infraCTE: string = (() => {
      if (columns.includes('Infrastructure')) {
        viewNetworkJoinList.add('left join infra_cte on (infra_cte.org_id = nets.org_id)');
        viewNetworkJoinList.add('left join "AttachedNetwork" on (nets.network_id = "AttachedNetwork".networkid)')
        viewNetworkJoinList.add('left join "InfraNetwork" on (nets.network_id = "InfraNetwork".network_id)')
        return `infra_cte as (select infra_item_id, org_id, venue_id from "Infrastructure" where is_active = true and infra_category = 1)`
      }
      return ''
    })();
    if (columns.includes('Venue') || columns.includes('Infrastructure')) {
      groupBySelectedNetwork = true;
      viewNetworkJoinList.add('left join "AttachedNetwork" on (nets.network_id = "AttachedNetwork".networkid)')
    }
    let useOrgNameGroup = ''
    if (columns.includes('Organization')) {
      useOrgNameGroup = ',org_name'
    }
    let useNetworkTypeGroup = ''
    if (orderBy == 'networkTypeId') {
      useNetworkTypeGroup = ',network_type'
    }
    if (search || orderBy.includes('networkType')) {
      viewNetworkJoinList.add(`join (select network_type_id as _network_type_id, network_type from "NetworkType") nettypes on (nettypes._network_type_id = nets.network_type_id)`)
    }
    const cteList = [orgCTE, infraCTE];
    viewNetworkFields.forEach(selectNetworkFields.add, selectNetworkFields);

    const viewNetworkFieldsArr: string[] = this.networkFieldSelector.buildFields(selectNetworkFields, viewNetworkFieldsDesc)
    const selectNetworkFieldsArr: string[] = this.networkFieldSelector.buildFields(selectNetworkFields, selectNetworkFieldsDesc)

    const mainQuery = `with
                ${cteList.filter((it: string) => it).join(', \n')},
                net_result as (select ${viewNetworkFieldsArr.join(', ')} from "Network" nets
                    ${Array.from(viewNetworkJoinList).join(' \n')}
                    ${viewNetworkFilter.size ? `where ${Array.from(viewNetworkFilter).join(' and ')}` : ''}
                    ${groupBySelectedNetwork ? `group by nets.network_id${useOrgNameGroup}${useNetworkTypeGroup}` : ''}
                    order by ${orderNetworkQuery} nulls last
                    ${offsetLimitQuery})
                    select ${selectNetworkFieldsArr.join(', ')} from net_result
                `
    //console.log(mainQuery);
    return await this.dataSource.execute(mainQuery);
  }

  async getVenueNetworks(params: any) {
    let {orgId, venueId, venuelist, search, offset, limit, order, orderBy, networkType, bandType, columns} = params


    const viewNetworkJoinList: Set<string> = new Set(['join org_cte on (org_cte.org_id = nets.org_id and nets.is_active = true)']);
    let groupBySelectedNetwork: boolean = false;
    const viewNetworkFields: Set<string> = new Set(this.networkFieldSelector.NetworkDefaultFields);
    const viewNetworkFieldsDesc = this.networkFieldSelector.NetworkViewFieldsDesc;

    const selectNetworkFields: Set<string> = new Set([...viewNetworkFields]);
    const selectNetworkFieldsDesc = this.networkFieldSelector.NetworkSelectFieldsDesc;
    const viewNetworkFilter: Set<string> = new Set<string>();
    columns.reduce((acc: string[], column: string) => {
      const columnMapping = this.networkFieldSelector.NetworkColumnDesc[column];
      if (['Infrastructure', 'Venue'].includes(column)) {
        columnMapping.forEach(selectNetworkFields.add, selectNetworkFields);
        return acc;
      }
      return acc.concat(columnMapping);
    }, []).forEach(viewNetworkFields.add, viewNetworkFields);


    const orderNetworkQuery = this.networkFieldSelector.NetworkSortDesc[orderBy]
      .map((field: string) => `${field} ${order}`).join(', ');
    var offsetLimitQuery = `offset ${offset} limit ${limit}`;

    [
      this.networkFieldSelector.networkTypeFilter(networkType),
      this.networkFieldSelector.bandTypeFilter(bandType),
      this.networkFieldSelector.networkSearchFilter(search, columns),
    ].forEach(viewNetworkFilter.add, viewNetworkFilter);

    viewNetworkFilter.delete('');
    const orgCTE: string = (() => {
      return `org_cte as (select ${orgId} as org_id)`
    })();
    const venueCTE: string = (() => {
      return `venue_cte as (select unnest(Array[${venuelist.join(',')}]) as venue_id)`
    })();
    const infraCTE: string = (() => {
      if (columns.includes('Infrastructure')) {
        viewNetworkJoinList.add('left join infra_cte on (infra_cte.org_id = nets.org_id)');
        viewNetworkJoinList.add('left join "AttachedNetwork" on (nets.network_id = "AttachedNetwork".networkid)')
        viewNetworkJoinList.add('left join "InfraNetwork" on (nets.network_id = "InfraNetwork".network_id)')
        return `infra_cte as (select infra_item_id, org_id, venue_id from "Infrastructure" where is_active = true and infra_category = 1)`
      }
      return ''
    })();
    if (columns.includes('Venue') || columns.includes('Infrastructure')) {
      groupBySelectedNetwork = true;
      viewNetworkJoinList.add('left join "AttachedNetwork" on (nets.network_id = "AttachedNetwork".networkid)')
    }

    let useNetworkTypeGroup = ''
    if (orderBy == 'networkTypeId') {
      useNetworkTypeGroup = ',network_type'
    }
    if (search || orderBy.includes('networkType')) {
      viewNetworkJoinList.add(`join (select network_type_id as _network_type_id, network_type from "NetworkType") nettypes on (nettypes._network_type_id = nets.network_type_id)`)
    }
    const cteList = [orgCTE, venueCTE, infraCTE];
    viewNetworkFields.forEach(selectNetworkFields.add, selectNetworkFields);

    const viewNetworkFieldsArr: string[] = this.networkFieldSelector.buildFields(selectNetworkFields, viewNetworkFieldsDesc)
    const selectNetworkFieldsArr: string[] = this.networkFieldSelector.buildFields(selectNetworkFields, selectNetworkFieldsDesc)

    const mainQuery = `with
                ${cteList.filter((it: string) => it).join(', \n')},
                net_result as (select ${viewNetworkFieldsArr.join(', ')} from "Network" nets
                    ${Array.from(viewNetworkJoinList).join(' \n')}
                    ${viewNetworkFilter.size ? `where ${Array.from(viewNetworkFilter).join(' and ')}` : ''}
                    ${groupBySelectedNetwork ? `group by nets.network_id${useNetworkTypeGroup}` : ''}
                    order by ${orderNetworkQuery} nulls last
                   ),
                    final_net_result as (
                    select * from net_result
 				        join "AttachedNetwork" on (network_id = "AttachedNetwork".networkid)
						    join venue_cte on (venue_id = venueid)
                     ${offsetLimitQuery}
                    )
                    select ${selectNetworkFieldsArr.join(', ')} from final_net_result
                `
    //console.log(mainQuery);
    return await this.dataSource.execute(mainQuery);
  }

}
