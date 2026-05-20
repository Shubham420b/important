/*
- Network List APIs
*/
import {BindingScope, inject, injectable} from '@loopback/core';
import {DbDataSource, ReaderDbDataSource} from '../../../datasources';
import {NetworkFieldSelector} from './network-field-selector';

@injectable({scope: BindingScope.SINGLETON})
export class NetworkFlatGrid {
  constructor(
    @inject('datasources.db') private dataSource: DbDataSource,
    @inject('datasources.reader_db') private readerDataSource: ReaderDbDataSource,
    @inject("services.network-field-selector") private networkFieldSelector: NetworkFieldSelector,

  ) {
  }
  async getNetworks(params: any) {
    let {orgId, orglist, search, offset, limit, order, orderBy, networkType, networkServiceType, bandType, columns, filter} = params


    const viewNetworkJoinList: Set<string> = new Set(['join org_cte on (org_cte.org_id = nets.org_id and nets.is_active = true)']);
    let groupBySelectedNetwork: boolean = false;
    const viewNetworkFields: Set<string> = new Set(this.networkFieldSelector.NetworkDefaultFields);
    const viewNetworkFieldsDesc = this.networkFieldSelector.NetworkViewFieldsDesc;

    const selectNetworkFields: Set<string> = new Set([...viewNetworkFields]);
    const selectNetworkFieldsDesc = this.networkFieldSelector.NetworkSelectFieldsDesc;
    const viewNetworkFilter: Set<string> = new Set<string>();
    columns.reduce((acc: string[], column: string) => {
      const columnMapping = this.networkFieldSelector.NetworkColumnDesc[column];
      if (['Infrastructure', 'Venue','VenueNames'].includes(column)) {
        columnMapping.forEach(selectNetworkFields.add, selectNetworkFields);
        return acc;
      }
      return acc.concat(columnMapping);
    }, []).forEach(viewNetworkFields.add, viewNetworkFields);


    const safeOrder = ['ASC', 'DESC'].includes(order?.toUpperCase()) ? order.toUpperCase() : 'DESC';
    const orderNetworkQuery = this.networkFieldSelector.NetworkSortDesc[orderBy]
      .map((field: string) => `${field} ${safeOrder}`).join(', ');
    var offsetLimitQuery = `offset ${Util.sanitizeNumber(offset)} limit ${Util.sanitizeNumber(limit)}`;

    [
      this.networkFieldSelector.networkTypeFilter(networkType),
      this.networkFieldSelector.bandTypeFilter(bandType),
      this.networkFieldSelector.networkSearchFilter(search, columns),
      this.networkFieldSelector.networkServiceTypeFilter(networkServiceType)
    ].forEach(viewNetworkFilter.add, viewNetworkFilter);

    // Exclude built-in networks from organization listing
    viewNetworkFilter.add(`(nets.built_in != true)`);

    viewNetworkFilter.delete('');
    const orgCTE: string = (() => {
      if (columns.includes('Organization'))
        return `org_cte as (select org_id, org_type_id, display_name as org_name from "Organization" where is_active = true and org_id in(${Util.sanitizeNumericArray(orglist).join(',')}) and org_type_id = ${CONSTANT.LEVEL_TYPE.BUSINESS.ID})`;
      return `org_cte as (select unnest(Array[${Util.sanitizeNumericArray(orglist).join(',')}]) as org_id)`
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
    if (columns.includes('Venue') || columns.includes('Infrastructure') || columns.includes('VenueNames')) {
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
      viewNetworkJoinList.add(`left join (select network_type_id as _network_type_id, network_type from "NetworkType") nettypes on (nettypes._network_type_id = nets.network_type_id)`)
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
                  )
                    select ${selectNetworkFieldsArr.join(', ')} from net_result
                    ${filter != 'all' ? `where '${Util.escapeSqlString(filter)}' = any(applied_to::text[])` : ''}
                    order by ${orderNetworkQuery} nulls last
                    ${offsetLimitQuery}
                `
    //console.log(mainQuery);
    let res = await this.readerDataSource.execute(mainQuery);
    if(columns?.includes('VenueNames')){
        const venueIdsSet = new Set();
        res = res.map((it: any) => {
            const venueIds = it.venueNames?.filter((id: number | null) => id);
            venueIds?.forEach((venueId: number) => venueIdsSet.add(venueId));
            it.venueNames = venueIds;
            return it;
        });
        if(venueIdsSet.size){
            const venueIdsArr = Util.sanitizeNumericArray(Array.from(venueIdsSet));
            const venuePlaceholders = venueIdsArr.map((_: any, i: number) => `$${i + 1}`).join(',');
            const venueNames = await this.dataSource.execute(`select venue_id, name from "Venue" where venue_id in (${venuePlaceholders})`, venueIdsArr);
            const venueNameMap = new Map<number, string>(venueNames.map((v: any) => [v.venue_id, v.name]));
            res.forEach((it: any) => {
                it.venueNames = it.venueNames.map((id: number) => venueNameMap.get(id)).filter(Boolean);
            });
        }
    }
    const siteIdsSet = new Set<number>();
    res.forEach((it: any) => { if (it.siteId) siteIdsSet.add(it.siteId); });
    if (siteIdsSet.size) {
        const siteIdsArr = Util.sanitizeNumericArray(Array.from(siteIdsSet));
        const sitePlaceholders = siteIdsArr.map((_: any, i: number) => `$${i + 1}`).join(',');
        const siteVenues = await this.dataSource.execute(`select venue_id, name from "Venue" where venue_id in (${sitePlaceholders})`, siteIdsArr);
        const siteNameMap = new Map<number, string>(siteVenues.map((v: any) => [v.venue_id, v.name]));
        res.forEach((it: any) => {
            it.siteName = it.siteId ? (siteNameMap.get(it.siteId) ?? null) : null;
            // Add site venue name to venueNames array if present and not already included
            if (it.siteName && columns?.includes('VenueNames')) {
                it.venueNames = it.venueNames ?? [];
                if (!it.venueNames.includes(it.siteName)) {
                    it.venueNames.push(it.siteName);
                }
            }
        });
    }
    return res;
  }
  async getNetworksCount(params: any) {
    let {orgId, orglist, search, offset, limit, order, orderBy, networkType, networkServiceType, bandType, columns} = params


    const viewNetworkJoinList: Set<string> = new Set(['join org_cte on (org_cte.org_id = nets.org_id and nets.is_active = true)']);
    let groupBySelectedNetwork: boolean = false;
    const viewNetworkFields: Set<string> = new Set(this.networkFieldSelector.NetworkDefaultFields);
    const viewNetworkFieldsDesc = this.networkFieldSelector.NetworkViewFieldsDesc;

    const selectNetworkFields: Set<string> = new Set([...viewNetworkFields]);
    const selectNetworkFieldsDesc = this.networkFieldSelector.NetworkSelectFieldsDesc;
    const viewNetworkFilter: Set<string> = new Set<string>();
    columns.reduce((acc: string[], column: string) => {
      const columnMapping = this.networkFieldSelector.NetworkColumnDesc[column];
      if (['Infrastructure', 'Venue','VenueNames'].includes(column)) {
        columnMapping.forEach(selectNetworkFields.add, selectNetworkFields);
        return acc;
      }
      return acc.concat(columnMapping);
    }, []).forEach(viewNetworkFields.add, viewNetworkFields);


    const safeOrder = ['ASC', 'DESC'].includes(order?.toUpperCase()) ? order.toUpperCase() : 'DESC';
    const orderNetworkQuery = this.networkFieldSelector.NetworkSortDesc[orderBy]
      .map((field: string) => `${field} ${safeOrder}`).join(', ');
    var offsetLimitQuery = `offset ${Util.sanitizeNumber(offset)} limit ${Util.sanitizeNumber(limit)}`;

    [
      this.networkFieldSelector.networkTypeFilter(networkType),
      this.networkFieldSelector.bandTypeFilter(bandType),
      this.networkFieldSelector.networkSearchFilter(search, columns),
      this.networkFieldSelector.networkServiceTypeFilter(networkServiceType)
    ].forEach(viewNetworkFilter.add, viewNetworkFilter);

    // Exclude built-in networks from organization listing count
    viewNetworkFilter.add(`(nets.built_in != true)`);

    viewNetworkFilter.delete('');
    const orgCTE: string = (() => {
      if (columns.includes('Organization'))
        return `org_cte as (select org_id, org_type_id, display_name as org_name from "Organization" where is_active = true and org_id in(${Util.sanitizeNumericArray(orglist).join(',')}) and org_type_id = ${CONSTANT.LEVEL_TYPE.BUSINESS.ID})`;
      return `org_cte as (select unnest(Array[${Util.sanitizeNumericArray(orglist).join(',')}]) as org_id)`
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
    if (columns.includes('Venue') || columns.includes('Infrastructure') || columns.includes('VenueNames')) {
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
      viewNetworkJoinList.add(`left join (select network_type_id as _network_type_id, network_type from "NetworkType") nettypes on (nettypes._network_type_id = nets.network_type_id)`)
    }
    const cteList = [orgCTE, infraCTE];
    viewNetworkFields.forEach(selectNetworkFields.add, selectNetworkFields);

    const viewNetworkFieldsArr: string[] = this.networkFieldSelector.buildFields(selectNetworkFields, viewNetworkFieldsDesc)
    const selectNetworkFieldsArr: string[] = this.networkFieldSelector.buildFields(new Set(['all','wireless','wired']), selectNetworkFieldsDesc)

    const mainQuery = `with
                ${cteList.filter((it: string) => it).join(', \n')},
                net_result as (select ${viewNetworkFieldsArr.join(', ')} from "Network" nets
                    ${Array.from(viewNetworkJoinList).join(' \n')}
                    ${viewNetworkFilter.size ? `where ${Array.from(viewNetworkFilter).join(' and ')}` : ''}
                    ${groupBySelectedNetwork ? `group by nets.network_id${useOrgNameGroup}${useNetworkTypeGroup}` : ''}
                    order by ${orderNetworkQuery} nulls last
                    )
                    select ${selectNetworkFieldsArr.join(', ')} from net_result
                `
   // console.log(mainQuery);
    let res = await this.readerDataSource.execute(mainQuery);
    return res[0] ?? {'all': 0, 'wireless': 0, 'wired': 0};
  }
  async getVenueNetworks(params: any) {
    let {orgId, venueId, venuelist, search, offset, limit, order, orderBy, networkType, bandType, columns,networkServiceType,filter} = params


    const viewNetworkJoinList: Set<string> = new Set(['join org_cte on (org_cte.org_id = nets.org_id and nets.is_active = true)']);
    let groupBySelectedNetwork: boolean = false;
    const viewNetworkFields: Set<string> = new Set(this.networkFieldSelector.NetworkDefaultFields);
    const viewNetworkFieldsDesc = this.networkFieldSelector.NetworkViewFieldsDesc;

    const selectNetworkFields: Set<string> = new Set([...viewNetworkFields]);
    const selectNetworkFieldsDesc = this.networkFieldSelector.NetworkSelectFieldsDesc;
    const viewNetworkFilter: Set<string> = new Set<string>();
    columns.reduce((acc: string[], column: string) => {
      const columnMapping = this.networkFieldSelector.NetworkColumnDesc[column];
      if (['Infrastructure', 'Venue','VenueNames'].includes(column)) {
        columnMapping.forEach(selectNetworkFields.add, selectNetworkFields);
        return acc;
      }
      return acc.concat(columnMapping);
    }, []).forEach(viewNetworkFields.add, viewNetworkFields);


    const safeOrder = ['ASC', 'DESC'].includes(order?.toUpperCase()) ? order.toUpperCase() : 'DESC';
    const orderNetworkQuery = this.networkFieldSelector.NetworkSortDesc[orderBy]
      .map((field: string) => `${field} ${safeOrder}`).join(', ');
    var offsetLimitQuery = `offset ${Util.sanitizeNumber(offset)} limit ${Util.sanitizeNumber(limit)}`;

    [
      this.networkFieldSelector.networkTypeFilter(networkType),
      this.networkFieldSelector.bandTypeFilter(bandType),
      this.networkFieldSelector.networkSearchFilter(search, columns),
      this.networkFieldSelector.networkServiceTypeFilter(networkServiceType)
    ].forEach(viewNetworkFilter.add, viewNetworkFilter);

    viewNetworkFilter.delete('');
    const orgCTE: string = (() => {
      return `org_cte as (select ${Util.sanitizeNumber(orgId)} as org_id)`
    })();
    const venueCTE: string = (() => {
      return `venue_cte as (select unnest(Array[${Util.sanitizeNumericArray(venuelist).join(',')}]) as venue_id)`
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
    if (columns.includes('Venue') || columns.includes('Infrastructure') || columns.includes('VenueNames')) {
      groupBySelectedNetwork = true;
      viewNetworkJoinList.add('left join "AttachedNetwork" on (nets.network_id = "AttachedNetwork".networkid)')
    }

    let useNetworkTypeGroup = ''
    if (orderBy == 'networkTypeId') {
      useNetworkTypeGroup = ',network_type'
    }
    if (search || orderBy.includes('networkType')) {
      viewNetworkJoinList.add(`left join (select network_type_id as _network_type_id, network_type from "NetworkType") nettypes on (nettypes._network_type_id = nets.network_type_id)`)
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

                   ),
                   distinct_net as (
                    select distinct networkid, bands from "AttachedNetwork"
					join venue_cte on (venue_id = venueid)
					UNION
					select network_id as networkid, null as bands from "Network"
					where built_in = true and site_id in (select venue_id from venue_cte)
				   ),
                    final_net_result as (
                    select * from net_result
 				         join distinct_net on (net_result.network_id = distinct_net.networkid)
                    ${filter != 'all' ? `where '${Util.escapeSqlString(filter)}' = any(applied_to::text[])` : ''}
                    order by ${orderNetworkQuery} nulls last
                    ${offsetLimitQuery}
                    )
                    select ${selectNetworkFieldsArr.join(', ')},bands from final_net_result
                `
   // console.log(mainQuery);
    let res = await this.readerDataSource.execute(mainQuery);
    if(columns?.includes('VenueNames')){
        const venueIdsSet = new Set();
        res = res.map((it: any) => {
            const venueIds = it.venueNames?.filter((id: number | null) => id);
            venueIds?.forEach((venueId: number) => venueIdsSet.add(venueId));
            // Also collect siteId for venue name resolution
            if (it.siteId) venueIdsSet.add(it.siteId);
            it.venueNames = venueIds;
            return it;
        });
        if(venueIdsSet.size){
            const venueIdsArr2 = Util.sanitizeNumericArray(Array.from(venueIdsSet));
            const venuePlaceholders2 = venueIdsArr2.map((_: any, i: number) => `$${i + 1}`).join(',');
            const venueNames = await this.dataSource.execute(`select venue_id, name from "Venue" where venue_id in (${venuePlaceholders2})`, venueIdsArr2);
            const venueNameMap = new Map<number, string>(venueNames.map((v: any) => [v.venue_id, v.name]));
            res.forEach((it: any) => {
                it.venueNames = it.venueNames.map((id: number) => venueNameMap.get(id)).filter(Boolean);
                // Add site venue name to venueNames if present and not already included
                const siteName = it.siteId ? venueNameMap.get(it.siteId) : null;
                if (siteName && !it.venueNames.includes(siteName)) {
                    it.venueNames.push(siteName);
                }
            });
        }
    }
    return res;
  }
   async getVenueNetworksCount(params: any) {
    let {orgId, venueId, venuelist, search, offset, limit, order, orderBy, networkType, bandType, columns,networkServiceType} = params


    const viewNetworkJoinList: Set<string> = new Set(['join org_cte on (org_cte.org_id = nets.org_id and nets.is_active = true)']);
    let groupBySelectedNetwork: boolean = false;
    const viewNetworkFields: Set<string> = new Set(this.networkFieldSelector.NetworkDefaultFields);
    const viewNetworkFieldsDesc = this.networkFieldSelector.NetworkViewFieldsDesc;

    const selectNetworkFields: Set<string> = new Set([...viewNetworkFields]);
    const selectNetworkFieldsDesc = this.networkFieldSelector.NetworkSelectFieldsDesc;
    const viewNetworkFilter: Set<string> = new Set<string>();
    columns.reduce((acc: string[], column: string) => {
      const columnMapping = this.networkFieldSelector.NetworkColumnDesc[column];
      if (['Infrastructure', 'Venue','VenueNames'].includes(column)) {
        columnMapping.forEach(selectNetworkFields.add, selectNetworkFields);
        return acc;
      }
      return acc.concat(columnMapping);
    }, []).forEach(viewNetworkFields.add, viewNetworkFields);


    const safeOrder = ['ASC', 'DESC'].includes(order?.toUpperCase()) ? order.toUpperCase() : 'DESC';
    const orderNetworkQuery = this.networkFieldSelector.NetworkSortDesc[orderBy]
      .map((field: string) => `${field} ${safeOrder}`).join(', ');
    var offsetLimitQuery = `offset ${Util.sanitizeNumber(offset)} limit ${Util.sanitizeNumber(limit)}`;

    [
      this.networkFieldSelector.networkTypeFilter(networkType),
      this.networkFieldSelector.bandTypeFilter(bandType),
      this.networkFieldSelector.networkSearchFilter(search, columns),
      this.networkFieldSelector.networkServiceTypeFilter(networkServiceType)
    ].forEach(viewNetworkFilter.add, viewNetworkFilter);

    viewNetworkFilter.delete('');
    const orgCTE: string = (() => {
      return `org_cte as (select ${Util.sanitizeNumber(orgId)} as org_id)`
    })();
    const venueCTE: string = (() => {
      return `venue_cte as (select unnest(Array[${Util.sanitizeNumericArray(venuelist).join(',')}]) as venue_id)`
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
    if (columns.includes('Venue') || columns.includes('Infrastructure') || columns.includes('VenueNames')) {
      groupBySelectedNetwork = true;
      viewNetworkJoinList.add('left join "AttachedNetwork" on (nets.network_id = "AttachedNetwork".networkid)')
    }

    let useNetworkTypeGroup = ''
    if (orderBy == 'networkTypeId') {
      useNetworkTypeGroup = ',network_type'
    }
    if (search || orderBy.includes('networkType')) {
      viewNetworkJoinList.add(`left join (select network_type_id as _network_type_id, network_type from "NetworkType") nettypes on (nettypes._network_type_id = nets.network_type_id)`)
    }
    const cteList = [orgCTE, venueCTE, infraCTE];
    viewNetworkFields.forEach(selectNetworkFields.add, selectNetworkFields);

    const viewNetworkFieldsArr: string[] = this.networkFieldSelector.buildFields(selectNetworkFields, viewNetworkFieldsDesc)
    const selectNetworkFieldsArr: string[] = this.networkFieldSelector.buildFields(new Set(['all','wireless','wired']), selectNetworkFieldsDesc)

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
                    where network_id in (
                        select networkid from "AttachedNetwork" join venue_cte on (venue_id = venueid)
                        UNION
                        select network_id from "Network" where built_in = true and site_id in (select venue_id from venue_cte)
                    )
                    )
                    select ${selectNetworkFieldsArr.join(', ')} from final_net_result
                `
    //console.log(mainQuery);
    let res = await this.readerDataSource.execute(mainQuery);
    return res[0] ?? {'all': 0, 'wireless': 0, 'wired': 0};

  }

}
