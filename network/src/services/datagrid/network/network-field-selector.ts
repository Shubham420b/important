import {BindingScope, injectable} from "@loopback/core";
import {BaseSelector} from '../utility';

@injectable({scope: BindingScope.SINGLETON})
export class NetworkFieldSelector extends BaseSelector {
  constructor(
  ) {
    super();
  }
  bandTypeFilter = (bandType: string[] | string) => {
    const _bandType = Array.isArray(bandType) ? bandType : Util.toArray(bandType, false, true);
    if (!_bandType?.length) {
      return '';
    }
    return `(${_bandType.map((band: any) => `nets.configuration->>'wifiBands' ilike '%${band}%'`).join(' or ')})`
  }
  networkTypeFilter = (networkType: number[] | string) => {
    const _networkType = Array.isArray(networkType) ? networkType : Util.toArray(networkType);
    if (!_networkType?.length) {
      return '';
    }
    return `network_type_id in(${_networkType.join(',')})`
  }


  networkSearchFilter = (search: string, columns: string[]): string => {
    if (!search) return '';
    const searchFilterNetwork: string[] = [`network_name ilike '%${search}%'`, `description ilike '%${search}%'`];
    if (columns.includes('Bands')) {
      searchFilterNetwork.push(`(nets.configuration->>'wifiBands' ilike '%${search}%')`)
    }
    if (columns.includes('Type')) {
      searchFilterNetwork.push(`nettypes.network_type ilike '%${search}%'`)
    }
    return `(${searchFilterNetwork.join(' or ')})`
  }

  NetworkDefaultFields: string[] = ['network_id', 'org_id', 'network_name', 'description', 'network_type_id', 'configuration'];


  NetworkViewFieldsDesc: object = {
    'network_id': 'nets.network_id',
    'venue_id': 'nets.venue_id',
    'org_id': 'nets.org_id',
    'venue_count': `count(distinct venueid) ::integer as venue_count`,
    'infra_count': `count(distinct infra_cte.infra_item_id) filter(where venueid = infra_cte.venue_id or infra_cte.infra_item_id = "InfraNetwork".infra_item_id) ::integer as infra_count`,
  }

  NetworkSelectFieldsDesc: object = {
    'network_id': 'network_id as "networkId"',
    'venue_id': 'venue_id as "venueId"',
    'org_id': 'org_id as "orgId"',
    'network_name': 'network_name as "networkName"',
    'network_type_id': 'network_type_id as "networkTypeId"',
    'venue_count': 'venue_count as "venueCount"',
    'infra_count': 'infra_count as "infraCount"',
    'org_name': 'org_name as "orgName"',
  }
  NetworkColumnDesc: {[attribute: string]: string[]} = (() => {
    const key_value = {
      'Bands': ['configuration'],
      'Organization': ['org_name'],
      'Type': ['network_type_id'],
      'Infrastructure': ['infra_count'],
      'Venue': ['venue_count'],
    };
    return new Proxy(key_value, {
      get: function (obj: {[attribute: string]: string[]}, prop: string) {
        return obj.hasOwnProperty(prop) ? obj[prop] : [];
      }
    });
  })();
  NetworkSortDesc: {[attribute: string]: string[]} = (() => {
    const key_value = {
      'networkName': ['lower(network_name)'],
      'description': ['description'],
      'networkTypeId': ['lower(network_type)'],
      'venueCount': ['venue_count'],
      'infraCount': ['infra_count'],
      'networkId': ['network_id'],
    };
    return new Proxy(key_value, {
      get: function (obj: {[attribute: string]: string[]}, prop: string) {
        return obj.hasOwnProperty(prop) ? obj[prop] : key_value['networkName'];
      }
    });
  })();


}
