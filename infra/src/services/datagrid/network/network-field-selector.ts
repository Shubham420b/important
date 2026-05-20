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
        return `(${_bandType.map((band: any) => `nets.configuration->>'wifiBands' ilike '%${Util.escapeSqlLike(band)}%'`).join(' or ')})`
    }
    networkTypeFilter = (networkType: number[] | string) => {
        const _networkType = Array.isArray(networkType) ? networkType : Util.toArray(networkType);
        if (!_networkType?.length) {
            return '';
        }
        return `network_type_id in(${Util.sanitizeNumericArray(_networkType).join(',')})`
    }

    networkServiceTypeFilter = (networkServiceType: string[] | string) => {
        const _networkServiceType = Array.isArray(networkServiceType) ? networkServiceType : Util.toArray(networkServiceType, false);
        if (!_networkServiceType?.length) {
            return '';
        }
        return `network_service_type in(${_networkServiceType.map((it: string) => `'${Util.escapeSqlString(it)}'`).join(',')})`
    }


    networkSearchFilter = (search: string, columns: string[]): string => {
        if (!search) return '';
        const escapedSearch = Util.escapeSqlLike(search);
        const searchFilterNetwork: string[] = [`network_name ilike '%${escapedSearch}%'`, `description ilike '%${escapedSearch}%'`];
        if (columns.includes('Bands')) {
            searchFilterNetwork.push(`(nets.configuration->>'wifiBands' ilike '%${escapedSearch}%')`)
        }
        if (columns.includes('Type')) {
            searchFilterNetwork.push(`nettypes.network_type ilike '%${escapedSearch}%'`)
        }
        searchFilterNetwork.push(`nets.network_service_type ilike '%${escapedSearch}%'`);


        return `(${searchFilterNetwork.join(' or ')})`
    }

    NetworkQuickFilterFields: string[] = ['all', 'wireless', 'wired'];

    NetworkDefaultFields: string[] = ['network_id', 'org_id', 'network_name', 'description', 'network_type_id', 'configuration', 'network_service_type', 'color', 'site_id'];


    NetworkViewFieldsDesc: object = {
        'network_id': 'nets.network_id',
        'venue_id': 'nets.venue_id',
        'site_id': 'nets.site_id',
        'org_id': 'nets.org_id',
        'venue_count': `count(distinct venueid) ::integer as venue_count`,
        'venue_names': `array_agg(distinct venueid)  as venue_names`,
        'infra_count': `count(distinct infra_cte.infra_item_id) filter(where venueid = infra_cte.venue_id or infra_cte.infra_item_id = "InfraNetwork".infra_item_id) ::integer as infra_count`,
        'applied_to': `CASE
        WHEN (configuration -> 'wired') IS NOT NULL AND (configuration -> 'wired')::jsonb <> '{}'::jsonb
            AND (configuration -> 'wireless') IS NOT NULL AND (configuration -> 'wireless')::jsonb <> '{}'::jsonb
        THEN ARRAY['wired', 'wireless']

        WHEN (configuration -> 'wired') IS NOT NULL AND (configuration -> 'wired')::jsonb <> '{}'::jsonb
        THEN ARRAY['wired']

        WHEN (configuration -> 'wireless') IS NOT NULL AND (configuration -> 'wireless')::jsonb <> '{}'::jsonb
        THEN ARRAY['wireless']
        when network_type_id is not null then ARRAY['wireless']
        else ARRAY[]::text[]
    END AS applied_to`,
    'wireless_auth': `case when network_type_id is not null and network_type_id = 1 then 'PASSPHRASE'
	when network_type_id is not null and network_type_id = 2 then 'PUBLIC'
	when network_type_id is not null and network_type_id = 3 then 'MPSK_AAA'
	when network_type_id is not null and network_type_id = 4 then 'ENTERPRISE_AAA'
	when network_type_id is not null and network_type_id = 6 then 'PASSPOINT'

	when (configuration -> 'wireless') IS NOT NULL and (configuration -> 'wireless')::jsonb <> '{}'::jsonb
	then configuration -> 'wireless'->>'networkType'
	else null end as wireless_auth`
    }

    NetworkSelectFieldsDesc: object = {
        'network_id': 'network_id as "networkId"',
        'venue_id': 'venue_id as "venueId"',
        'site_id': 'site_id as "siteId"',
        'org_id': 'org_id as "orgId"',
        'network_name': 'network_name as "networkName"',
        'network_type_id': 'network_type_id as "networkTypeId"',
        'venue_count': 'venue_count as "venueCount"',
        'infra_count': 'infra_count as "infraCount"',
        'org_name': 'org_name as "orgName"',
        'venue_names': 'venue_names as "venueNames"',
        'network_service_type': 'network_service_type as "networkServiceType"',
        'applied_to': 'applied_to as "appliedTo"',
        'wireless_auth': 'wireless_auth as "wirelessAuth"',
        'color': 'color as "color"',
        'all': 'count(distinct network_id)::integer as all',
        'wireless': "count(distinct network_id) filter (where 'wireless' = any(applied_to))::integer as wireless",
        'wired': "count(distinct network_id) filter (where 'wired' = any(applied_to))::integer as wired"
    }
    NetworkColumnDesc: {[attribute: string]: string[]} = (() => {
        const key_value = {
            'Bands': ['configuration'],
            'Organization': ['org_name'],
            'Type': ['network_type_id'],
            'Infrastructure': ['infra_count'],
            'Venue': ['venue_count'],
            'AppliedTo': ['applied_to', 'configuration'],
            'VenueNames': ['venue_names'],
            'WirelessAuth': ['wireless_auth','configuration'],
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
            'networkServiceType': ['network_service_type'],
        };
        return new Proxy(key_value, {
            get: function (obj: {[attribute: string]: string[]}, prop: string) {
                return obj.hasOwnProperty(prop) ? obj[prop] : key_value['networkName'];
            }
        });
    })();


}
