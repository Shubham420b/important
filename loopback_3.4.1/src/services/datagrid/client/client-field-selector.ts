import { injectable, BindingScope, inject } from "@loopback/core";
import { BaseSelector } from "../utility";
import moment from "moment";
import { GraphService } from "../../graph.service";

@injectable({ scope: BindingScope.SINGLETON })
export class ClientFieldSelector extends BaseSelector {
    constructor(
        @inject("services.graph-service") private graphService: GraphService,
    ) {
        super();
    } 

    enrichData = async (data: any, params: any) => {
        const { columns, orgId, clientStatus, timezoneOffset, bannedValidationCallback, execute, rejectedClientCall } = params
        
        const traffic = (columns.includes('Upload') || columns.includes('Download'));
        const infraSwitchIds = !rejectedClientCall ? this.infraSwitchIds(data) : [];
        const switchesName = infraSwitchIds.length > 0;
        const bannedPayload = !rejectedClientCall ? this.banndPayload(data, orgId, clientStatus) : {clients: []};
        const bannedIncluded = !rejectedClientCall ? bannedPayload.clients.length > 0 : false;
        
        if(!(traffic || bannedIncluded || switchesName)){
            return data;
        }
        const [trafficRes, bannedRes, switchesNameRes] = await Promise.all([
            traffic ? this.graphService.getTrafficForClients(data.map((item: any) => item.clientMac), new Date().toISOString(), new Date().toISOString(), timezoneOffset) : {},
            bannedIncluded ? bannedValidationCallback({ method: 'POST', url: `${process.env.NETWORK_URL}/blockClients/verify`, data: bannedPayload }) : {},
            switchesName ? execute(`select infra_display_name as name, infra_item_id from "Infrastructure" where infra_item_id in (${infraSwitchIds.join(',')}) and is_active = true`) : []
        ])
        return this.fetchData(data, { traffic, bannedIncluded, switchesName }, trafficRes, bannedRes, switchesNameRes)
    }
    banndPayload = (data: any, orgId: number, clientStatus: string) => {
        const bannedPayload: {orgId: number, clients: any[]} = {orgId: orgId, clients: []};
        if(clientStatus == 'connected'){
            return bannedPayload;
        }
        const clientArr = [] as any;
        data.map((item: any) => {
            if (item.userdeviceStatus == 'disconnected') {
                item['banned'] = false;
                item['blockClientId'] = 0;

                if (item.clientType == 'wireless') {
                    const obj = {} as any;
                    obj['macAddress'] = item.clientMac.replace(new RegExp(':', "g"), "");
                    obj['networkId'] = item.networkId;
                    clientArr.push(obj);
                }
            }
        })
        bannedPayload['clients'] = clientArr;
        return bannedPayload;
    }
    infraSwitchIds = (data: any) => {
        return Array.from(new Set(data.reduce((acc: any, it: any) => {
            if (it?.switches && Array.isArray(it.switches) && it.switches?.length)
                acc = acc.concat(it?.switches?.map((its: any) => its.infra_id));
            return acc;
        }, [])))
    }
    venueFilter = (venueIds: number[] | string) => {
        const _venueIds = Array.isArray(venueIds) ? venueIds : Util.toArray(venueIds,true);
        if (!_venueIds?.length) return '';
        return `infra_cte.venue_id in (${_venueIds.join(',')})`;
    }
    orgFilter = (orgIds: number[] | string, rejected: boolean = false) => {
        const _orgIds = Array.isArray(orgIds) ? orgIds : Util.toArray(orgIds,true);
        if (!_orgIds?.length) return '';
        if (rejected == false) { return `connected_devices.org_id in (${_orgIds.join(',')})`;  } 
        else { return `userdevice_events.org_id in (${_orgIds.join(',')})`; }
    }
    infraFilter = (infraIds: number[] | string) => {
        const _infraIds = Array.isArray(infraIds) ? infraIds : Util.toArray(infraIds,true);
        if (!_infraIds?.length) return '';
        return `infra_item_id in (${_infraIds.join(',')})`;
    }
    clientStatusFilter = (clientStatus: string) => {
        const startDate = clientStatus != 'connected' ? moment().utc().subtract(24, 'hours').format('YYYY-MM-DD HH:mm:ss') : '';
        switch (clientStatus) {
            case 'all':
                return `(connected_devices.userdevice_status = 'connected' or (connected_devices.userdevice_status = 'disconnected' and connected_devices.timestamp >= '${startDate}'))`;
            case 'connected':
                return `connected_devices.userdevice_status = 'connected'`;
            case 'disconnected':
                return `(connected_devices.userdevice_status = 'disconnected' and connected_devices.timestamp >= '${startDate}')`;
            case 'rejected':
                return `((userdevice_events.userdevice_status = 'rejected' or userdevice_events.userdevice_status = 'custom') and userdevice_events.timestamp >= '${startDate}')`;
            default:
                return '';
        }
    }
    clientTypeFilter = (clientType: string) => {
        if (!clientType || clientType == 'all') return '';
        return `client_type = '${clientType}'`;
    }
    bandFilter = (band: number[] | string) => {
        const _band = Array.isArray(band) ? band : Util.toArray(band,false);
        if (!_band?.length) {
            return '';
        }
        return `band in(${_band.map((it: any) => `UPPER('${it}')`).join(',')})`;
    }
    ssidFilter = (ssid: number[] | string) => {
        const _ssid = Array.isArray(ssid) ? ssid : Util.toArray(ssid,false);
        if (!_ssid?.length) {
            return '';
        }
        return `ssid in(${_ssid.map((it: any) => `'${it}'`).join(',')})`;
    }
    vlanFilter = (vlan: number[] | string) => {
        const _vlan = Array.isArray(vlan) ? vlan : Util.toArray(vlan, true);
        
        if (!_vlan?.length) {
            return '';
        }
        return `vlan_id in(${_vlan.map((it: any) => `'${it}'`).join(',')})`;
    }
    failerEventFilter = (failureReason: number[] | string) => {
        let _failureReason = Array.isArray(failureReason) ? failureReason : Util.toArray(failureReason,true);
        if (!_failureReason?.length) {
            return '';
        }
        _failureReason = _failureReason.map((it: any) => {
                if (it == 1) it = `'client.key-mismatch'`
                else if (it == 3) it = `'aaa-rejected'`
                else if (it == 2) it = `'aaa-no-response'`
                return it;
            });
        return `event_type in (${_failureReason.join(',')})`        
    }
    sourceFilter = (source: string) => {
        if (source == 'AP') return `infra_category = 1 `;
        else if (source == 'Switch') return `infra_category = 2 `;
        return '';
    }
    clientSearchFilter = (search: string, columns: string[], clientStatus: string, clientType: string): string => {
        if (!search) return '';
        let copySearch: any = search;
        let macQueryType1: any = '';
        let macQueryType2: any = '';
        if (search) {
            let macSearch = search;
            if (macSearch.includes('\'')) {
                macSearch = macSearch.replace(/'/g, "");
            }
            macQueryType1 = macSearch.match(/.{1,2}/g)!.join(':');
            macQueryType2 = macSearch.split('').reduce((acc: any, char: any, index: any) => (index % 2 === 0 ? acc + char : acc + ':' + char), '');
            if (search?.includes('\'')) {
                search = search.replace(/'/g, "''");
            }
        }
        const searchFilterClient: string[] = [ `vendor ilike '%${search}%'`, `mac ilike '%${search}%'`, `mac ilike '%${macQueryType1}%'`, `mac ilike '%${macQueryType2}%'`];
        if(clientStatus != 'rejected'){
            searchFilterClient.push(`client_type ilike '%${search}%'`)
        }
        if (columns.includes('IP Address') && clientStatus != 'disconnected') {
            searchFilterClient.push(`ipv4_addresses[1] ilike '%${search}%'`)
            searchFilterClient.push(`ipv6_addresses[1] ilike '%${search}%'`)
        }
        if (columns.includes('Band')) {
            searchFilterClient.push(`band ilike '%${search}%'`)
        }
        if (columns.includes('Channel')) {
            searchFilterClient.push(`channel ilike '%${search}%'`)
        }
        if (columns.includes('RSSI')) {
            searchFilterClient.push(`rssi::text ilike '%${search}%'`)
        }
        if (columns.includes('Name')) {
            searchFilterClient.push(`client_name ilike '%${search}%'`)
        }
        if (columns.includes('Network')) {
            if(clientStatus != 'rejected'){
                searchFilterClient.push(`${('ethernet').includes(search?.replace(/\d+/g, '')?.trim()) ? `ssid ilike '%Ethernet${copySearch.match(/(\d+)/) ? copySearch.match(/(\d+)/)[0] - 1 : ``}%' or ssid ilike '%${search}%'` : `ssid ilike '%${search}%'`}`)
            }else{
                searchFilterClient.push(`ssid ilike '%${search}%'`)
            }
        }
        if(columns.includes('VLAN')){
            searchFilterClient.push(`vlan_id::text ilike '%${search}%'`)
        }
        if(columns.includes('Identity') || (clientStatus == 'rejected' && columns.includes('Failure Reason'))){
            searchFilterClient.push(`aaa_username ilike '%${search}%'`)
        }
        if(columns.includes('Infrastructure')){
            searchFilterClient.push(`infra_display_name ilike '%${search}%'`)
        }
        if(columns.includes('Organization')){
            searchFilterClient.push(`org_name ilike '%${search}%'`)
        }
        if(columns.includes('Venue')){
            searchFilterClient.push(`venue_name ilike '%${search}%'`)
        }
        if (clientStatus == 'rejected' && columns.includes('AAA Reply')) {
            searchFilterClient.push(`aaa_replymsg ilike '%${search}%'`)
        }
        if(clientStatus == 'rejected' && columns.includes('Failure Reason')){
          searchFilterClient.push(`aaa_server ilike '%${search}%'`)
          searchFilterClient.push(`aaa_port::text ilike '%${search}%'`)
          searchFilterClient.push(`aaa_rtt::text ilike '%${search}%'`)
          if ('no response from aaa server'.includes(search)) searchFilterClient.push(`failure_reason = 2`) 
          if ('rejected by aaa server'.includes(search)) searchFilterClient.push(`failure_reason = 3`) 
          if ('key mismatch'.includes(search)) searchFilterClient.push(`failure_reason = 1`) 
        }

        return `(${searchFilterClient.join(' or ')})`
    }

    public fetchData(data: any, fields: any, trafficRes?: any, bannedRes?: any, switchesNameRes?: any) {
        return data.map((item: any) => {
            const { traffic,bannedIncluded, switchesName } = fields;

            if (traffic && item.clientMac) {
                item['traffic'] = trafficRes[item?.clientMac];
            }
            if(bannedIncluded && item.clientMac){
                item['banned'] = bannedRes[item?.clientMac]?.banned;
                item['blockClientId'] = bannedRes[item?.clientMac]?.blockClientId;
            }
            if(switchesName && Array.isArray(item.switches) && item.switches?.length){
                item['switches'] = item.switches.map((it: any) => {
                    const infra = switchesNameRes.find((its: any) => its.infra_item_id == it.infra_id);
                    it['name'] = infra?.name;
                    return it;
                })
            }
            return item;

        })
    }
    public readonly ClientEssentialFields: string[] = ['infra_item_id', 'org_id', 'venue_id', 'userdevice_status', 'infra_category', 'client_type', 'mac','device_serial','client_name','vendor','switches','timestamp','network_id','last_status_at'];
    public readonly ClientRejectedEssentialFields: string[] = ['infra_item_id', 'org_id', 'venue_id', 'userdevice_status', 'event_type','infra_category', 'mac','device_serial','client_name','vendor','timestamp','network_id','s3_status'];

    public readonly ClientQuickFilterFields: string[] = ['all', 'connected', 'historical', 'wired', 'wireless'];

    public readonly ClientAggregationMap: object = {
        'venue_id': 'infra_cte.venue_id',
        'org_id': 'connected_devices.org_id',
        'infra_category': 'infra_cte.infra_category',
        'infra_item_id': 'infra_cte.infra_item_id',
        'client_type': 'client_type',
        'mac': 'connected_devices.mac',
        'vendor': 'vendor',
        'device_serial': 'infra_cte.mac_address as device_serial',
        'client_name': 'coalesce(userdevice_lookup.client_name, vendor) as client_name',
        'switches': 'switches',
        'timestamp': 'timestamp',
        'tried_at': 'timestamp as tried_at',
        'network_id': 'network_id',
        'channel': 'channel',
        'ipv4_addresses':'case when infra_id = -1 then null else ipv4_addresses end',
        'ipv6_addresses':'case when infra_id = -1 then null else ipv6_addresses end',
        'ip_address_ts': 'case when infra_id = -1 then null else ip_address_ts end',
        'ssid':"case when infra_category = 1 and client_type = 'wireless'  then ssid when infra_category = 1 and client_type = 'wired' then port when infra_category = 2 and jsonb_array_length(switches) = 1 then (switches->0->>'port')::text else ssid end as ssid",
        'vlan_id': "case when infra_category = 1 then vlan_id when infra_id = -1 and jsonb_array_length(switches) = 1 then ((switches->0->>'vlan')::json->>0)::int else null end as vlan_id",
        'last_status_at': 'connected_devices.last_status_at',
        'connected_time': 'coalesce(connected_devices.connected_time,0) as connected_time',
        'trace_status': `case when connected_devices.trace is not null and (connected_devices.trace->>'timestamp')::timestamptz >= NOW() - INTERVAL '24 hours' then connected_devices.trace->>'status' else null end as trace_status`,
        'radius': 'case when vlan_id = aaa_vlan_id then true else false end as radius',
        'aaa_username': 'aaa_username',
        'rssi': 'rssi',
        'failure_reason': `case when event_type = 'client.key-mismatch' then 1 when event_type = 'aaa-no-response' then 2 when event_type = 'aaa-rejected' then 3 end as failure_reason`,
        'all': `count(*)::integer as "all"`,
        'connected': `count(case when userdevice_status = 'connected' then 1 end)::integer as "connected"`,
        'historical': `count(case when userdevice_status = 'disconnected' then 1 end)::integer as "historical"`,
        'wired':`count(case when client_type = 'wired' and userdevice_status = 'connected' then 1 end)::integer as "wired"`,
        'wireless':`count(case when client_type = 'wireless' and userdevice_status = 'connected' then 1 end)::integer as "wireless"`,
        

    }
    public readonly ClientRejectedAggregationMap: object = {
        'venue_id': 'infra_cte.venue_id',
        'org_id': 'userdevice_events.org_id',
        'infra_category': 'infra_cte.infra_category',
        'infra_item_id': 'infra_cte.infra_item_id',
        'client_type': "'wireless' as client_type",
        'mac': 'userdevice_events.mac',
        'vendor': 'vendor',
        'device_serial': 'infra_cte.mac_address as device_serial',
        'client_name': 'coalesce(userdevice_lookup.client_name, vendor) as client_name',
        'timestamp': 'timestamp',
        'tried_at': 'timestamp as tried_at',
        'network_id': 'network_id',
        'channel': 'channel',
        'ipv4_addresses':'case when infra_id = -1 then null else ipv4_addresses end',
        'ipv6_addresses':'case when infra_id = -1 then null else ipv6_addresses end',
        'ip_address_ts': 'case when infra_id = -1 then null else ip_address_ts end',
        'last_status_at': 'connected_devices.last_status_at',
        'connected_time': 'coalesce(connected_devices.connected_time,0) as connected_time',
        'radius': 'false as radius',
        'aaa_username': 'aaa_username',
        'rssi': 'rssi',
        'failure_reason': `case when event_type = 'client.key-mismatch' then 1 when event_type = 'aaa-no-response' then 2 when event_type = 'aaa-rejected' then 3 end as failure_reason`,
        'trace_status': 'null::text as trace_status',
        's3_status': 's3_status',
        'venue_name':'venue_cte.venue_name',
        'connected': `count(case when userdevice_status = 'connected' then 1 end)::integer as "connected"`,
        'historical': `count(case when userdevice_status = 'disconnected' then 1 end)::integer as "historical"`,
        'wired':`count(case when client_type = 'wired' and userdevice_status = 'connected' then 1 end)::integer as "wired"`,
        'wireless':`count(case when client_type = 'wireless' and userdevice_status = 'connected' then 1 end)::integer as "wireless"`,
        

    }

    public readonly ClientColumnAliasMap: object = {
        'infra_item_id': 'infra_item_id as "infraId"',
        'venue_id': 'venue_id as "venueId"',
        'org_id': 'org_id as "orgId"',
        'device_serial': 'device_serial as "macAddress"',
        'infra_category': 'infra_category as "infraCategory"',
        'mac': 'mac as "clientMac"', 
        'client_type': 'client_type as "clientType"',
        'userdevice_status': 'userdevice_status as "userdeviceStatus"',
        'client_name': 'client_name as "clientName"',
        'timestamp': 'timestamp as "lastReportedTime"',
        'ipv4_addresses':'ipv4_addresses as "ipv4Address"',
        'ipv6_addresses':'ipv6_addresses as "ipv6Address"',
        'ip_address_ts':'ip_address_ts as "ipAddressAt"',
        'vlan_id':'vlan_id as "vlanId"',
        'last_status_at':'last_status_at as "lastStatusAt"',
        'connected_time':'connected_time as "connectedTime"',
        'aaa_username':'aaa_username as "aaaUsername"',
        'network_id':'network_id as "networkId"',
        'failure_reason':'failure_reason as "failureReason"',
        'aaa_replymsg':'aaa_replymsg as "aaaReplyMessage"',
        'aaa_server':'aaa_server as "aaaServer"',
        'aaa_port':'aaa_port as "aaaPort"',
        'aaa_rtt': 'aaa_rtt as "aaaRTT"',
        's3_status':'s3_status as "status"',
        'venue_name':'venue_name as "venueName"',
        'org_name':'org_name as "orgName"',
        'infra_display_name':'infra_display_name as "infraName"',
        'first_connected_at':'first_connected_at as "firstConnectedAt"',
        'tried_at': 'tried_at as "triedAt"',
        'trace_status': 'trace_status as "tracesStatus"',
        'mpsk_metadata': 'mpsk_metadata as "mpskMetadata"',

    }

    public readonly ClientAttrColumnMap: { [attribute: string]: string[] } = (() => {
        const key_value = {
            'Name':['client_name','vendor'],
            'Network': ['ssid'],
            'VLAN': ['vlan_id','radius'],
            'Band': ['band'],
            'Channel': ['channel'],
            'Connected': ['connected_time','last_status_at'],
            'Tried At': ['tried_at'],
            'Failure Reason': ['failure_reason','aaa_server','aaa_port','aaa_rtt','aaa_username'],
            'RSSI': ['rssi'],
            'AAA Reply': ['aaa_replymsg'],
            'Identity': ['aaa_username','mpsk_metadata'],
            'IP Address':['ipv4_addresses','ipv6_addresses','ip_address_ts'],
            'Venue':['venue_name','venue_type'],
            'Organization':['org_name','org_type_id'],
            'Infrastructure':['infra_display_name'],
            'First Connected At':['first_connected_at'],
            'Traces Status':['trace_status']
           };
    
        // Create and return a Proxy to handle missing attributes gracefully
        return new Proxy<{ [attribute: string]: string[] }>(key_value, {
            get: (obj: { [attribute: string]: string[] }, prop: string): string[] => {
                return (prop in obj ? obj[prop] : []) as string[];
            }
        });
    })();

    public readonly ClientSortColumnMap: { [attribute: string]: {value: string, swapOrder?: boolean}[] } = (() => {
        // Key-value mapping of attributes to SQL sort expressions
        const key_value: { [attribute: string]: {value: string, swapOrder?: boolean}[] } = {
            'Name': [{value: 'lower(client_name)'}],
            'Mac': [{value: 'mac'}],
            'Band': [{value: 'lower(band)'}],
            'Channel': [{value: 'channel::int'}],
            'Connected': [{value: 'last_status_at', swapOrder: true}],
            'RSSI': [{value: 'rssi::int'}],
            'VLAN': [{value: 'vlan_id'}],
            'Network': [{value: 'ssid'}],
            'Venue': [{value: 'lower(venue_name)'}],
            'Organization': [{value: 'lower(org_name)'}],
            'Infrastructure': [{value: 'lower(infra_display_name)'}],
            'Identity': [{value: 'case when aaa_username is null then 1 else 0 end, lower(aaa_username)'}],
            'First Connected At': [{value: 'first_connected_at'}]
        };

        // Create and return a Proxy to handle missing attributes gracefully
        return new Proxy<{ [attribute: string]: {value: string, swapOrder?: boolean}[] }>(key_value, {
            get: (obj: { [attribute: string]: {value: string, swapOrder?: boolean}[] }, prop: string): {value: string, swapOrder?: boolean}[] => {
                // Return 'Name' sort expression by default for unknown attributes
                return (prop in obj ? obj[prop] : obj['Connected']) as {value: string, swapOrder?: boolean}[];
            }
        });
    })();
    public readonly ClientRejectedSortColumnMap: { [attribute: string]: {value: string, swapOrder?: boolean}[] } = (() => {
        // Key-value mapping of attributes to SQL sort expressions
        const key_value: { [attribute: string]: {value: string, swapOrder?: boolean}[] } = {
            'Name': [{value: 'lower(client_name)'}],
            'Mac': [{value: 'mac'}],
            'Band': [{value: 'lower(band)'}],
            'Channel': [{value: 'channel::int'}],
            'Tried At': [{value: 'tried_at', swapOrder: true}],
            'RSSI': [{value: 'rssi::int'}],
            'VLAN': [{value: 'vlan_id'}],
            'Network': [{value: 'ssid'}],
            'Failure Reason': [{value: 'failure_reason'}],
            'Venue': [{value: 'lower(venue_name)'}],
            'Organization': [{value: 'lower(org_name)'}],
            'Infrastructure': [{value: 'lower(infra_display_name)'}],
            'AAA Reply': [{value: 'case when aaa_replymsg is null then 1 else 0 end, lower(aaa_replymsg)'}],
            'Identity': [{value: 'case when aaa_username is null then 1 else 0 end, lower(aaa_username)'}]
        };

        // Create and return a Proxy to handle missing attributes gracefully
        return new Proxy<{ [attribute: string]: {value: string, swapOrder?: boolean}[] }>(key_value, {
            get: (obj: { [attribute: string]: {value: string, swapOrder?: boolean}[] }, prop: string): {value: string, swapOrder?: boolean}[] => {
                // Return 'Name' sort expression by default for unknown attributes
                return (prop in obj ? obj[prop] : obj['Tried At']) as {value: string, swapOrder?: boolean}[];
            }
        });
    })();


}