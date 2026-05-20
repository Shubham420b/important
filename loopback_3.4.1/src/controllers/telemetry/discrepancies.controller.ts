import {
    inject
} from "@loopback/core";

import {
    repository
} from "@loopback/repository";

import {
    get,
    param,
    post,
    Request,
    requestBody,
    response,
    RestBindings,
    SchemaObject
} from "@loopback/rest";

import PromisePool from "@supercharge/promise-pool/dist";
import {
    infraItemIdProperty,
    organizationRequestProperty,
    organizationResponseProperty,
    orgIdProperty,
    venueIdProperty,
    venueProperty,
    infraProperty
} from "../../models";

import {
    OrganizationMasterDBRepository,
    VenueMasterDBRepository,
    InfrastructureMasterDBRepository
} from "../../repositories";


import {
    BaseLogger
} from '../../logging';
import { authenticate, AuthenticationBindings } from "@loopback/authentication";
import { STATUS_DEMO, STATUS_MAPPING, STATUS_PENDING } from "../../constants";
import moment from "moment";
import { APIClient, APIClientBindings, RedisBindings, RedisClientHandler } from "../../components";


export class DiscrepanciesController extends BaseLogger {
    constructor(
        @repository(OrganizationMasterDBRepository) private organizationMasterDBRepository: OrganizationMasterDBRepository,
        @repository(VenueMasterDBRepository) public venueMasterDBRepository: VenueMasterDBRepository,
        @repository(InfrastructureMasterDBRepository) public infrastructureMasterDBRepository: InfrastructureMasterDBRepository,
        @inject(RestBindings.Http.REQUEST) private req: Request,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext,
        @inject(RedisBindings.CLIENT_HANDLER) private RedisClient: RedisClientHandler
    ) {
        currentUser = currentUser || {}
        super({ method: currentUser.method, identifier: `user:${currentUser?.identityId || 'system'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }
    toArray(data: string) {
        if (!data || typeof data != 'string') {
            return []
        }
        const format = /[!@#$ %^&*()_+\-=\[\]{};':"\\/.<>\/?]/;
        if (format.test(data)) {
            this.error(`Invalid data: ${data}. data should be comma seperated`)
            return []
        }
        var tmp_data: any = data.split(',');
        if (!tmp_data || !Array.isArray(tmp_data) || (Array.isArray(tmp_data) && !tmp_data.length)) {
            this.error(`Error: No data for operation`);
            return [];
        } else {
            tmp_data = tmp_data.filter((item: any) => Util.isNumeric(item)).map((item: any) => Number(item))
            return Array.from(new Set(tmp_data))
        }
    }
    async createVenue(data: any, identityId: string = 'unknown') {
        try {
            this.info(`createVenue: [${identityId}] [${data?.venueId}] : ${JSON.stringify(data)}`);
            let requiredData = Util._objectWithProperties(data, ['orgId', 'venueName', 'venueId', 'parentVenueId', 'venueType', 'state', 'leafNode', 'country', 'venueAddress', 'parentPath', 'timeZone', 'excludeBilling', 'vstack']);
            requiredData = Util._objectWithoutUndefined(requiredData, ['orgId', 'venueName', 'venueId', 'parentVenueId', 'venueType', 'state', 'leafNode', 'country', 'venueAddress', 'parentPath', 'timeZone', 'excludeBilling', 'vstack'])
            requiredData.venueName = requiredData?.venueName || data['name'] || ''
            requiredData.venueAddress = requiredData.venueAddress || data["address"] || {}

            if (requiredData.venueAddress) {
                let addr = requiredData.venueAddress
                if (addr && typeof addr == 'string') {
                    requiredData.venueAddress = JSON.parse(addr) || {}
                }
            }
            const response = await this.venueMasterDBRepository.create(requiredData)
            this.debug(`createVenue: [${identityId}] [${data?.venueId}] : ${JSON.stringify(response)}`);

            //set leaf node of the parent to false when child venue is created
            if (requiredData.parentVenueId) {
                let parentPath = await this.venueMasterDBRepository.execute(`with recursive parent_info AS
                    (
                        select venue_id, parent_venue_id, 1 as depth
                            from "Venue" where venue_id = ${requiredData.venueId} and is_active = true
                        union all
                        select
                            venue.venue_id, venue.parent_venue_id, depth + 1 as depth
                            from parent_info
                                inner join "Venue" venue on
                                (parent_info.parent_venue_id = venue.venue_id and venue.is_active = true)
                    ),
                    sort_venue as (
                        select * from parent_info where parent_venue_id is not null order by depth desc
                    )
                    select coalesce(array_agg(parent_venue_id),'{}') as parent_path from sort_venue`)
                parentPath = parentPath[0]?.parent_path || []
                const safeVenueId = parseInt(requiredData.venueId, 10);
                const safeParentPath = parentPath.map((id: any) => parseInt(id, 10)).filter((id: number) => !isNaN(id));
                await this.organizationMasterDBRepository.execute(`UPDATE "Venue" SET children = array_append(children, $1), leaf_node = false where venue_id in (${safeParentPath.join(',')})`, [safeVenueId])
                await this.organizationMasterDBRepository.execute(`UPDATE "Venue" SET parent_path = '{${safeParentPath.join(',')}}' where venue_id = $1`, [safeVenueId])
            }
        } catch (e) {
            this.error(`createVenue: [${identityId}] [${data?.venueId}] Telemetry Service Error: `, e);
        }
    }

    async updateVenue(data: any, identityId: string = 'unknown') {
        try {
            this.info(`updateVenue: [${identityId}] [${data?.venueId}] Kafka Topic Subscribed in Telemetry Service Data: ${JSON.stringify(data)}`);
            let requiredData = Util._objectWithProperties(data, ['orgId', 'venueName', 'venueId', 'state', 'leafNode', 'country', 'venueAddress', 'parentPath', 'timeZone', 'excludeBilling']);
            requiredData.venueName = requiredData?.venueName || data['name'] || undefined
            requiredData.isActive = true
            requiredData = Util._objectWithoutUndefined(requiredData, ['orgId', 'venueName', 'venueId', 'isActive', 'state', 'leafNode', 'country', 'venueAddress', 'parentPath', 'timeZone', 'excludeBilling'])
            const id = Util._objectWithProperties(data, ['venueId'])

            this.info(`updateVenue: [${identityId}] [${data?.venueId}] Telemetry Service Required Data: ${JSON.stringify(requiredData)}`);

            const response = await this.venueMasterDBRepository.updateById(id.venueId, requiredData);
            this.debug(`updateVenue: [${identityId}] [${data?.venueId}] Telemetry Service Response: ${JSON.stringify(response)}`);
        } catch (e) {
            this.error(`updateVenue: [${identityId}] [${data?.venueId}] Telemetry Service Error: `, e);
        }
    }

    async deleteVenue(data: any, identityId: string = 'unknown') {
        try {
            this.info(`deleteVenue: [${identityId}] [${data?.venueId}] : ${JSON.stringify(data)}`);

            const venueRes = await this.venueMasterDBRepository.findById(data.venueId)
            if (venueRes?.parentVenueId != null) {
                let parentPath = await this.venueMasterDBRepository.execute(`with recursive parent_info AS
                    (
                        select venue_id, parent_venue_id, 1 as depth
                            from "Venue" where venue_id = ${data.venueId} and is_active = true
                        union all
                        select
                            venue.venue_id, venue.parent_venue_id, depth + 1 as depth
                            from parent_info
                                inner join "Venue" venue on
                                (parent_info.parent_venue_id = venue.venue_id and venue.is_active = true)
                    ),
                    sort_venue as (
                        select * from parent_info where parent_venue_id is not null order by depth desc
                    )
                    select coalesce(array_agg(parent_venue_id),'{}') as parent_path from sort_venue`)
                parentPath = parentPath[0]?.parent_path || []
                const safeDelVenueId = parseInt(data.venueId, 10);
                const safeDelParentPath = parentPath.map((id: any) => parseInt(id, 10)).filter((id: number) => !isNaN(id));
                await this.venueMasterDBRepository.execute(`update "Venue" set children = array_remove(children, $1), leaf_node = case when array_length(children, 1) = 1 then true else leaf_node end where venue_id in (${safeDelParentPath.join(',')})`, [safeDelVenueId])
            }
            const safeVenueId2 = parseInt(data.venueId, 10);
            await this.venueMasterDBRepository.execute(`update "Venue" set is_active = false where venue_id = $1`, [safeVenueId2])
            const infraRes: any = await this.venueMasterDBRepository.execute(`select mac_address, infra_item_id, status, infra_category, real_infra, infra_display_name, enabled from "Infrastructure" where venue_id = $1 and is_active = true`, [safeVenueId2])
            if (infraRes.length) {

                const orgRes = await this.organizationMasterDBRepository.findById(venueRes?.orgId)

                if (orgRes?.orgTypeId == CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID || (!data?.vwhVenueId && !data?.vwhOrgId)) {
                    await this.venueMasterDBRepository.execute(`update "Infrastructure" set is_active = false where venue_id = $1 and is_active = true`, [safeVenueId2]);
                } else {
                    if (data.vwhVenueId && data.vwhOrgId) {
                        await this.venueMasterDBRepository.execute(`update "Infrastructure" set venue_id = $1, org_id = $2 where venue_id = $3 and is_active = true`, [parseInt(data.vwhVenueId, 10), parseInt(data.vwhOrgId, 10), safeVenueId2])
                    }
                }
                const timestamp = moment().utc().format('YYYY-MM-DD HH:mm:ss')
                const updateAlarmQuery =
                    `
                    with update_rows as (
                        update public."alerts"
                        set alert_status = 'acknowledge', updated_at = '${timestamp}', is_active = false
                        where venue_id = ${data.venueId} and alert_status = 'open'
                        returning *
                    )
                    insert into public."closed_alerts"
                    select * FROM update_rows
                    returning id
                `
                let alarmRes: any = await this.venueMasterDBRepository.execute(updateAlarmQuery)
                this.debug(`deleteVenue: [${identityId}] [${data?.venueId}] Inserted alarms in closed_alerts | Result: ${JSON.stringify(alarmRes)}`);

                if (alarmRes.length > 0) {
                    let deleteQuery = Util.flushAlertsById(alarmRes)
                    let deleteRes = await this.venueMasterDBRepository.execute(deleteQuery)
                    this.debug(`deleteVenue: [${identityId}] [${data?.venueId}] Delete alarms by ids from alerts | Result: ${JSON.stringify(deleteRes)}`);
                } else {
                    this.debug(`deleteVenue: [${identityId}] [${data?.venueId}] No alarms to move to closed_alerts`);
                }

                const { } = PromisePool.withConcurrency(Math.min(10, infraRes?.length))
                    .for(infraRes)
                    .process(async (infra: any) => {
                        var macAddress = infra.mac_address;

                        const isShell = infra.mac_address ? false : true;
                        const redisKey = macAddress ?? infra.infra_item_id;
                        // get dhcp and uptime values before deleting stats
                        const statsFields = await this.RedisClient.get(redisKey.toString() + "_stats").catch((redisErr: any) => {
                            this.error(`deleteVenue: [${identityId}] Error fetching stats values: ${redisKey}_stats: `, redisErr)
                        });;

                        const uptime = statsFields.uptime || null;
                        const dhcpVsiObject = statsFields.dhcp_vsi_object || null;

                        await this.RedisClient.delKey(redisKey.toString()).catch((redisErr: any) => {
                            this.debug(`deleteVenue: [${identityId}] Delete Redis Hash For MAC Address:[${redisKey}]:`, redisErr)
                        })
                        if (!isShell) {
                            await this.RedisClient.delKey(redisKey.toString() + "_stats").catch((redisErr: any) => {
                                this.error(`deleteVenue: [${identityId}] del redis for key: ${redisKey}_stats: `, redisErr)
                            })

                            await this.RedisClient.delKey(redisKey.toString() + "_dns_unreachable").catch((redisErr: any) => {
                                this.error(`deleteVenue: [${identityId}] del redis for key: ${redisKey}_dns_unreachable: `, redisErr)
                            })
                        }
                        if (orgRes?.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
                           if(!isShell){
                            
                            try {


                                // moving clients to disconnected state
                                if (infra.infra_category == 1) {
                                    await this.infrastructureMasterDBRepository.execute(`
                                    with disconnected_ap_ue_event as (
                                    select org_id,venue_id,infra_id,device_serial,mac,vendor,now()::timestamp as timestamp,
                                    'disconnected' as userdevice_status,
                                    'pipeline.ap.down' as event_type,
                                    'Minor' as impact,
                                     case when client_type = 'wired' then port else null end as port,
                                     ssid, band, channel
                                     from device_realtime_clients_new where device_serial = '${infra.mac_address}' and userdevice_status = 'connected' and infra_id != -1      
                                     ),
                                    inserted_ap_ue_event as (
                                    insert into userdevice_events
                                    (timestamp, org_id,venue_id,infra_id,device_serial,userdevice_status,mac,vendor,event_type,impact, ssid, band, channel, port)
                                    select timestamp,org_id, venue_id,
                                    infra_id,
                                    device_serial,
                                    userdevice_status,
                                    mac, vendor,
                                    event_type,
                                    impact,
                                    ssid, band, channel, port
                                    from disconnected_ap_ue_event
                                    returning *
                                    )
                                    update device_realtime_clients_new drcn
                                    set userdevice_status = 'disconnected',
                                    timestamp = iue.timestamp,
                                    last_status_at = iue.timestamp,
                                    event_type = 'pipeline.ap.down'
                                    from inserted_ap_ue_event iue
                                    where drcn.mac = iue.mac and drcn.device_serial = iue.device_serial
                                    `);
                                } else if (infra.infra_category == 2) {
                                    await this.infrastructureMasterDBRepository.execute(`
                                    with disconnected_ue_event as (
                                    select org_id,venue_id,infra_id,device_serial,mac,vendor,now()::timestamp as timestamp,
                                    'disconnected' as userdevice_status,
                                    'pipeline.switch.down' as event_type,
                                    'Minor' as impact,
                                    port,vlan
                                    from device_switch_clients where device_serial = '${infra.mac_address}' and userdevice_status = 'connected'         
                                    ),
                                    inserted_ue_event as (
                                    insert into userdevice_events
                                    (timestamp, org_id,venue_id,infra_id,device_serial,userdevice_status,mac,vendor,event_type,impact,port,vlan)
                                    select disconnected_ue_event.timestamp,
                                    disconnected_ue_event.org_id,
                                    disconnected_ue_event.venue_id,
                                    disconnected_ue_event.infra_id,
                                    disconnected_ue_event.device_serial,
                                    disconnected_ue_event.userdevice_status,
                                    disconnected_ue_event.mac,
                                    disconnected_ue_event.vendor,
                                    disconnected_ue_event.event_type,
                                    disconnected_ue_event.impact,
                                    disconnected_ue_event.port,
                                    disconnected_ue_event.vlan
                                    from disconnected_ue_event
                                    left join device_realtime_clients_new drcn
                                    on (disconnected_ue_event.mac = drcn.mac and disconnected_ue_event.org_id = drcn.org_id)
                                    where drcn.infra_id is null or drcn.infra_id = -1
                                    ),
                                    update_disconnected_ue as (
                                    update device_switch_clients dsc
                                    set userdevice_status = 'disconnected',
                                    timestamp = iue.timestamp
                                    from disconnected_ue_event iue
                                    where dsc.mac = iue.mac and dsc.device_serial = iue.device_serial
                                    returning dsc.mac,dsc.device_serial, dsc.org_id
                                    ),
                                    connected_ue as(
                                    select
                                    min(timestamp) as timestamp,
                                    min(vendor) as vendor,
                                    device_switch_clients.mac,
                                    jsonb_agg(
                                    json_build_object(
                                    'infra_id',infra_id,
                                    'mac_address',device_switch_clients.device_serial,
                                    'port', port,
                                    'vlan', vlan,
                                    'last_connected',timestamp
                                    )) as switches
                                    from device_switch_clients join update_disconnected_ue udcue
                                    on (device_switch_clients.mac = udcue.mac and device_switch_clients.device_serial != udcue.device_serial  and userdevice_status = 'connected')
                                    group by device_switch_clients.mac,device_switch_clients.org_id
                                    ),
                                    connected_ue_with_meta_data as(
                                    select connected_ue.*, mac_address as device_serial, org_id,venue_id,-1 as infra_id from connected_ue
                                    left join public."Infrastructure" infra
                                    on((switches->0->>'infra_id')::integer = infra.infra_item_id)
                                    ),
                                    withisolateue as (
                                    select coalesce(cue.mac, update_disconnected_ue.mac) as mac,
                                    cue.switches, cue.timestamp,cue.vendor,
                                    cue.device_serial, cue.org_id, cue.venue_id,cue.infra_id from update_disconnected_ue
                                    left join connected_ue_with_meta_data cue
                                    on (cue.mac = update_disconnected_ue.mac)
                                    ),
                                    realtime_disconnect_ue as (
                                    select udue.mac, udue.org_id from update_disconnected_ue udue
                                    left join  connected_ue_with_meta_data cue
                                    on (cue.mac = udue.mac and cue.org_id = udue.org_id)
                                    where cue.mac is null
                                    group by udue.mac, udue.org_id
                                    ),
                                    realtime_connect_ue as (
                                    select * from connected_ue_with_meta_data
                                    ),
                                    update_disconnect_wireless_ue as (
                                    update device_realtime_clients_new
                                    set switches = case when device_realtime_clients_new.userdevice_status = 'connected' then null else device_realtime_clients_new.switches end
                                    from realtime_disconnect_ue rdcue
                                    where device_realtime_clients_new.mac = rdcue.mac and device_realtime_clients_new.org_id = rdcue.org_id and device_realtime_clients_new.client_type = 'wireless'
                                    ),
                                    update_disconnect_wired_ue as (
                                    update device_realtime_clients_new drcnw
                                    set switches = case when (drcnw.userdevice_status = 'connected' and drcnw.infra_id != -1 ) then null else drcnw.switches end,
                                    userdevice_status = case when drcnw.infra_id = -1 then 'disconnected' else drcnw.userdevice_status end,
                                    timestamp = now()::timestamp,
                                    last_status_at = case when drcnw.infra_id = -1 then now()::timestamp  else drcnw.last_status_at end,
                                    event_type = case when drcnw.infra_id = -1 then 'pipeline.switch.down'  else drcnw.event_type end
                                    from realtime_disconnect_ue rdcue
                                    where drcnw.mac = rdcue.mac and drcnw.org_id = rdcue.org_id and drcnw.client_type = 'wired'
                                    ),
                                    update_json_only as (
                                    update device_realtime_clients_new drcnj
                                    set switches = rcue.switches
                                    from realtime_connect_ue rcue
                                    where drcnj.mac = rcue.mac and drcnj.org_id = rcue.org_id and (drcnj.client_type = 'wireless' or (drcnj.infra_id != -1 and drcnj.userdevice_status = 'connected'))
                                    )
                                    update device_realtime_clients_new drcn
                                    set
                                    timestamp = now()::timestamp,
                                    last_status_at = rcue.timestamp,
                                    org_id = rcue.org_id,
                                    venue_id = rcue.venue_id,
                                    infra_id = rcue.infra_id,
                                    device_serial = rcue.device_serial,
                                    event_type = 'client.join.pipeline',
                                    switches = rcue.switches,
                                    userdevice_status = 'connected'
                                    from realtime_connect_ue rcue
                                    where drcn.mac = rcue.mac and drcn.org_id = rcue.org_id and drcn.client_type = 'wired' and (drcn.infra_id = -1 or drcn.userdevice_status = 'disconnected')
                                    `);
                                }
                                this.debug(`deleteVenue: [${identityId}][${macAddress}] marked ue as disconnect`)

                            } catch (e) {
                                this.warn(`deleteVenue: [${identityId}][${macAddress}] unable to mark the ue as disconnect:  `, e)

                            }
                        }
                            const redisPayload = (() => {
                                const payload: any = { "is_supported_by_cloud": "true" };
                                payload['infra_id'] = infra.infra_item_id;
                                if (data?.vwhOrgId != undefined)
                                    payload['org_id'] = data.vwhOrgId;
                                if (data?.vwhVenueId != undefined)
                                    payload['venue_id'] = data.vwhVenueId;
                                payload['infra_name'] = infra?.infra_display_name;
                                payload['enabled'] = infra?.enabled?.toString().toLowerCase();
                                payload['org_type_id'] = CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID

                                payload['infra_category'] = infra?.infra_category;
                                payload['is_real_infra'] = infra?.real_infra.toString();
                                return payload;
                            })();
                            await this.RedisClient.set(redisKey.toString(), redisPayload).catch((redisErr: any) => {
                                this.error(`deleteVenue: [${identityId}] set redis for key: ${redisKey}: `, redisErr)
                            })

                        }

                        if(!isShell){
                        let statsPayload = {} as any;
                        if (infra.status != null) { statsPayload['infra_status'] = infra.status }
                        if (uptime != null) { statsPayload['uptime'] = uptime }
                        if (dhcpVsiObject != null) { statsPayload['dhcp_vsi_object'] = dhcpVsiObject }
                        this.info(`deleteVenue: [${identityId}] statsPayload: ${JSON.stringify(statsPayload)}`);

                        await this.RedisClient.set(macAddress.toString() + "_stats", statsPayload).catch((redisErr: any) => {
                            this.error(`deleteVenue: [${identityId}] set redis for key: ${macAddress}_stats: `, redisErr)
                        })
                    }
                    })

            }
            this.debug(`deleteVenue: [${identityId}] [${data?.venueId}] deleted venue`);

        } catch (e) {
            this.error(`deleteVenue: [${identityId}] [${data?.venueId}]:`, e);
        }
    }
    async createOrg(data: any, identityId: string = 'unknown') {
        try {
            this.info(`createOrg: [${identityId}] [${data?.orgId}] data: ${JSON.stringify(data)}`)
            let requiredData = Util._objectWithProperties(data, ['orgId', 'orgDisplayName', 'parentOrgId', 'orgTypeId', 'state', 'notes', 'leafNode', 'createdAt', 'orgAddress'])
            requiredData.orgDisplayName = requiredData?.orgDisplayName || data["displayName"] || ''
            requiredData = Util._objectWithoutUndefined(requiredData, ['orgId', 'orgDisplayName', 'parentOrgId', 'orgTypeId', 'state', 'notes', 'leafNode', 'createdAt', 'orgAddress'])

            requiredData.orgAddress = requiredData.orgAddress || data["address"] || {}

            if (requiredData.orgAddress) {
                let addr = requiredData.orgAddress
                if (addr && typeof addr == 'string') {
                    requiredData.orgAddress = JSON.parse(addr) || {}
                }
            }
            if ([CONSTANT.LEVEL_TYPE.MSP.ID, CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID].includes(requiredData.orgTypeId)) {
                requiredData.mspId = requiredData.parentOrgId
            }
            const response = await this.organizationMasterDBRepository.create(requiredData);
            this.debug(`createOrg: [${identityId}] [${data?.orgId}] created org`)

            const parentPathUpdateQuery = `with recursive parent_info AS
                        (select org_id, parent_org_id, 1 as depth
                        from "Organization" where org_id = ${requiredData.orgId} and is_active = true
                        union all
                        select
                        org.org_id, org.parent_org_id, depth + 1 as depth
                        from parent_info
                        inner join "Organization" org on
                        (parent_info.parent_org_id = org.org_id and org.is_active = true)
                        ),
                        sort_org as (
                        select * from parent_info where parent_org_id is not null order by depth desc
                        )
                        select coalesce(array_agg(parent_org_id),'{}') as parent_path from sort_org`
            let parentPath = await this.organizationMasterDBRepository.execute(parentPathUpdateQuery)
            parentPath = parentPath[0].parent_path || [];

            if (parentPath && parentPath?.length > 0 && requiredData.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
                const safeOrgId = parseInt(requiredData.orgId, 10);
                const safeOrgParentPath = parentPath.map((id: any) => parseInt(id, 10)).filter((id: number) => !isNaN(id));
                await this.organizationMasterDBRepository.execute(`UPDATE "Organization" SET children = array_append(children, $1), leaf_node = false where org_id in (${safeOrgParentPath.join(',')})`, [safeOrgId])
                this.debug(`createOrg: [${identityId}] [${data?.orgId}] updated parent org children and leaf node`)
                await this.organizationMasterDBRepository.execute(`UPDATE "Organization" SET parent_path = '{${safeOrgParentPath.join(',')}}' where org_id = $1`, [safeOrgId])
                this.debug(`createOrg: [${identityId}] [${data?.orgId}] set parent path of the given org`)
            }
            if (requiredData.orgTypeId == CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
                await this.organizationMasterDBRepository.execute(`
                    with recursive parent_info AS
                    (
                        select org_id, parent_org_id, org_type_id, 1 as depth
                            from "Organization" where  org_id = $1 and is_active = true
                        union all
                        select
                            org.org_id, org.parent_org_id, org.org_type_id, depth + 1 as depth
                            from parent_info
                                inner join "Organization" org on
                                (parent_info.parent_org_id = org.org_id and org.is_active = true)
                    ),
                    sort_org as (
                        select * from parent_info order by depth asc
                    ),
                    updated_org as (
                        select $1 as org_id, org_id as msp_id from sort_org where org_type_id != 3 limit 1
                    )
                    update "Organization"
                    set msp_id = updated_org.msp_id
                    from updated_org
                    where "Organization".org_id = updated_org.org_id
                    `, [parseInt(requiredData.orgId, 10)])
                this.debug(`createOrg: [${identityId}] [${data?.orgId}] set msp id of the given org`)
            }

            this.debug(`createOrg: [${identityId}] [${data?.orgId}] done`)
        } catch (e) {
            this.error(`createOrg: [${identityId}] [${data?.orgId}]: `, e)
        }
    }

    async updateOrg(data: any, identityId: string = 'unknown') {
        try {
            this.info(`updateOrg: [${identityId}] [${data?.orgId}] data: ${JSON.stringify(data)}`)
            let requiredData = Util._objectWithProperties(data, ['orgId', 'orgDisplayName', 'state', 'leafNode', 'notes', 'orgAddress'])
            requiredData.orgDisplayName = requiredData?.orgDisplayName || data["displayName"] || undefined
            requiredData.isActive = true
            requiredData.orgDisplayName = requiredData?.orgDisplayName || data['displayName'] || undefined
            requiredData = Util._objectWithoutUndefined(requiredData, ['orgId', 'orgDisplayName', 'isActive', 'state', 'leafNode', 'notes', 'orgAddress'])

            requiredData.orgAddress = requiredData?.orgAddress || data["address"] || undefined
            if (requiredData.orgAddress) {
                let addr = requiredData.orgAddress
                if (addr && typeof addr == 'string') {
                    requiredData.orgAddress = JSON.parse(addr) || undefined
                }
            }
            if (requiredData.orgAddress == undefined) {
                delete requiredData.orgAddress;
            }
            const id = Util._objectWithProperties(data, ['orgId'])
            this.info(`updateOrg: [${identityId}] [${data?.orgId}] Telemetry Service Data: ${JSON.stringify(requiredData)}`);
            const response = await this.organizationMasterDBRepository.updateById(id.orgId, requiredData)
            this.info(`updateOrg: [${identityId}] [${data?.orgId}] response: ${JSON.stringify(response)}`)
        } catch (e) {
            this.error(`updateOrg: [${identityId}] [${data?.orgId}]:`, e)
        }
    }

    async deleteOrg(data: any, identityId: string = 'unknown') {
        try {
            this.info(`deleteOrg: [${identityId}] [${data?.orgId}] data: ${JSON.stringify(data)}`);
            let requiredData = {} as any
            requiredData.isActive = false
            this.info(`deleteOrg: [${identityId}] [${data?.orgId}] : ${JSON.stringify(requiredData)}`);
            const id = Util._objectWithProperties(data, ['orgId'])
            const orgData = await this.organizationMasterDBRepository.findOne({ where: { orgId: id.orgId, isActive: true } });
            const response = await this.organizationMasterDBRepository.updateById(id.orgId, requiredData);
            const safeDelOrgId = parseInt(data.orgId, 10);
            const infraRes: any = await this.venueMasterDBRepository.execute(`select mac_address, infra_item_id from "Infrastructure" where org_id = $1 and is_active = true`, [safeDelOrgId])
            await this.venueMasterDBRepository.updateAll({ isActive: false }, { orgId: data.orgId });
            await this.infrastructureMasterDBRepository.updateAll({ isActive: false }, { orgId: data.orgId });
            if (orgData?.parentOrgId && orgData?.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
                const safeDelOrgParentPath = (orgData?.parentPath || []).map((id: any) => parseInt(id, 10)).filter((id: number) => !isNaN(id));
                if (safeDelOrgParentPath.length) {
                    await this.organizationMasterDBRepository.execute(`update "Organization" set children = array_remove(children, $1), leaf_node = case when array_length(children, 1) = 1 then true else leaf_node end where org_id in (${safeDelOrgParentPath.join(',')})`, [safeDelOrgId])
                }
            }

            if (data?.orgTypeId == CONSTANT.LEVEL_TYPE.MSP.ID) {
                this.organizationMasterDBRepository.execute(`delete from webhooks where org_id = $1`, [safeDelOrgId]);
                this.organizationMasterDBRepository.execute(`delete from mqtt where org_id = $1`, [safeDelOrgId]);
            }
            if (infraRes?.length > 0) {
                const { } = PromisePool.withConcurrency(Math.min(10, infraRes?.length))
                    .for(infraRes)
                    .process(async (infra: any) => {
                        var macAddress = infra.mac_address;
                        const isShell = infra.mac_address ? false : true;
                        const redisKey = isShell ? infra?.infra_item_id : infra?.macAddress;
                        await this.RedisClient.delKey(redisKey.toString()).catch((redisErr: any) => {
                            this.error(`deleteOrg: [${identityId}][${data?.orgId}] Delete Redis Hash For MAC Address:[${macAddress}]:`, redisErr)
                        })
                        await this.RedisClient.delKey(redisKey.toString() + "_stats").catch((redisErr: any) => {
                            this.error(`deleteOrg: [${identityId}][${data?.orgId}] del redis for key: ${redisKey}_stats: `, redisErr)
                        })

                        await this.RedisClient.delKey(redisKey.toString() + "_dns_unreachable").catch((redisErr: any) => {
                            this.error(`deleteOrg: [${identityId}][${data?.orgId}] del redis for key: ${redisKey}_dns_unreachable: `, redisErr)
                        })
                    })
            }
            this.debug(`deleteOrg: [${identityId}] [${data?.orgId}] Telemetry Service Response : ${JSON.stringify(response)}`);
        } catch (e) {
            this.error(`deleteOrg: [${identityId}] [${data?.orgId}]:`, e);
        }
    }

    async createInfra(data: any, identityId: string = 'unknown') {
        const _infraItemId = data['infraItemId']
        try {
            let requiredData = Util._objectWithProperties(data, ["infraItemId", "infraDisplayName", "venueId", "macAddress", "orgId", "infraCategory", "realInfra", "infraTypeId", "type", "sourceId", "status", "assetTag", "serialNumber", "enabled", "infraType", "provisioned"]);
            const isShell = requiredData?.macAddress ? false : true;
            const redisKey = isShell ? requiredData?.infraItemId : requiredData?.macAddress;
            if (isShell) {
                requiredData.status = 'shell';
            }
            let infra_status = requiredData?.status
            if (!infra_status) {
                infra_status = requiredData.realInfra == true ? STATUS_PENDING : STATUS_DEMO
            }
            requiredData.status = STATUS_MAPPING[infra_status] ?? infra_status;

            requiredData = { ...requiredData, installed: false, photos: false, initialized: false, validated: false };

            if (requiredData.status == 'shell') {
                requiredData.initialized = null;
                requiredData.validated = null;
                requiredData.photos = null;
            }
            else if (requiredData?.status == 'demo') {
                requiredData.initialized = null;
                requiredData.validated = null;
            } else if (requiredData.infraCategory == 2 && requiredData?.status != 'demo') {
                requiredData.validated = null;
            }
            if (requiredData.status == 'connected') {
                requiredData.initialized = true;
            }
            this.info(`createInfrastructure: [${identityId}] [${data?.infraItemId}] payload: ${JSON.stringify(requiredData)}`);
            await this.infrastructureMasterDBRepository.create(requiredData);

            this.debug(`createInfrastructure: [${identityId}] [${data?.infraItemId}] created infra`);
            await this.RedisClient.delKey(redisKey.toString()).catch((redisErr: any) => {
                this.error(`createInfrastructure: [${identityId}][${_infraItemId}] del redis for key: ${redisKey}: `, redisErr)
            })

            await this.RedisClient.delKey(redisKey.toString() + "_dns_unreachable").catch((redisErr: any) => {
                this.error(`createInfrastructure: [${identityId}][${_infraItemId}] del redis for key: ${redisKey}_dns_unreachable: `, redisErr)
            })
            if (!isShell) {
                const _org = await this.organizationMasterDBRepository.execute(`select org_type_id from "Organization" where org_id = $1`, [parseInt(data.orgId, 10)]);
                const redisPayload = (() => {
                    const payload: any = { "is_supported_by_cloud": "true" };
                    if (data["orgId"] != undefined)
                        payload['org_id'] = data["orgId"];
                    if (data["venueId"] != undefined)
                        payload['venue_id'] = data["venueId"];
                    if (data["infraDisplayName"] != undefined)
                        payload['infra_name'] = data["infraDisplayName"];
                    if (data["infraItemId"] != undefined)
                        payload['infra_id'] = data["infraItemId"];
                    if (data["venueName"] != undefined)
                        payload['venue_name'] = data["venueName"];
                    if (data["orgDisplayName"] != undefined)
                        payload['org_name'] = data["orgDisplayName"];
                    if (data["infraCategory"] != undefined)
                        payload['infra_category'] = data["infraCategory"];
                    if (data["realInfra"] != undefined)
                        payload['is_real_infra'] = data["realInfra"].toString();

                    if (data["enabled"] != undefined)
                        payload['enabled'] = data["enabled"].toString().toLowerCase();
                    if (_org.length > 0) {
                        payload['org_type_id'] = _org[0].org_type_id;
                    }
                    return payload;
                })();
                await this.RedisClient.set(redisKey, redisPayload).catch((redisErr: any) => {
                    this.error(`createInfrastructure: [${identityId}][${_infraItemId}] set redis for key: ${redisKey}: `, redisErr)
                })
            }
            this.debug(`createInfrastructure: [${identityId}] [${data?.infraItemId}] done`);

        } catch (e) {
            this.error(`createInfrastructure: [${identityId}] [${data?.infraItemId}] error: `, e);
        }
    }

    async updateInfra(data: any, identityId: string = 'unknown') {
        try {
            this.info(`updateInfra: [${identityId}] [${data?.infraItemId}]: ${JSON.stringify(data)}`);
            let requiredData = Util._objectWithProperties(data, ["infraItemId", "infraDisplayName", "venueId", "macAddress", "orgId", "infraCategory", "realInfra", "infraTypeId", "type", "assetTag", "serialNumber", "enabled", "rfProfileId", "rfProfile", "apProfileId", "apProfile", "switchProfileId", "switchProfile", 'status']);

            requiredData.isActive = true;
            const id = Util._objectWithProperties(data, ["infraItemId"]);
            requiredData = Util._objectWithoutUndefined(requiredData, ["infraItemId", "infraDisplayName", "venueId", "macAddress", "orgId", "infraCategory", "isActive", "realInfra", "infraTypeId", "type", "assetTag", "serialNumber", "enabled", "rfProfileId", "rfProfile", "apProfileId", "apProfile", "switchProfileId", "switchProfile", "status"])

            const infraRes = await this.infrastructureMasterDBRepository.findById(id.infraItemId);
            if (infraRes?.venueId != data?.venueId) {

                await this.infrastructureMasterDBRepository.execute(`
                    update "Infrastructure"
                        set installed = false,
                        photos = false,
                        validated = case when status = 'demo' or (infra_category = 2 and status != 'demo') then null else false end
                    where infra_item_id = ${id.infraItemId} and is_active = true`)

            }
            const _orgId = data["orgId"] || infraRes.orgId
            const response = await this.infrastructureMasterDBRepository.updateById(id.infraItemId, requiredData);
            this.debug(`updateInfra: [${identityId}] [${data?.infraItemId}] updated infra`);

            // Handle Radios
            const isBoolean = (val: any) => val === true || val === false;

            const active2G = isBoolean(data["active2G"]) ? data["active2G"] : "";
            const supported2G = isBoolean(data["supported2G"]) ? data["supported2G"] : "";
            const active5G = isBoolean(data["active5G"]) ? data["active5G"] : "";
            const supported5G = isBoolean(data["supported5G"]) ? data["supported5G"] : "";
            const active6G = isBoolean(data["active6G"]) ? data["active6G"] : "";
            const supported6G = isBoolean(data["supported6G"]) ? data["supported6G"] : "";

            let updateRadiosArr = [] as any;

            const getRadioUpdate = (radioColumn: string, activeVal: any, supportedVal: any) => {
                let jsonObject: Record<string, any> = {};
                let sqlQuery = radioColumn;
                if (isBoolean(activeVal) && activeVal !== "") {
                    jsonObject["active"] = activeVal;
                }
                if (supportedVal !== "") jsonObject["supported"] = supportedVal;
                if (Object.keys(jsonObject).length > 0) {
                    sqlQuery += ` || '${JSON.stringify(jsonObject)}'::jsonb`;
                }
                if (activeVal === "") {
                    sqlQuery += ` - 'active'`;
                }
                if (sqlQuery !== radioColumn) {
                    updateRadiosArr.push(`${radioColumn} = ${sqlQuery}`);
                }
            }

            if ((data["active2G"] !== undefined && active2G !== undefined) || isBoolean(supported2G)) {
                getRadioUpdate('radio_2g', active2G, supported2G);
            }

            if ((data["active5G"] !== undefined && active5G !== undefined) || isBoolean(supported5G)) {
                getRadioUpdate('radio_5g', active5G, supported5G);
            }

            if ((data["active6G"] !== undefined && active6G !== undefined) || isBoolean(supported6G)) {
                getRadioUpdate('radio_6g', active6G, supported6G);
            }

            if (updateRadiosArr.length > 0) {
                let updateRadiosQuery = `
                    update "Infrastructure"
                    set ${updateRadiosArr.join(',')}
                    where infra_item_id = ${id.infraItemId}
                `

                await this.infrastructureMasterDBRepository.execute(updateRadiosQuery)
                this.debug(`updateInfra: update radios | [${identityId}] [${data?.infraItemId}]`);
            }



            if (data?.venueId != infraRes?.venueId || (requiredData.enabled == false && infraRes?.enabled == true)) {
                var alarmQuery = '';
                const timestamp = moment().utc().format('YYYY-MM-DD HH:mm:ss')

                if (requiredData.enabled == false && infraRes?.enabled == true) {
                    alarmQuery = ` 
                    with update_rows as (
                        update alerts
                        set alert_status = 'acknowledge', updated_at = '${timestamp}', is_active = false
                        where infra_id = ${id.infraItemId} and alert_status = 'open'
                        returning *
                    )
                    insert into public."closed_alerts"
                    select * FROM update_rows
                    returning id
                    `
                } else {
                    alarmQuery = ` 
                    with update_rows as (
                        update alerts
                        set alert_status = 'acknowledge', updated_at = '${timestamp}', is_active = false
                        where infra_id = ${id.infraItemId} and alert_type = 'alarm' and (alert_status = 'open' or alert_status = 'silent')
                        returning *
                    )
                    insert into public."closed_alerts"
                    select * FROM update_rows
                    returning id
                    
                    `
                }

                let alarmRes: any = await this.infrastructureMasterDBRepository.execute(alarmQuery)
                this.debug(`updateInfra: [${identityId}] [${data?.infraItemId}] Inserted alarms in closed_alerts | Result: ${JSON.stringify(alarmRes)}`);

                if (alarmRes.length > 0) {
                    let deleteQuery = Util.flushAlertsById(alarmRes)
                    let deleteRes = await this.infrastructureMasterDBRepository.execute(deleteQuery)
                    this.debug(`updateInfra: [${identityId}] [${data?.infraItemId}] Delete alarms by ids from alerts | Result: ${JSON.stringify(deleteRes)}`);
                }
                else {
                    this.debug(`updateInfra: [${identityId}] [${data?.infraItemId}] No alarms to move to closed_alerts`);
                }
            }

            const _org = await this.organizationMasterDBRepository.execute(`select org_type_id from "Organization" where org_id = $1`, [parseInt(_orgId, 10)]);

            const redisPayload = (() => {
                const payload: any = { "is_supported_by_cloud": "true" };
                if (data["orgId"] != undefined)
                    payload['org_id'] = data["orgId"];
                if (data["venueId"] != undefined)
                    payload['venue_id'] = data["venueId"];
                if (data["infraDisplayName"] != undefined)
                    payload['infra_name'] = data["infraDisplayName"];
                if (data["infraItemId"] != undefined)
                    payload['infra_id'] = data["infraItemId"];
                if (data["venueName"] != undefined)
                    payload['venue_name'] = data["venueName"];
                if (data["orgDisplayName"] != undefined)
                    payload['org_name'] = data["orgDisplayName"];
                if (data["infraCategory"] != undefined)
                    payload['infra_category'] = data["infraCategory"];
                if (data["realInfra"] != undefined)
                    payload['is_real_infra'] = data["realInfra"].toString();
                if (data["enabled"] != undefined)
                    payload['enabled'] = data["enabled"].toString().toLowerCase();
                if (_org.length > 0) {
                    payload['org_type_id'] = _org[0].org_type_id;
                }
                return payload;
            })();
            await this.RedisClient.set(data['macAddress'] ?? data['infraItemId'], redisPayload
            ).catch((redisErr: any) => {
                this.error(`updateInfra: Set Redis Hash Error For MAC Address:${data.macAddress}: `, redisErr)
            })


        } catch (e) {
            this.error(`updateInfra: [${identityId}] [${data?.infraItemId}]: `, e);
        }
    }

    async deleteInfra(data: any, identityId: string = 'unknown') {
        const _infraItemId = data['infraItemId']

        try {
            this.info(`deleteInfrastructure: [${identityId}] [${data?.infraItemId}]: ${JSON.stringify(data)}`);
            let requiredData = {} as any;
            requiredData.isActive = false;
            const id = Util._objectWithProperties(data, ["infraItemId"]);
            const response = await this.infrastructureMasterDBRepository.updateById(id.infraItemId, requiredData);

            this.info(`deleteInfrastructure: [${identityId}] [${data?.infraItemId}] soft deleted infra`);
            if (data.macAddress != null) {
                await this.RedisClient.delKey(data['macAddress'].toString()).catch((redisErr: any) => {
                    this.error(`deleteInfrastructure: [${identityId}][${_infraItemId}] del redis for key: ${data["macAddress"]}: `, redisErr)
                })
                await this.RedisClient.delKey(data['macAddress'].toString() + "_stats").catch((redisErr: any) => {
                    this.error(`deleteInfrastructure: [${identityId}][${_infraItemId}] del redis for key: ${data["macAddress"]}_stats: `, redisErr)
                })
                await this.RedisClient.delKey(data['macAddress'].toString() + "_dns_unreachable").catch((redisErr: any) => {
                    this.error(`deleteInfrastructure: [${identityId}][${_infraItemId}] del redis for key: ${data["macAddress"]}_dns_unreachable: `, redisErr)
                })
            }

        } catch (e) {
            this.error(`deleteInfrastructure: [${identityId}] [${data?.infraItemId}] error: `, e);
        }
    }

    @authenticate({
        strategy: "custom-auth",
        options: { scopes: ["discrepancies"] },
    })
    @post("/telemetryDiscrepancies", {
        responses: {
            '201': {
                description: "Discrepancies processed successfully",
                content: {
                    "application/json": {
                        schema: {
                            title: "TelemetryDiscrepanciesResponse",
                            description: "Telemetry Discrepancies Response",
                            type: "object",
                            additionalProperties: false,
                            properties: {
                                org: {
                                    type: "object",
                                    properties: {
                                        added: {
                                            type: "array",
                                            items: {
                                                type: "object",
                                                properties: Util._objectWithProperties(organizationResponseProperty, [
                                                    'orgId', 'orgDisplayName'
                                                ]) as SchemaObject
                                            },
                                        },
                                        removed: {
                                            type: "array",
                                            items: orgIdProperty as SchemaObject
                                        }
                                    }
                                },
                                venue: {
                                    type: "object",
                                    additionalProperties: false,
                                    properties: {
                                        added: {
                                            type: "array",
                                            items: {
                                                type: "object",
                                                properties: Util._objectWithProperties(venueProperty, [
                                                    'orgId', 'venueName', 'venueId'
                                                ]) as SchemaObject
                                            },
                                        },
                                        removed: {
                                            type: "array",
                                            items: venueIdProperty as SchemaObject
                                        }
                                    }
                                },
                                infra: {
                                    type: "object",
                                    additionalProperties: false,
                                    properties: {
                                        added: {
                                            type: "array",
                                            items: {
                                                type: "object",
                                                properties: Util._objectWithProperties(infraProperty, [
                                                    "infraItemId", "infraDisplayName", "venueId", "macAddress", "orgId",
                                                ]) as SchemaObject
                                            },
                                        },
                                        removed: {
                                            type: "array",
                                            items: infraItemIdProperty as SchemaObject
                                        }
                                    }
                                },
                            }
                        },
                    },
                },
            },
            '400': {
                description: "Bad request - validation errors",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: {
                                error: {
                                    type: "object",
                                    properties: {
                                        statusCode: { type: "number" },
                                        name: { type: "string" },
                                        message: { type: "string" }
                                    }
                                }
                            }
                        }
                    }
                }
            },
            '500': {
                description: "Internal server error",
                content: {
                    "application/json": {
                        schema: {
                            type: "object",
                            properties: {
                                error: {
                                    type: "object",
                                    properties: {
                                        statusCode: { type: "number" },
                                        message: { type: "string" }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        },
        summary: "Synchronize telemetry data discrepancies",
        description: `Reconciles discrepancies between telemetry service and external data sources for organizations, venues, and infrastructure entities. Validates and applies changes by coordinating with organization, venue, and infrastructure microservices.

**Purpose:**
This endpoint processes batch updates to synchronize the telemetry database with authoritative data sources, handling additions, modifications, and deletions across three entity types.

**Key Validations:**
- Request body must be present and non-empty
- Each entity type (\`org\`, \`venue\`, \`infra\`) validates arrays for \`added\`, \`changed\`, and \`removed\` operations
- Duplicate IDs within the same operation are automatically deduplicated
- Cross-validates with organization, venue, and infrastructure microservices before applying changes
- Invalid or non-existent entity IDs are filtered out by respective microservices

**Required Fields:**

For **Organization** additions:
- \`orgId\`: Unique organization identifier
- \`orgDisplayName\`, \`parentOrgId\`, \`orgTypeId\`, \`state\`, \`notes\`: Organization metadata

For **Venue** additions:
- \`orgId\`: Parent organization ID
- \`venueId\`: Unique venue identifier
- \`venueName\`, \`parentVenueId\`, \`venueType\`, \`state\`, \`vstack\`: Venue metadata

For **Infrastructure** additions:
- \`infraItemId\`: Unique infrastructure identifier
- \`infraDisplayName\`, \`venueId\`, \`macAddress\`, \`orgId\`, \`infraCategory\`, \`realInfra\`: Infrastructure metadata

For **Changes** (all types):
- Primary ID field (\`orgId\`, \`venueId\`, or \`infraItemId\`)
- \`isActive\`: Boolean flag for soft delete/activate operations

For **Removals** (all types):
- Array of entity IDs to remove

**Auto-populated Fields:**
- \`mspId\`: Automatically set for MSP and Virtual Warehouse organization types
- \`parentPath\`: Computed from recursive hierarchy traversal
- \`leafNode\`: Updated based on child existence
- \`children\`: Updated when entities are added/removed from hierarchy
- Infrastructure status fields (\`installed\`, \`photos\`, \`initialized\`, \`validated\`) based on \`status\`


**Behavior:**
- **Sequential Processing**: Organizations are processed first, then venues, then infrastructure to maintain referential integrity
- **Concurrency Control**: Additions use low concurrency (1-10), changes/removals use higher concurrency (40)
- **Microservice Coordination**: Validates additions/removals with respective microservices before applying changes
- **Hierarchy Management**: Automatically updates parent-child relationships and \`leafNode\` flags
- **Redis Cache**: Clears and updates Redis cache entries for modified infrastructure
- **Client Disconnection**: Automatically marks clients as disconnected when infrastructure is removed
- **Virtual Warehouse Handling**: Special logic for infrastructure reassignment when venues are deleted

**Response:**
Returns arrays of successfully processed entities for each operation type:
- \`org.added\`: Organizations created
- \`org.removed\`: Organizations deleted  
- \`venue.added\`: Venues created
- \`venue.removed\`: Venues deleted
- \`infra.added\`: Infrastructure created
- \`infra.removed\`: Infrastructure deleted

**Error Responses:**
- **400**: Missing request body, empty body, or validation errors from microservices
- **500**: Database errors, Redis errors, or microservice communication failures

**Side Effects:**
- Updates hierarchical \`parentPath\` and \`children\` arrays across related entities
- Modifies \`leafNode\` status of parent entities
- Clears Redis cache keys for affected infrastructure
- Moves active alerts to \`closed_alerts\` table when venues are deleted
- Updates client connection states when infrastructure is removed`,
    })
    async create(
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "InfraDiscrepanciesRequest",
                        type: "object",
                        additionalProperties: false,
                        properties: {
                            org: {
                                type: "object",
                                additionalProperties: true,
                                properties: {
                                    added: {
                                        type: "array",
                                        items: {
                                            type: "object",
                                            additionalProperties: true,
                                            required: ['orgId'],
                                            properties: Util._objectWithProperties(organizationRequestProperty, [
                                                'orgId', 'orgDisplayName', 'parentOrgId', 'orgTypeId', 'state', 'notes'
                                            ]) as SchemaObject
                                        },
                                    },
                                    changed: {
                                        type: "array",
                                        items: {
                                            type: "object",
                                            additionalProperties: true,
                                            required: ["orgId"],
                                            properties: Util._objectWithProperties(organizationRequestProperty, [
                                                'orgId', 'isActive'
                                            ]) as SchemaObject
                                        },
                                    },
                                    removed: {
                                        type: "array",
                                        items: orgIdProperty as SchemaObject
                                    }
                                }
                            },
                            venue: {
                                type: "object",
                                additionalProperties: true,
                                properties: {
                                    added: {
                                        type: "array",
                                        items: {
                                            type: "object",
                                            additionalProperties: true,
                                            required: ['orgId', 'venueId'],
                                            properties: Util._objectWithProperties(venueProperty, [
                                                'orgId', 'venueName', 'venueId', 'parentVenueId', 'venueType', 'state', 'vstack'
                                            ]) as SchemaObject
                                        },
                                    },
                                    changed: {
                                        type: "array",
                                        items: {
                                            type: "object",
                                            additionalProperties: true,
                                            required: ["venueId"],
                                            properties: Util._objectWithProperties(venueProperty, [
                                                'venueId', 'isActive', 'venueType', 'state'
                                            ]) as SchemaObject
                                        },
                                    },
                                    removed: {
                                        type: "array",
                                        items: venueIdProperty as SchemaObject
                                    }
                                }
                            },
                            infra: {
                                type: "object",
                                additionalProperties: true,
                                properties: {
                                    added: {
                                        type: "array",
                                        items: {
                                            type: "object",
                                            properties: Util._objectWithProperties(infraProperty, [
                                                "infraItemId", "infraDisplayName", "venueId", "macAddress", "orgId", "infraCategory", "realInfra", "orgDisplayName", "venueName"
                                            ]) as SchemaObject
                                        },
                                    },
                                    changed: {
                                        type: "array",
                                        items: {
                                            type: "object",
                                            additionalProperties: true,
                                            required: ["infraItemId"],
                                            properties: Util._objectWithProperties(infraProperty, [
                                                "infraItemId", "isActive"
                                            ]) as SchemaObject
                                        },
                                    },
                                    removed: {
                                        type: "array",
                                        items: infraItemIdProperty as SchemaObject
                                    }
                                }
                            },

                        }
                    },

                },
            },
        })
        data: any
    ): Promise<any | undefined> {
        try {
            this.info(`recevied data: ${JSON.stringify(data)}`)

            if (!data || !Object.keys(data).length) {
                this.error(`Error: No body sent`);
                Util.throwCustomError(400, ErrorMessage.BODY_NOT_SENT, ErrorCode.BODY_NOT_SENT)
            }
            var addOrgData: any[] = []
            var removeOrgData: any[] = []
            var changeOrgData: any[] = []

            if (!data?.org?.added || !Array.isArray(data?.org?.added) || (Array.isArray(data?.org?.added) && !data?.org?.added.length)) {
                this.error(`Error: No data for add organization operation`);
            } else {
                addOrgData = data?.org?.added
                var nMap = new Map()
                addOrgData.map((item: any) => {
                    nMap.set(item.orgId, item)
                })
                addOrgData = [...nMap.values()]
            }
            if (!data?.org?.changed || !Array.isArray(data?.org?.changed) || (Array.isArray(data?.org?.changed) && !data?.org?.changed.length)) {
                this.error(`Error: No data for change organization operation`);
            } else {
                changeOrgData = data?.org?.changed
                var nMap = new Map()
                changeOrgData.map((item: any) => {
                    nMap.set(item.orgId, item)
                })
                changeOrgData = [...nMap.values()]
            }
            if (!data?.org?.removed || !Array.isArray(data?.org?.removed) || (Array.isArray(data?.org?.removed) && !data?.org?.removed.length)) {
                this.error(`Error: No data for remove organization operation`);
            } else {
                removeOrgData = Array.from(new Set(data?.org?.removed))
            }

            var addVenueData: any[] = []
            var removeVenueData: any[] = []
            var changeVenueData: any[] = []

            if (!data?.venue?.added || !Array.isArray(data?.venue?.added) || (Array.isArray(data?.venue?.added) && !data?.venue?.added.length)) {
                this.error(`Error: No data for add venue operation`);
            } else {
                addVenueData = data?.venue?.added
                var nMap = new Map()
                addVenueData.map((item: any) => {
                    nMap.set(item.venueId, item)
                })
                addVenueData = [...nMap.values()]
            }
            if (!data?.venue?.changed || !Array.isArray(data?.venue?.changed) || (Array.isArray(data?.venue?.changed) && !data?.venue?.changed.length)) {
                this.error(`Error: No data for change venue operation`);
            } else {
                changeVenueData = data?.venue?.changed
                var nMap = new Map()
                changeVenueData.map((item: any) => {
                    nMap.set(item.venueId, item)
                })
                changeVenueData = [...nMap.values()]
            }
            if (!data?.venue?.removed || !Array.isArray(data?.venue?.removed) || (Array.isArray(data?.venue?.removed) && !data?.venue?.removed.length)) {
                this.error(`Error: No data for remove venue operation`);
            } else {
                removeVenueData = Array.from(new Set(data?.venue?.removed))
            }


            var addInfraData: any[] = []
            var removeInfraData: any[] = []
            var changeInfraData: any[] = []

            if (!data?.infra?.added || !Array.isArray(data?.infra?.added) || (Array.isArray(data?.infra?.added) && !data?.infra?.added.length)) {
                this.error(`Error: No data for add infrastructure operation`);
            } else {
                addInfraData = data?.infra?.added
                var nMap = new Map()
                addInfraData.map((item: any) => {
                    nMap.set(item.infraItemId, item)
                })
                addInfraData = [...nMap.values()]
            }
            if (!data?.infra?.changed || !Array.isArray(data?.infra?.changed) || (Array.isArray(data?.infra?.changed) && !data?.infra?.changed.length)) {
                this.error(`Error: No data for change infrastructure operation`);
            } else {
                changeInfraData = data?.infra?.changed
                var nMap = new Map()
                changeInfraData.map((item: any) => {
                    nMap.set(item.infraItemId, item)
                })
                changeInfraData = [...nMap.values()]
            }
            if (!data?.infra?.removed || !Array.isArray(data?.infra?.removed) || (Array.isArray(data?.infra?.removed) && !data?.infra?.removed.length)) {
                this.error(`Error: No data for remove infrastructure operation`);
            } else {
                removeInfraData = Array.from(new Set(data?.infra?.removed))
            }

            const addOrgIds = Array.from(new Set([...addOrgData.map((item: any) => item?.orgId), ...changeOrgData.map((item: any) => item?.orgId)]))
            const addVenueIds = Array.from(new Set([...addVenueData.map((item: any) => item?.venueId), ...changeVenueData.map((item: any) => item?.venueId)]))
            const addInfraIds = Array.from(new Set([...addInfraData.map((item: any) => item?.infraItemId), ...changeInfraData.map((item: any) => item?.infraItemId)]))

            const parallelTask = await Promise.all([
                this.apiClient.interMicroServiceCall({ method: 'GET', url: `${process.env.ORG_URL}/orgDiscrepancies?add=${addOrgIds.join()}&remove=${removeOrgData.join()}` }),
                this.apiClient.interMicroServiceCall({ method: 'GET', url: `${process.env.ORG_URL}/venueDiscrepancies?add=${addVenueIds.join()}&remove=${removeVenueData.join()}` }),
                this.apiClient.interMicroServiceCall({ method: 'GET', url: `${process.env.INFRA_URL}/infraDiscrepancies?add=${addInfraIds.join()}&remove=${removeInfraData.join()}` })
            ])

            const res = parallelTask[0]
            const resVenue = parallelTask[1]
            const resInfra = parallelTask[2]

            if (res.error) {
                this.error(`telemetryDiscrepancies: Org Error: `, res.error)
            } else {
                this.info(`telemetryDiscrepancies: for Org response: ${JSON.stringify(res.data)}`)
                removeOrgData = res.data?.remove || []
                addOrgData = addOrgData.filter((item: any) => res.data?.add.includes(item?.orgId))
                if (Array.isArray(addOrgData) && addOrgData.length) {
                    PromisePool.withConcurrency(Math.min(1, addOrgData.length))
                        .for(addOrgData)
                        .process(async (orgData: any) => {
                            try {
                                await this.createOrg(orgData)
                            } catch (e) {
                                this.error(`Error: ${e}`)
                            }
                        })
                }
                changeOrgData = changeOrgData.filter((item: any) => res.data?.add.includes(item?.orgId))
                if (Array.isArray(changeOrgData) && changeOrgData.length) {
                    PromisePool.withConcurrency(Math.min(40, changeOrgData.length))
                        .for(changeOrgData)
                        .process(async (orgData: any) => {
                            try {
                                await this.updateOrg(orgData)
                            } catch (e) {
                                this.error(`Error: ${e}`)
                            }
                        })
                }
                if (Array.isArray(removeOrgData) && removeOrgData.length) {
                    PromisePool.withConcurrency(Math.min(1, removeOrgData.length))
                        .for(removeOrgData)
                        .process(async (orgData: any) => {
                            try {
                                await this.deleteOrg({ "orgId": orgData })
                            } catch (e) {
                                this.error(`Error: ${e}`)
                            }
                        })
                }
            }
            if (resVenue.error) {
                this.error(`infraDiscrepancies: Venue Error: `, resVenue.error)
            } else {
                this.info(`infraDiscrepancies: for Venue response: ${JSON.stringify(resVenue.data)}`)
                addVenueData = addVenueData.filter((item: any) => resVenue.data?.add.includes(item?.venueId))
                if (Array.isArray(addVenueData) && addVenueData.length) {
                    PromisePool.withConcurrency(Math.min(1, addVenueData.length))
                        .for(addVenueData)
                        .process(async (venueData: any) => {
                            try {
                                await this.createVenue(venueData)
                            } catch (e) {
                                this.error(`Error: ${e}`)
                            }
                        })
                }

                changeVenueData = changeVenueData.filter((item: any) => resVenue.data?.add.includes(item?.venueId))
                if (Array.isArray(changeVenueData) && changeVenueData.length) {
                    PromisePool.withConcurrency(Math.min(40, changeVenueData.length))
                        .for(changeVenueData)
                        .process(async (venueData: any) => {
                            try {
                                await this.updateVenue(venueData)
                            } catch (e) {
                                this.error(`Error: ${e}`)
                            }
                        })
                }

                removeVenueData = resVenue.data?.remove || []
                var removeVenueVWH = resVenue.data?.removeVenueVWH || {}
                if (Array.isArray(removeVenueData) && removeVenueData.length) {
                    PromisePool.withConcurrency(Math.min(1, removeVenueData.length))
                        .for(removeVenueData)
                        .process(async (venueData: any) => {
                            try {
                                let payload = {} as any;
                                if (removeVenueVWH[venueData] != undefined) {
                                    payload = {
                                        "venueId": venueData,
                                        "vwhVenueId": removeVenueVWH[venueData]['vwhVenueId'],
                                        "vwhOrgId": removeVenueVWH[venueData]['vwhOrgId']
                                    }
                                } else {
                                    payload = { "venueId": venueData }
                                }

                                await this.deleteVenue(payload)
                            } catch (e) {
                                this.error(`Error: ${e}`)
                            }
                        })
                }
            }

            if (resInfra.error) {
                this.error(`telemetrykDiscrepancies: Infra Error: `, resInfra.error)
            } else {
                this.info(`telemetryDiscrepancies: for Infra response: ${JSON.stringify(resInfra.data)}`)
                addInfraData = addInfraData.filter((item: any) => resInfra.data?.add.includes(item?.infraItemId))
                if (Array.isArray(addInfraData) && addInfraData.length) {
                    PromisePool.withConcurrency(Math.min(40, addInfraData.length))
                        .for(addInfraData)
                        .process(async (infraData: any) => {
                            try {
                                await this.createInfra(infraData)
                            } catch (e) {
                                this.error(`Error: ${e}`)
                            }
                        })
                }

                changeInfraData = changeInfraData.filter((item: any) => resInfra.data?.add.includes(item?.infraItemId))
                console.log("---- changeinfra", changeInfraData)
                if (Array.isArray(changeInfraData) && changeInfraData.length) {
                    console.log("---A")
                    const safeAddIds = (resInfra.data?.add || []).map((id: any) => parseInt(id, 10)).filter((id: number) => !isNaN(id));
                    const mapping_response = await this.infrastructureMasterDBRepository.execute(`select infra_item_id, mac_address from Public."Infrastructure" where infra_item_id IN(${safeAddIds.join()}) and is_active = true`)
                    console.log("---mapping res", mapping_response)
                    let serial_mapping: any = {}
                    mapping_response.forEach((element: any) => {
                        serial_mapping[element.infra_item_id] = element.mac_address
                    })
                    console.log("---serial mapping", serial_mapping)

                    PromisePool.withConcurrency(Math.min(40, changeInfraData.length))
                        .for(changeInfraData)
                        .process(async (infraData: any) => {
                            try {
                                console.log("0---- infradata", infraData)
                                // Prefer macAddress from request payload, else use mapping
                                infraData["macAddress"] = infraData["macAddress"] || serial_mapping[infraData.infraItemId] || null
                                await this.updateInfra(infraData)
                            } catch (e) {
                                this.error(`Error: ${e}`)
                            }
                        })
                }

                removeInfraData = resInfra.data?.remove || []
                if (Array.isArray(removeInfraData) && removeInfraData.length) {
                    const safeRemoveIds = removeInfraData.map((id: any) => parseInt(id, 10)).filter((id: number) => !isNaN(id));
                    const mapping_response = await this.infrastructureMasterDBRepository.execute(`select infra_item_id, mac_address from Public."Infrastructure" where infra_item_id IN(${safeRemoveIds.join()}) and is_active = true`)
                    let serial_mapping: any = {}
                    mapping_response.forEach((element: any) => {
                        serial_mapping[element.infra_item_id] = element.mac_address

                    })

                    PromisePool.withConcurrency(Math.min(40, removeInfraData.length))
                        .for(removeInfraData)
                        .process(async (infraData: any) => {
                            try {
                                await this.deleteInfra({ "infraItemId": infraData, "macAddress": serial_mapping[infraData] || null })
                            } catch (e) {
                                this.error(`Error: ${e}`)
                            }
                        })
                }
            }

            if (res.error || resVenue.error || resInfra.error) {
                if (res.error) {
                    throw Util.getOrgError(res.error)
                }
                if (resVenue.error) {
                    throw Util.getVenueError(resVenue.error)
                }
                if (resInfra.error) {
                    throw Util.getInfraError(resInfra.error)
                }
            }
            return {
                org: { added: addOrgData, removed: removeOrgData }, venue: { added: addVenueData, removed: removeVenueData }, infra: { added: addInfraData, removed: removeInfraData }
            }
        } catch (e) {
            this.error(`Error: `, e)
            Util.throwInternalError(e)
        }
    }

}
