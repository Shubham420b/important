import { BindingScope, config, inject, injectable } from "@loopback/core";
import { KafkaConsumerOptions, MessageProcessor, VenueAlarmItem } from "../types";
import { EachMessagePayload } from "kafkajs";
import { BaseLogger } from "../../../logging";
import { kafka } from "../decorators";
import { extractKafkaPayload } from "../utils";
import { InfrastructureMasterDBRepository, OrganizationMasterDBRepository, OrganizationRepository, VenueMasterDBRepository, VenueRepository } from "../../../repositories";
import { repository } from "@loopback/repository";
import moment from "moment";
import PromisePool from "@supercharge/promise-pool";
import { RedisBindings, RedisClientHandler } from "../../redis";
import { SessionBindings, SessionManager } from "../../session";


@injectable({ scope: BindingScope.SINGLETON })
@kafka.consumerOption({
    topics: [KAFKA.TOPIC.ORG_TOPIC],
    config: { groupId: 'cloud-organization' },
    fromBeginning: true,
    maxConsumer: 2
})
export class CloudOrganizationProcessor extends BaseLogger implements MessageProcessor {
    constructor(
        @config() options: KafkaConsumerOptions,
        @repository(OrganizationMasterDBRepository) private organizationMasterDBRepository: OrganizationMasterDBRepository,
        @repository(VenueMasterDBRepository) public venueMasterDBRepository: VenueMasterDBRepository,
        @repository(InfrastructureMasterDBRepository) public infrastructureMasterDBRepository: InfrastructureMasterDBRepository,
        @inject(SessionBindings.SESSION_MANAGER)
        private sessionManager: SessionManager,
        @inject(RedisBindings.CLIENT_HANDLER) private RedisClient: RedisClientHandler
    ) {
        super({ method: 'msgproc', identifier: options?.config?.groupId || 'Kafka' })
    }

    /**
     * Processes each Kafka message payload.
     *
     * @param payload - The Kafka message payload containing the message value.
     * @returns A Promise that resolves when the message processing is complete.
     */
    async process({ topic, message }: EachMessagePayload): Promise<void> {
        try {
            const messageValue = message.value?.toString();
            if (messageValue) {
                let { id, category, raw_data, data } = extractKafkaPayload(topic, messageValue)
                this.debug(`process: [${id}] travel_time:${Date.now() - parseInt(message.timestamp)}ms, topic: ${topic}, message: ${messageValue}`);

                if (topic == KAFKA.TOPIC.ORG_TOPIC) {
                    switch (category) {
                        case KAFKA.CATEGORY.CREATE_ORG:
                            await this.createOrg(data, id);
                            break;
                        case KAFKA.CATEGORY.UPDATE_ORG:
                            await this.updateOrg(data, id);
                            break;
                        case KAFKA.CATEGORY.DELETE_ORG:
                            await this.deleteOrg(data, id);
                            break;
                        case KAFKA.CATEGORY.HARD_DELETE_ORG:
                            await this.hardDeleteOrg(data, id);
                            break;
                        case KAFKA.CATEGORY.CREATE_ORG_TELEMETRY:
                            await this.createOrg(data, id);
                            break;
                        case KAFKA.CATEGORY.UPDATE_ORG_TELEMETRY:
                            await this.updateOrg(data, id);
                            break;
                        case KAFKA.CATEGORY.DELETE_ORG_TELEMETRY:
                            await this.deleteOrg(data, id);
                            break;
                        case KAFKA.CATEGORY.HARD_DELETE_ORG_TELEMETRY:
                            await this.hardDeleteOrg(data, id);
                            break;
                        default:
                    }
                }

            }
        }
        catch (e) {
            this.error(`process: [topic: ${topic}] Error processing message: `, e);
        }
    }
    private async _createOrg(data: any, identityId: string = 'unknown') {
        const _orgId = data['orgId']
        try {
            const item = Util._objectWithProperties(data, ['orgId', 'orgDisplayName', 'parentOrgId', 'orgTypeId', 'state', 'country', 'notes', 'orgAddress', 'mspId', 'parentPath'])

            this.info(`createOrg: [${identityId}][${_orgId}] payload : ${JSON.stringify(item)}`);
            const query = `INSERT INTO "public"."Organization"("org_id","display_name","is_active","org_type_id","state","country","leaf_node","notes","created_at","msp_id","address","parent_path","parent_org_id") 
                                    VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9::TIMESTAMP WITH TIME ZONE,$10,$11,$12,$13)`
            await this.organizationMasterDBRepository.execute(query, [item.orgId, item.orgDisplayName, true, item.orgTypeId, item.state, item?.country || null, true, item.notes, JSON.stringify(new Date()), item.mspId, JSON.stringify(item.orgAddress), `{${item.parentPath.join(',')}}`, item.parentOrgId]);
            if (item?.parentPath && item.parentPath?.length > 0 && item.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
                const safeOrgId = parseInt(item.orgId, 10);
                const safeParentPath = (item?.parentPath || []).map((id: any) => parseInt(id, 10)).filter((id: number) => !isNaN(id));
                await this.organizationMasterDBRepository.execute(`UPDATE "Organization" SET children = array_append(children, $1), leaf_node = false where org_id = ANY($2::int[])`, [safeOrgId, safeParentPath])
            }
            this.debug(`createOrg: [${identityId}][${_orgId}] created org`);
            if (data?.venue) {
                // await this.createVenue(data?.venue, identityId)
                // this.debug(`createOrg: [${identityId}][${_orgId}] created venue`);
            }
        } catch (e) {
            this.error(`createOrg: [${identityId}][${_orgId}] :`, e);
        }
    }

    async createOrg(data: any, identityId: string = 'unknown') {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(1)
                    .for(data)
                    .process(async (item: any) => {
                        await this._createOrg(item, identityId)
                    })
        } catch (e) {
            this.error(`createOrg: [${identityId}]:`, e);
        }
    }

    private async _updateOrg(data: any, identityId: string = 'unknown') {
        const _orgId = data['orgId']
        try {
            const updateFields = ['orgDisplayName', 'state', 'country', 'notes', 'orgAddress']
            const requiredData = Util._objectWithoutUndefined(Util._objectWithProperties(data, updateFields), updateFields)
            this.info(`updateOrg: [${identityId}][${_orgId}] payload : ${JSON.stringify(requiredData)}`);
            
            if (Object.keys(requiredData).length === 0) {
                this.debug(`updateOrg: [${identityId}][${_orgId}] no fields to update, skipping`);
                return;
            }
            
            if (requiredData?.country != undefined) {
                requiredData.country = requiredData?.country ? requiredData?.country : null;
            }
            await this.organizationMasterDBRepository.updateById(_orgId, requiredData)
            this.debug(`updateOrg: [${identityId}][${_orgId}] updated org`);
        } catch (e) {
            this.error(`updateOrg: [${identityId}][${_orgId}] :`, e);
        }
    }

    async updateOrg(data: any, identityId: string = 'unknown') {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(Math.min(10, data.length))
                    .for(data)
                    .process(async (item: any) => {
                        await this._updateOrg(item, identityId)
                    })
        } catch (e) {
            this.error(`updateOrg: [${identityId}] :`, e);
        }
    }

    private async _deleteOrg(data: any, identityId: string = 'unknown') {
        const _orgId = data['orgId']
        try {
            const item = Util._objectWithProperties(data, ['orgId', 'parentOrgId', 'parentPath', 'orgTypeId', 'vwhVenueId', 'vwhOrgId'])
            this.info(`deleteOrg: [${identityId}][${_orgId}] payload : ${JSON.stringify(item)}`);

            const safeOrgId = parseInt(item.orgId, 10);
            const safeParentPath = (item?.parentPath || []).map((id: any) => parseInt(id, 10)).filter((id: number) => !isNaN(id));
            await Promise.all([
                this.organizationMasterDBRepository.execute(`update "Organization" set is_active = false where org_id = $1`, [safeOrgId]),
                (item.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID && item?.parentPath?.length > 0) ?
                    this.organizationMasterDBRepository.execute(`update "Organization" set children = array_remove(children, $1), leaf_node = case when array_length(children, 1) = 1 then true else leaf_node end where org_id = ANY($2::int[])`, [safeOrgId, safeParentPath]) : Promise.resolve(null),
                this.venueMasterDBRepository.execute(`update "Venue" set is_active = false where org_id = $1 and is_active = true`, [safeOrgId]),
            ])
            this.debug(`deleteOrg: [${identityId}][${_orgId}] soft deleted org`);
            if (item.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID)
                this.debug(`deleteOrg: [${identityId}][${_orgId}] updated parent org children and leaf node`);
            this.debug(`deleteOrg: [${identityId}][${_orgId}] soft deleted all venues of given org`);
            const infraRes: any = await this.venueMasterDBRepository.execute(`select mac_address, infra_item_id, status, infra_category, real_infra, infra_display_name, enabled from "Infrastructure" where org_id = $1 and is_active = true`, [safeOrgId])




            const timestamp = moment().utc().format('YYYY-MM-DD HH:mm:ss')
            const alarmQuery = `

                with update_rows as (
                    update public."alerts"
                    set alert_status = case when alert_status = 'open' then 'acknowledge' when alert_status = 'silent' then 'silent_acknowledge' end, updated_at = '${timestamp}', is_active = false
                    where org_id = $1 and (alert_status = 'open' or alert_status = 'silent')
                    returning *
                )
                insert into public."closed_alerts"
                select * FROM update_rows
                returning id
                `
            let alarmRes: any = await this.infrastructureMasterDBRepository.execute(alarmQuery, [safeOrgId])
            this.debug(`deleteOrg: [${identityId}][${_orgId}] Inserted open or silent alarms in closed_alerts | Result: ${JSON.stringify(alarmRes)}`);

            if (alarmRes.length > 0) {
                let deleteQuery = Util.flushAlertsById(alarmRes)
                let deleteRes = await this.infrastructureMasterDBRepository.execute(deleteQuery)
                this.debug(`deleteOrg: [${identityId}][${_orgId}] Delete alarms by ids from alerts | Result: ${JSON.stringify(deleteRes)}`);
            } else {
                this.debug(`deleteOrg: [${identityId}][${_orgId}] No alarms to move to closed_alerts`);
            }

            if (item?.orgTypeId == CONSTANT.LEVEL_TYPE.MSP.ID) {
                await this.organizationMasterDBRepository.execute(`delete from webhooks where org_id = $1`, [safeOrgId]);
                this.debug(`deleteOrg: [${identityId}][${_orgId}] deleted webhooks`);
                await this.organizationMasterDBRepository.execute(`delete from mqtt where org_id = $1`, [safeOrgId]);
                this.debug(`deleteOrg: [${identityId}][${_orgId}] deleted mqtt`);

            }
            if (infraRes?.length > 0) {
                const { } = await PromisePool.withConcurrency(Math.min(10, infraRes?.length))
                    .for(infraRes)
                    // .process(async (infra: any) => {
                    //     var macAddress = infra.mac_address;
                    //     await this.RedisClient.delKey(macAddress.toString()).catch((redisErr: any) => {
                    //         this.error(`deleteOrg: [${identityId}][${_orgId}] Delete Redis Hash For MAC Address:[${macAddress}]:`, redisErr)
                    //     })
                    //     await this.RedisClient.delKey(macAddress.toString() + "_stats").catch((redisErr: any) => {
                    //         this.error(`deleteOrg: [${identityId}][${_orgId}] del redis for key: ${macAddress}_stats: `, redisErr)
                    //     })

                    //     await this.RedisClient.delKey(macAddress.toString() + "_dns_unreachable").catch((redisErr: any) => {
                    //         this.error(`deleteOrg: [${identityId}][${_orgId}] del redis for key: ${macAddress}_dns_unreachable: `, redisErr)
                    //     })
                    // })
                    .process(async (infra: any) => {
                        var macAddress = infra.mac_address;
                        const isShell = infra.mac_address ? false : true;
                        // get dhcp and uptime values before deleting stats
                        let statsFields = {} as any;
                        if (!isShell) {
                            statsFields = await this.RedisClient.get(macAddress.toString() + "_stats").catch((redisErr: any) => {
                                this.error(`deleteOrg: [${identityId}][${_orgId}] Error fetching stats values: ${macAddress}_stats: `, redisErr)
                            });
                        }

                        const uptime = statsFields.uptime || null;
                        const dhcpVsiObject = statsFields.dhcp_vsi_object || null;

                        await this.RedisClient.delKey((macAddress ?? infra?.infra_item_id).toString()).catch((redisErr: any) => {
                            this.error(`deleteOrg: [${identityId}][${_orgId}] del redis for key: ${macAddress}: `, redisErr)
                        })

                        if (!isShell) {
                            await this.RedisClient.delKey(macAddress.toString() + "_stats").catch((redisErr: any) => {
                                this.error(`deleteOrg: [${identityId}][${_orgId}] del redis for key: ${macAddress}_stats: `, redisErr)
                            })

                            await this.RedisClient.delKey(macAddress.toString() + "_dns_unreachable").catch((redisErr: any) => {
                                this.error(`deleteOrg: [${identityId}][${_orgId}] del redis for key: ${macAddress}_dns_unreachable: `, redisErr)
                            })
                        }

                        if (item?.vwhVenueId && item?.vwhOrgId) {
                            if (!isShell) {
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
                                    this.debug(`deleteOrg: [${identityId}][${_orgId}][${macAddress}] marked ue as disconnect`);

                                } catch (e) {
                                    this.warn(`deleteOrg: [${identityId}][${_orgId}][${macAddress}] unable to mark the ue as disconnect:  `, e);
                                }
                            }
                            // Setting new values of infra meta data in Redis
                            const redisPayload = (() => {
                                const payload: any = { "is_supported_by_cloud": "true" };
                                payload['infra_id'] = infra.infra_item_id;
                                payload['org_id'] = item?.vwhOrgId;
                                payload['venue_id'] = item?.vwhVenueId;
                                payload['infra_name'] = infra?.infra_display_name;
                                payload['infra_category'] = infra?.infra_category;

                                payload['enabled'] = 'true';
                                payload['org_type_id'] = CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID
                                payload['is_real_infra'] = infra?.real_infra.toString();
                                return payload;
                            })();
                            await this.RedisClient.set((macAddress ?? infra?.infra_item_id).toString(), redisPayload).catch((redisErr: any) => {
                                this.error(`deleteOrg: [${identityId}][${_orgId}] set redis for key: ${macAddress}: `, redisErr)
                            })
                        }

                        if (!isShell) {
                            let statsPayload = {} as any;
                            if (infra.status != null) { statsPayload['infra_status'] = infra.status }
                            if (uptime != null) { statsPayload['uptime'] = uptime }
                            if (dhcpVsiObject != null) { statsPayload['dhcp_vsi_object'] = dhcpVsiObject }
                            this.info(`deleteOrg: [${identityId}] statsPayload: ${JSON.stringify(statsPayload)}`);

                            await this.RedisClient.set(macAddress.toString() + "_stats", statsPayload).catch((redisErr: any) => {
                                this.error(`deleteOrg: [${identityId}][${_orgId}] set redis for key: ${macAddress}_stats: `, redisErr)
                            })
                        }

                    })
                this.debug(`deleteOrg: [${identityId}][${_orgId}] deleted entries of infras from redis`);
                if (item?.vwhVenueId && item?.vwhOrgId) {
                    await this.venueMasterDBRepository.execute(`update "Infrastructure" set venue_id = $1, org_id = $2, enabled = true, status = case when status = 'disconnected' then 'pending' else status end where org_id = $3 and is_active = true`, [parseInt(item.vwhVenueId, 10), parseInt(item.vwhOrgId, 10), safeOrgId])
                    this.debug(`deleteOrg: [${identityId}][${_orgId}] moved infras to virtual warehouse`);
                } else {
                    await this.infrastructureMasterDBRepository.execute(`update "Infrastructure" set is_active = false where org_id = $1 and is_active = true`, [safeOrgId])
                    this.debug(`deleteOrg: [${identityId}][${_orgId}] soft deleted all infras of given org`);
                }
            }

            this.sessionManager.delByOrg(item.orgId);
            this.debug(`deleteOrg: [${identityId}][${_orgId}] done`);
        } catch (e) {
            this.error(`deleteOrg: [${identityId}][${_orgId}]:`, e);
        }
    }
    async deleteOrg(data: any, identityId: string = 'unknown') {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(1)
                    .for(data)
                    .process(async (item: any) => {
                        await this._deleteOrg(item, identityId)
                    })
        } catch (e) {
            this.error(`deleteOrg: [${identityId}]:`, e);
        }
    }

    private async _hardDeleteOrg(data: any, identityId: string = 'unknown') {
        const _orgId = data['orgId']
        try {
            const item = Util._objectWithProperties(data, ['orgId', 'parentOrgId', 'parentPath', 'orgTypeId'])
            this.info(`hardDeleteOrg: [${identityId}][${_orgId}] payload : ${JSON.stringify(item)}`);
            const safeOrgId = parseInt(item.orgId, 10);
            const safeParentPath = (item?.parentPath || []).map((id: any) => parseInt(id, 10)).filter((id: number) => !isNaN(id));
            const infraRes: any = await this.venueMasterDBRepository.execute(`select mac_address from "Infrastructure" where org_id = $1 and is_active = true`, [safeOrgId])

            await this.organizationMasterDBRepository.execute(`delete from "Infrastructure" where org_id = $1`, [safeOrgId])
            this.debug(`hardDeleteOrg: [${identityId}][${_orgId}] deleted infras`);
            await this.organizationMasterDBRepository.execute(`delete from "Venue" where org_id = $1`, [safeOrgId])
            this.debug(`hardDeleteOrg: [${identityId}][${_orgId}] deleted venues`);

            if (item?.orgTypeId == CONSTANT.LEVEL_TYPE.MSP.ID) {
                await this.organizationMasterDBRepository.execute(`delete from webhook_events where webhook_id in (select webhook_id from webhooks where org_id = $1)`, [safeOrgId]);
                this.debug(`hardDeleteOrg: [${identityId}][${_orgId}] deleted webhook_events`);
                await this.organizationMasterDBRepository.execute(`delete from mqtt_events where mqtt_id in (select mqtt_id from mqtt where org_id = $1)`, [safeOrgId]);
                this.debug(`hardDeleteOrg: [${identityId}][${_orgId}] deleted mqtt_events`);
                await this.organizationMasterDBRepository.execute(`delete from webhooks where org_id = $1`, [safeOrgId]);
                this.debug(`hardDeleteOrg: [${identityId}][${_orgId}] deleted webhooks`);
                await this.organizationMasterDBRepository.execute(`delete from mqtt where org_id = $1`, [safeOrgId]);
                this.debug(`hardDeleteOrg: [${identityId}][${_orgId}] deleted mqtt`);
            }
            await this.organizationMasterDBRepository.execute(`delete from "Organization" where org_id = $1`, [safeOrgId])
            this.debug(`hardDeleteOrg: [${identityId}][${_orgId}] deleted org`);
            if (item.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID && item?.parentPath?.length > 0) {
                await this.organizationMasterDBRepository.execute(`update "Organization" set children = array_remove(children, $1), leaf_node = case when array_length(children, 1) = 1 then true else leaf_node end where org_id = ANY($2::int[])`, [safeOrgId, safeParentPath])
                this.debug(`hardDeleteOrg: [${identityId}][${_orgId}] updated parent org children and leaf_node`);
            }
            await this.organizationMasterDBRepository.execute(`delete from alerts where org_id = $1`, [safeOrgId])
            await this.organizationMasterDBRepository.execute(`delete from closed_alerts where org_id = $1`, [safeOrgId])
            this.debug(`hardDeleteOrg: [${identityId}][${_orgId}] deleted alerts`);

            this.sessionManager.delByOrg(item.orgId);
            if (infraRes?.length > 0) {
                const { } = await PromisePool.withConcurrency(Math.min(10, infraRes?.length))
                    .for(infraRes)
                    .process(async (infra: any) => {
                        var macAddress = infra.mac_address;
                        await this.RedisClient.delKey(macAddress.toString()).catch((redisErr: any) => {
                            this.error(`hardDeleteOrg: [${identityId}][${_orgId}] Delete Redis Hash For MAC Address:[${macAddress}]:`, redisErr)
                        })
                        await this.RedisClient.delKey(macAddress.toString() + "_stats").catch((redisErr: any) => {
                            this.error(`hardDeleteOrg: [${identityId}][${_orgId}] del redis for key: ${macAddress}_stats: `, redisErr)
                        })

                        await this.RedisClient.delKey(macAddress.toString() + "_dns_unreachable").catch((redisErr: any) => {
                            this.error(`hardDeleteOrg: [${identityId}][${_orgId}] del redis for key: ${macAddress}_dns_unreachable: `, redisErr)
                        })
                    })
                this.debug(`hardDeleteOrg: [${identityId}][${_orgId}] deleted entries of infras from redis`);
            }
            this.debug(`hardDeleteOrg: [${identityId}][${_orgId}] done`);
        } catch (e) {
            this.error(`hardDeleteOrg: [${identityId}][${_orgId}]:`, e);
        }
    }

    async hardDeleteOrg(data: any, identityId: string = 'unknown') {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(1)
                    .for(data)
                    .process(async (item: any) => {
                        await this._hardDeleteOrg(item, identityId)
                    })
        } catch (e) {
            this.error(`hardDeleteOrg: [${identityId}]:`, e);
        }
    }

}