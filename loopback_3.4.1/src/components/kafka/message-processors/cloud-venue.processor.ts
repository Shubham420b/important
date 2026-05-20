import { BindingScope, config, inject, injectable } from "@loopback/core";
import { KafkaConsumerOptions, MessageProcessor } from "../types";
import { EachMessagePayload } from "kafkajs";
import { BaseLogger } from "../../../logging";
import { kafka } from "../decorators";
import { extractKafkaPayload } from "../utils";
import { InfrastructureMasterDBRepository, VenueMasterDBRepository } from "../../../repositories";
import { repository } from "@loopback/repository";
import moment from "moment";
import PromisePool from "@supercharge/promise-pool";
import { RedisBindings, RedisClientHandler } from "../../redis";

@injectable({ scope: BindingScope.SINGLETON })
@kafka.consumerOption({
    topics: [KAFKA.TOPIC.VENUE_TOPIC],
    config: { groupId: 'cloud-venue' },
    fromBeginning: true,
    maxConsumer: 2
})
export class CloudVenueProcessor extends BaseLogger implements MessageProcessor {
    constructor(
        @config() options: KafkaConsumerOptions,
        @repository(VenueMasterDBRepository) public venueMasterDBRepository: VenueMasterDBRepository,
        @repository(InfrastructureMasterDBRepository) public infrastructureMasterDBRepository: InfrastructureMasterDBRepository,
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

                if (topic == KAFKA.TOPIC.VENUE_TOPIC) {
                    switch (category) {
                        case KAFKA.CATEGORY.CREATE_VENUE:
                            await this.createVenue(data, id);
                            break;
                        case KAFKA.CATEGORY.UPDATE_VENUE:
                            await this.updateVenue(data, id);
                            break;
                        case KAFKA.CATEGORY.DELETE_VENUE:
                            await this.deleteVenue(data, id);
                            break;
                        case KAFKA.CATEGORY.HARD_DELETE_VENUE:
                            await this.hardDeleteVenue(data, id);
                            break;
                        case KAFKA.CATEGORY.CREATE_VENUE_TELEMETRY:
                            await this.createVenue(data, id);
                            break;
                        case KAFKA.CATEGORY.UPDATE_VENUE_TELEMETRY:
                            await this.updateVenue(data, id);
                            break;
                        case KAFKA.CATEGORY.DELETE_VENUE_TELEMETRY:
                            await this.deleteVenue(data, id);
                            break;
                        case KAFKA.CATEGORY.HARD_DELETE_VENUE_TELEMETRY:
                            await this.hardDeleteVenue(data, id);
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

    private async _createVenue(data: any, identityId: string = 'unknown') {
        const _venueId = data['venueId']
        try {
            let item = Util._objectWithProperties(data, ['orgId', 'venueName', 'venueId', 'parentVenueId', 'venueType', 'state', 'leafNode', 'country', 'venueAddress', 'parentPath', 'timeZone', 'excludeBilling', 'siteId', 'venueNotes','vstack']);
            item.parentVenueId = item?.parentVenueId || null
            this.info(`createVenue: [${identityId}][${_venueId}] payload : ${JSON.stringify(item)}`);
            const query = `INSERT INTO "public"."Venue"("venue_id","name","is_active","venue_type","state","parent_path","leaf_node","created_at","country","venue_address","alarm_notifications","org_id","parent_venue_id", "time_zone", "exclude_billing", "site_id", "venue_notes","vstack") 
                VALUES($1,$2,$3,$4,$5,$6,$7,$8::TIMESTAMP WITH TIME ZONE,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)`
            await this.venueMasterDBRepository.execute(query, [item.venueId, item.venueName, true, item.venueType, item.state, `{${item.parentPath.join(',')}}`, true, JSON.stringify(new Date()), item?.country || null, JSON.stringify(item.venueAddress), false, item.orgId, item.parentVenueId, item.timeZone, item.excludeBilling, item.siteId, item.venueNotes, item.vstack ?? false])
            this.debug(`createVenue: [${identityId}][${_venueId}]: created venue`);
            if (item?.parentPath && item.parentPath?.length > 0) {
                const safeVenueId = parseInt(item.venueId, 10);
                const safeParentPath = (item?.parentPath || []).map((id: any) => parseInt(id, 10)).filter((id: number) => !isNaN(id));
                await this.venueMasterDBRepository.execute(`UPDATE "Venue" SET children = array_append(children, $1), leaf_node = false where venue_id = ANY($2::int[])`, [safeVenueId, safeParentPath])
                this.debug(`createVenue: [${identityId}][${_venueId}]: updated parent venue children and leaf node`);
            }
            
            // Initialize venue Redis cache with initial venue data
            const initialRedisCacheFields = this.getRedisCacheableFields();
            const initialVenueRedisData: Record<string, any> = {};
            let hasInitialData = false;

            initialRedisCacheFields.forEach(field => {
                if (item[field] !== undefined) {
                    const redisFieldName = this.mapVenueFieldToRedisKey(field);
                    initialVenueRedisData[redisFieldName] = item[field];
                    hasInitialData = true;
                }
            });

            // Initialize Redis venue cache if we have any data to cache
            if (hasInitialData) {
                await this.updateVenueRedisCache(_venueId, initialVenueRedisData, identityId);
            }
            
            this.debug(`createVenue: [${identityId}][${_venueId}]: done`);
        } catch (e) {
            this.error(`createVenue: [${identityId}][${_venueId}]:`, e);
        }
    }

    async createVenue(data: any, identityId: string = 'unknown') {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(Math.min(10, data.length))
                    .for(data)
                    .process(async (item: any) => {
                        await this._createVenue(item, identityId)
                    })
        } catch (e) {
            this.error(`createVenue: [${identityId}]:`, e);
        }
    }

    private async _updateVenue(data: any, identityId: string = 'unknown') {
        const _venueId = data['venueId']
        try {
            const updateFields = ['venueName', 'state', 'country', 'venueAddress', 'alarmNotifications', 'timeZone', 'excludeBilling', 'venueNotes']
            const item = Util._objectWithoutUndefined(Util._objectWithProperties(data, updateFields), updateFields)
            this.info(`updateVenue: [${identityId}][${_venueId}] payload : ${JSON.stringify(item)}`);
            if (item?.country != undefined) {
                item.country = item?.country || null;
            }
            await this.venueMasterDBRepository.updateById(data.venueId, item)
            this.debug(`updateVenue: [${identityId}][${_venueId}]: updated venue in database`);

            // Get which venue fields should be cached in Redis
            const redisCacheFields = this.getRedisCacheableFields();
            
            const venueRedisData: Record<string, any> = {};
            let hasRedisUpdates = false;

            redisCacheFields.forEach(field => {
                if (item[field] !== undefined) {
                    // Map database field names to Redis field names if needed
                    const redisFieldName = this.mapVenueFieldToRedisKey(field);
                    venueRedisData[redisFieldName] = item[field];
                    hasRedisUpdates = true;
                }
            });

            if (hasRedisUpdates) {
                await this.updateVenueRedisCache(_venueId, venueRedisData, identityId);
            }

            this.debug(`updateVenue: [${identityId}][${_venueId}]: done`);

        } catch (e) {
            this.error(`updateVenue: [${identityId}][${_venueId}] :`, e);
        }
    }

    async updateVenue(data: any, identityId: string = 'unknown') {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(Math.min(10, data.length))
                    .for(data)
                    .process(async (item: any) => {
                        await this._updateVenue(item, identityId);
                    })
        } catch (e) {
            this.error(`updateVenue: [${identityId}] :`, e);
        }
    }

    private async _deleteVenue(data: any, identityId: string = 'unknown') {
        const _venueId = data['venueId']
        try {
            const item = Util._objectWithProperties(data, ['venueId', 'parentVenueId', 'parentPath', 'orgId', 'vwhVenueId', 'vwhOrgId'])
            this.info(`deleteVenue: [${identityId}][${_venueId}] payload : ${JSON.stringify(item)}`);

            const safeVenueId = parseInt(item.venueId, 10);
            const safeParentPath = (item?.parentPath || []).map((id: any) => parseInt(id, 10)).filter((id: number) => !isNaN(id));
            await Promise.all([
                this.venueMasterDBRepository.execute(`update "Venue" set is_active = false where venue_id = $1`, [safeVenueId]),
                item?.parentPath?.length > 0 ?
                    this.venueMasterDBRepository.execute(`update "Venue" set children = array_remove(children, $1), leaf_node = case when array_length(children, 1) = 1 then true else leaf_node end where venue_id = ANY($2::int[])`, [safeVenueId, safeParentPath]) : Promise.resolve(null)
            ])
            this.debug(`deleteVenue: [${identityId}][${_venueId}] soft deleted venue`);
            if (item?.parentPath?.length)
                this.debug(`deleteVenue: [${identityId}][${_venueId}] updated parent venue children and leaf node`);


            const infraRes: any = await this.venueMasterDBRepository.execute(`select mac_address, infra_item_id, status, infra_category, real_infra, infra_display_name, enabled from "Infrastructure" where venue_id = $1 and is_active = true`, [safeVenueId])
            if (infraRes.length) {

                const timestamp = moment().utc().format('YYYY-MM-DD HH:mm:ss')
                const updateAlarmQuery =
                    `
                        with update_rows as (
                            update public."alerts"
                            set alert_status = case when alert_status = 'open' then 'acknowledge' when alert_status = 'silent' then 'silent_acknowledge' end, updated_at = '${timestamp}', is_active = false
                            where venue_id = $1 and (alert_status = 'open' or alert_status = 'silent')
                            returning *
                        )
                        insert into public."closed_alerts"
                        select * FROM update_rows
                        returning id
                        `
                let alarmRes: any = await this.venueMasterDBRepository.execute(updateAlarmQuery, [safeVenueId])
                this.debug(`deleteVenue: [${identityId}][${_venueId}] Inserted alarms in closed_alerts | Result: ${JSON.stringify(alarmRes)}`);

                if (alarmRes.length > 0) {
                    let deleteQuery = Util.flushAlertsById(alarmRes)
                    let deleteRes = await this.venueMasterDBRepository.execute(deleteQuery)
                    this.debug(`deleteVenue: [${identityId}][${_venueId}] Delete alarms by ids from alerts | Result: ${JSON.stringify(deleteRes)}`);
                } else {
                    this.debug(`deleteVenue: [${identityId}][${_venueId}] No alarms to move to closed_alerts`);
                }

                const { } = await PromisePool.withConcurrency(Math.min(10, infraRes?.length))
                    .for(infraRes)
                    .process(async (infra: any) => {
                        var macAddress = infra.mac_address;
                        const isShell = infra?.mac_address ? false : true;
                        // get dhcp and uptime values before deleting stats
                        let uptime: any = null;
                        let dhcpVsiObject: any = null;
                        if (!isShell) {
                            const statsFields = await this.RedisClient.get(macAddress.toString() + "_stats").catch((redisErr: any) => {
                                this.error(`deleteVenue: [${identityId}][${_venueId}] Error fetching stats values: ${macAddress}_stats: `, redisErr)
                            });

                            uptime = statsFields?.uptime || null;
                            dhcpVsiObject = statsFields?.dhcp_vsi_object || null;
                        }
                        await this.RedisClient.delKey((macAddress ?? infra.infra_item_id).toString()).catch((redisErr: any) => {
                            this.error(`deleteVenue: [${identityId}][${_venueId}] del redis for key: ${macAddress}: `, redisErr)
                        })

                        if (!isShell) {
                            await this.RedisClient.delKey(macAddress.toString() + "_stats").catch((redisErr: any) => {
                                this.error(`deleteVenue: [${identityId}][${_venueId}] del redis for key: ${macAddress}_stats: `, redisErr)
                            })


                            await this.RedisClient.delKey(macAddress.toString() + "_dns_unreachable").catch((redisErr: any) => {
                                this.error(`deleteVenue: [${identityId}][${_venueId}] del redis for key: ${macAddress}_dns_unreachable: `, redisErr)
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
                                    this.debug(`deleteVenue: [${identityId}][${_venueId}][${macAddress}] marked ue as disconnect`);

                                } catch (e) {
                                    this.warn(`deleteVenue: [${identityId}][${_venueId}][${macAddress}] unable to mark the ue as disconnect:  `, e);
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

                                payload['enabled'] = infra?.enabled?.toString().toLowerCase();
                                payload['org_type_id'] = CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID
                                payload['is_real_infra'] = infra?.real_infra.toString();
                                return payload;
                            })();
                            await this.RedisClient.set((macAddress ?? infra.infra_item_id).toString(), redisPayload).catch((redisErr: any) => {
                                this.error(`deleteVenue: [${identityId}][${_venueId}] set redis for key: ${macAddress}: `, redisErr)
                            })
                        }

                        if (!isShell) {
                            let statsPayload = {} as any;
                            if (infra.status != null) { statsPayload['infra_status'] = infra.status }
                            if (uptime != null) { statsPayload['uptime'] = uptime }
                            if (dhcpVsiObject != null) { statsPayload['dhcp_vsi_object'] = dhcpVsiObject }
                            this.info(`deleteVenue: [${identityId}] statsPayload: ${JSON.stringify(statsPayload)}`);

                            await this.RedisClient.set(macAddress.toString() + "_stats", statsPayload).catch((redisErr: any) => {
                                this.error(`deleteVenue: [${identityId}][${_venueId}] set redis for key: ${macAddress}_stats: `, redisErr)
                            })
                        }

                    })
                this.debug(`deleteVenue: [${identityId}][${_venueId}] ${(item?.vwhVenueId != null && item?.vwhVenueId != undefined) && (item?.vwhOrgId != null && item?.vwhOrgId != undefined) ? 'moved infras to virtual warehouse in redis' : 'deleted entries of infras in redis'}`);
                if (item?.vwhVenueId && item?.vwhOrgId) {
                    await this.venueMasterDBRepository.execute(`update "Infrastructure" set venue_id = $1, org_id = $2, enabled = true, status = case when status = 'disconnected' then 'pending' else status end where venue_id = $3 and is_active = true`, [parseInt(item.vwhVenueId, 10), parseInt(item.vwhOrgId, 10), safeVenueId])
                } else {
                    await this.venueMasterDBRepository.execute(`update "Infrastructure" set is_active = false where venue_id = $1 and is_active = true`, [safeVenueId])
                }
                this.debug(`deleteVenue: [${identityId}][${_venueId}] ${((item?.vwhVenueId != null && item?.vwhVenueId != undefined) && (item?.vwhOrgId != null && item?.vwhOrgId != undefined)) ? 'moved infras to virtual warehouse' : 'soft deleted infras'}`);
            }
            
            // Clean up venue Redis key
            await this.RedisClient.delKey("venue_" + _venueId.toString()).catch((redisErr: any) => {this.error(`deleteVenue: [${identityId}][${_venueId}] del redis for key: venue_${_venueId}: `, redisErr)})
            
            this.debug(`deleteVenue: [${identityId}][${_venueId}] done`);
        } catch (e) {
            this.error(`deleteVenue: [${identityId}][${_venueId}]:`, e);
        }
    }
    async deleteVenue(data: any, identityId: string = 'unknown') {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(1)
                    .for(data)
                    .process(async (item: any) => {
                        await this._deleteVenue(item, identityId)
                    })
        } catch (e) {
            this.error(`deleteVenue: [${identityId}]:`, e);
        }
    }

    /**
     * Updates Redis venue key with venue data
     * 
     * Redis hash venue_{id} contains ONLY 2 fields:
     * - state: venue state (active/inactive/etc.)
     * - venue_name: venue display name
     * 
     * @param venueId - The venue ID
     * @param venueData - Object containing venue properties to update (state, venue_name)
     * @param identityId - Identity ID for logging
     */
    private async updateVenueRedisCache(venueId: number, venueData: Record<string, any>, identityId: string = 'unknown') {
        try {
            const venueRedisKey = `venue_${venueId}`;
            
            if (Object.keys(venueData).length > 0) {
                await this.RedisClient.set(venueRedisKey, venueData);
                
                const updatedKeys = Object.keys(venueData).join(', ');
                this.debug(`updateVenueRedisCache: [${identityId}][${venueId}] Updated Redis key '${venueRedisKey}' with properties: ${updatedKeys}`);
            } else {
                this.debug(`updateVenueRedisCache: [${identityId}][${venueId}] No fields to update`);
            }

        } catch (e) {
            this.error(`updateVenueRedisCache: [${identityId}][${venueId}] Error updating venue Redis cache:`, e);
        }
    }

    /**
     * Gets the list of venue fields that should be cached in Redis
     * Redis venue_{id} hash contains 3 fields: venue_id, state and venue_name
     * @returns Array of database field names that should be cached
     */
    private getRedisCacheableFields(): string[] {
        return [
            'state',
            'venueName',
            'venueId'
        ];
    }

    /**
     * Maps database field names to Redis field names
     * @param dbFieldName - Database field name
     * @returns Redis field name
     */
    private mapVenueFieldToRedisKey(dbFieldName: string): string {
        const fieldMapping: Record<string, string> = {
            'venueId': 'venue_id',
            'venueName': 'venue_name',
            'state': 'state'
        };
        
        return fieldMapping[dbFieldName] || dbFieldName;
    }


    private async _hardDeleteVenue(data: any, identityId: string = 'unknown') {
        const _venueId = data['venueId']
        try {
            const item = Util._objectWithProperties(data, ['venueId', 'parentVenueId', 'parentPath', 'orgId', 'vwhVenueId', 'vwhOrgId'])
            this.info(`hardDeleteVenue: [${identityId}][${_venueId}] payload : ${JSON.stringify(item)}`);

            this.debug(`hardDeleteVenue: [${identityId}][${_venueId}] soft deleted venue`);
            const safeVenueId = parseInt(item.venueId, 10);
            const safeParentPath = (item?.parentPath || []).map((id: any) => parseInt(id, 10)).filter((id: number) => !isNaN(id));
            if (item?.parentPath?.length) {
                await this.venueMasterDBRepository.execute(`update "Venue" set children = array_remove(children, $1), leaf_node = case when array_length(children, 1) = 1 then true else leaf_node end where venue_id = ANY($2::int[])`, [safeVenueId, safeParentPath])
                this.debug(`hardDeleteVenue: [${identityId}][${_venueId}] updated parent venue children and leaf node`);
            }


            const infraRes: any = await this.venueMasterDBRepository.execute(`select mac_address, infra_item_id, status, infra_category, real_infra, infra_display_name, enabled from "Infrastructure" where venue_id = $1 and is_active = true`, [safeVenueId])
            if (infraRes.length) {

                const timestamp = moment().utc().format('YYYY-MM-DD HH:mm:ss')
                const updateAlarmQuery =
                    `
                        with update_rows as (
                            update public."alerts"
                            set alert_status = 'acknowledge', updated_at = '${timestamp}', is_active = false
                            where venue_id = $1 and alert_status = 'open'
                            returning *
                        )
                        insert into public."closed_alerts"
                        select * FROM update_rows
                        returning id
                        `
                let alarmRes: any = await this.venueMasterDBRepository.execute(updateAlarmQuery, [safeVenueId])
                this.debug(`hardDeleteVenue: [${identityId}][${_venueId}] Inserted alarms in closed_alerts | Result: ${JSON.stringify(alarmRes)}`);

                if (alarmRes.length > 0) {
                    let deleteQuery = Util.flushAlertsById(alarmRes)
                    let deleteRes = await this.venueMasterDBRepository.execute(deleteQuery)
                    this.debug(`hardDeleteVenue: [${identityId}][${_venueId}] Delete alarms by ids from alerts | Result: ${JSON.stringify(deleteRes)}`);
                } else {
                    this.debug(`hardDeleteVenue: [${identityId}][${_venueId}] No alarms to move to closed_alerts`);
                }

                const { } = await PromisePool.withConcurrency(Math.min(10, infraRes?.length))
                    .for(infraRes)
                    .process(async (infra: any) => {
                        var macAddress = infra.mac_address;
                        const isShell = infra?.mac_address ? false : true;
                        
                        await this.RedisClient.delKey((macAddress ?? infra.infra_item_id).toString()).catch((redisErr: any) => {
                            this.error(`hardDeleteVenue: [${identityId}][${_venueId}] del redis for key: ${macAddress}: `, redisErr)
                        })

                        if (!isShell) {
                            await this.RedisClient.delKey(macAddress.toString() + "_stats").catch((redisErr: any) => {
                                this.error(`hardDeleteVenue: [${identityId}][${_venueId}] del redis for key: ${macAddress}_stats: `, redisErr)
                            })


                            await this.RedisClient.delKey(macAddress.toString() + "_dns_unreachable").catch((redisErr: any) => {
                                this.error(`hardDeleteVenue: [${identityId}][${_venueId}] del redis for key: ${macAddress}_dns_unreachable: `, redisErr)
                            })
                        }

                      

                    })
                this.debug(`hardDeleteVenue: [${identityId}][${_venueId}] hard deleting infras`);
                await this.venueMasterDBRepository.execute(`delete from "Infrastructure" where venue_id = $1 and is_active = true`, [safeVenueId])
                this.debug(`hardDeleteVenue: [${identityId}][${_venueId}] hard deleted infras`);
            }
            this.debug(`hardDeleteVenue: [${identityId}][${_venueId}] hard deleting venue`);
            await this.venueMasterDBRepository.execute(`delete from "Venue" where venue_id = $1 and is_active = true`, [safeVenueId])
            this.debug(`hardDeleteVenue: [${identityId}][${_venueId}] hard deleted venue`);
            // Clean up venue Redis key
            await this.RedisClient.delKey("venue_" + _venueId.toString()).catch((redisErr: any) => {this.error(`hardDeleteVenue: [${identityId}][${_venueId}] del redis for key: venue_${_venueId}: `, redisErr)})
            this.debug(`hardDeleteVenue: [${identityId}][${_venueId}] done`);
        } catch (e) {
            this.error(`hardDeleteVenue: [${identityId}][${_venueId}]:`, e);
        }
    }
    async hardDeleteVenue(data: any, identityId: string = 'unknown') {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                await PromisePool.withConcurrency(1)
                    .for(data)
                    .process(async (item: any) => {
                        await this._hardDeleteVenue(item, identityId)
                    })
        } catch (e) {
            this.error(`deleteVenue: [${identityId}]:`, e);
        }
    }
}
