import { BindingScope, config, inject, injectable } from "@loopback/core";
import { KafkaConsumerOptions, MessageProcessor } from "../types";
import { EachMessagePayload } from "kafkajs";
import { BaseLogger } from "../../../logging";
import { kafka } from "../decorators";
import { extractKafkaPayload } from "../utils";
import { InfrastructureMasterDBRepository, InfraTypeMasterDBRepository } from "../../../repositories";
import { repository } from "@loopback/repository";
import moment from "moment";
import PromisePool from "@supercharge/promise-pool";
import { STATUS_DEMO, STATUS_MAPPING, STATUS_PENDING } from "../../../constants/string";
import { RedisBindings, RedisClientHandler } from "../../redis";
import { APIClient, APIClientBindings } from "../../api-client";
import { CacheBindings, OrgCache } from "../../cache";


@injectable({ scope: BindingScope.SINGLETON })
@kafka.consumerOption({
    topics: [KAFKA.TOPIC.INFRASTRUCTURE_TOPIC],
    config: { groupId: 'cloud-infrastructure' },
    fromBeginning: true,
    maxConsumer: 2
})
export class CloudInfrastructureProcessor extends BaseLogger implements MessageProcessor {
    constructor(
        @config() options: KafkaConsumerOptions,
        @repository(InfraTypeMasterDBRepository) public InfraTypeRepository: InfraTypeMasterDBRepository,
        @repository(InfrastructureMasterDBRepository) public infrastructureMasterDBRepository: InfrastructureMasterDBRepository,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject(CacheBindings.ORG_CACHE) private orgCache: OrgCache,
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

                if (topic == KAFKA.TOPIC.INFRASTRUCTURE_TOPIC) {
                    switch (category) {
                        case KAFKA.CATEGORY.CREATE_INFRASTRUCTURE:
                            await this.createInfrastructure(data, id);
                            break;
                        case KAFKA.CATEGORY.UPDATE_INFRASTRUCTURE:
                            await this.updateInfrastructure(data, id);
                            break;
                        case KAFKA.CATEGORY.DELETE_INFRASTRUCTURE:
                            await this.deleteInfrastructure(data, id);
                            break;
                        case KAFKA.CATEGORY.CREATE_INFRASTRUCTURE_TELEMETRY:
                            await this.createInfrastructure(data, id);
                            break;
                        case KAFKA.CATEGORY.UPDATE_INFRASTRUCTURE_TELEMETRY:
                            await this.updateInfrastructure(data, id);
                            break;
                        case KAFKA.CATEGORY.DELETE_INFRASTRUCTURE_TELEMETRY:
                            await this.deleteInfrastructure(data, id);
                            break;
                        case KAFKA.CATEGORY.CREATE_INFRATYPE:
                            await this.createInfraType(data, id);
                            break;
                        case KAFKA.CATEGORY.UPDATE_INFRATYPE:
                            await this.updateInfraType(data, id);
                            break;
                        case KAFKA.CATEGORY.DELETE_INFRATYPE:
                            await this.deleteInfraType(data, id);
                            break;
                        case KAFKA.CATEGORY.RESET_PLACED_FLAG:
                            await this.updatePlacementOfInfrastructure(data, id);
                            break;
                        case KAFKA.CATEGORY.PROFILE_CHANGE:
                            await this.updateProfile(data, id);
                            break;
                        case KAFKA.CATEGORY.CONFIG_STATUS_UPDATE:
                            await this.updateConfigStatus(data, id);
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

    private async flushAlerts(item: any, identityId: string) {
        try {
            let lastInfraId = await this.infrastructureMasterDBRepository.execute(`select infra_item_id from public."Infrastructure" where is_active = false and mac_address = $1 order by created_at desc limit 1`, [item.macAddress])

            lastInfraId = lastInfraId[0]?.infra_item_id

            if (lastInfraId) {
                const safeInfraId = parseInt(String(lastInfraId), 10);
                const timestamp = moment().utc().format('YYYY-MM-DD HH:mm:ss')

                const alarmQuery =
                    `
                    with update_rows as (
                        update public."alerts"
                        set alert_status = case when alert_status = 'open' then 'acknowledge' when alert_status = 'silent' then 'silent_acknowledge' end, updated_at = '${timestamp}', is_active = false
                        where alert_type = 'alarm' and infra_id = $1 and (alert_status = 'open' or alert_status = 'silent')
                        returning *
                    )
                    insert into closed_alerts
                    select * FROM update_rows
                    returning id
                    `

                const ticketQuery =
                    `
                    with update_rows as (
                        update alerts
                        set updated_at = '${timestamp}', alert_status = case when alert_status = 'open' then 'acknowledge' when alert_status = 'silent' then 'silent_acknowledge' end, is_active = false
                        where ($1 = any(affected_infras) or infra_id = $1) and alert_type = 'ticket' and (alert_status = 'open' or alert_status = 'silent')
                        returning *
                    )
                    insert into closed_alerts
                    select * FROM update_rows
                    returning id
                    `

                const [alarmRes, ticketRes]: any[] = await Promise.all([
                    this.infrastructureMasterDBRepository.execute(alarmQuery, [safeInfraId]),
                    this.infrastructureMasterDBRepository.execute(ticketQuery, [safeInfraId]),
                ]);
                this.debug(`createInfrastructure: [${identityId}][${lastInfraId}] flushAlerts: Insert alarms in closed_alerts | Result: ${JSON.stringify(alarmRes)}`);
                this.debug(`createInfrastructure: [${identityId}][${lastInfraId}] flushAlerts: Insert tickets in closed_alerts | Result: ${JSON.stringify(ticketRes)}`);

                let combinedIds = [...alarmRes, ...ticketRes]
                if (combinedIds.length > 0) {
                    let deleteQuery = Util.flushAlertsById(combinedIds)
                    let deleteRes = await this.infrastructureMasterDBRepository.execute(deleteQuery)
                    this.debug(`createInfrastructure: [${identityId}][${lastInfraId}] flushAlerts: Delete alerts by ids from alerts | Result: ${JSON.stringify(deleteRes)}`);
                }
                else {
                    this.debug(`createInfrastructure: [${identityId}][${lastInfraId}] flushAlerts: No alerts to move to closed_alerts`);
                }

                const getNotifications =
                    `
                    select * from "alerts"
                    where $1 = any(affected_infras) and alert_type = 'notification' and (alert_status = 'open' or alert_status = 'silent')
                `

                const notificationRes = await this.infrastructureMasterDBRepository.execute(getNotifications, [safeInfraId])

                if (notificationRes?.length) {
                    let allNotifications = await Util.createNotificationQuery(notificationRes, lastInfraId)
                    await this.infrastructureMasterDBRepository.execute(allNotifications)
                    this.debug(`createInfrastructure: [${identityId}][${lastInfraId}] flushAlerts: Moved actionable notifications to historical`);
                }
            }
        } catch (e) {
            this.error(`createInfrastructure: [${identityId}][${item.infraItemId}] flushAlerts: Error: `, e);
        }
    }
    private async _createInfrastructure(data: any, identityId: string = 'unknown') {
        const _infraItemId = data['infraItemId']
        try {
            this.info(`createInfrastructure: [${identityId}][${_infraItemId}] received_data : ${JSON.stringify(data)}`);

            let item = data;
            let infra_status = item?.status
            if (!infra_status) {
                infra_status = item.realInfra == true ? STATUS_PENDING : STATUS_DEMO
            }
            const isShell = item?.macAddress ? false : true;
            if (!isShell) {
                try {
                    let infraExists = await this.infrastructureMasterDBRepository.findOne({ where: { macAddress: item.macAddress } });
                    if (infraExists && infraExists.isActive == true && infraExists.infraItemId == _infraItemId) {
                        this.info(`createInfrastructure: [${identityId}][${_infraItemId}] Infra already exists for same id and mac: ${JSON.stringify(infraExists)}`);
                        return;
                    } else if (infraExists && infraExists.isActive == true) {
                        await this.infrastructureMasterDBRepository.execute(`update "Infrastructure" set is_active = false where mac_address = $1 and is_active = true`, [item.macAddress])
                    }

                } catch (e) {
                    this.error(`createInfrastructure: [${identityId}][${_infraItemId}] Error: `, e);
                }
            }

            item.status = STATUS_MAPPING[infra_status] || infra_status;
            item = { ...item, installed: false, photos: false, initialized: false, validated: false };
            if (item?.status == 'demo') {
                item.initialized = null;
                item.validated = null;
            } else if (item?.status == 'shell') {
                item.initialized = null;
                item.validated = null;
                item.photos = null;
            } else if (item.infraCategory == 2 && item?.status != 'demo') {
                item.validated = null;
            }
            if (item.status == 'connected') {
                item.initialized = true;
            }

            //update band supported value
            let radio: any = {};
            if (item?.bands && Array.isArray(item.bands)) {
                let bands = item.bands || [];
                if (bands.includes('2G')) {
                    radio.radio2g = { supported: true }
                } else {
                    radio.radio2g = { supported: false }
                }
                if (bands.includes('5G')) {
                    radio.radio5g = { supported: true }
                } else {
                    radio.radio5g = { supported: false }
                }
                if (bands.includes('6G')) {
                    radio.radio6g = { supported: true }
                } else {
                    radio.radio6g = { supported: false }
                }
            }
            item = { ...item, ...radio }

            const _org = await this.orgCache.get(item['orgId']);
            if (!_org) {
                this.error(`createInfrastructure: [${identityId}][${_infraItemId}] org not found for id: ${item['orgId']}`)
                return;
            }
            let requiredData = Util._objectWithProperties(item, ['infraItemId', 'infraDisplayName', 'venueId', 'macAddress', 'orgId', 'infraCategory', 'realInfra', 'status', 'infraTypeId', 'type', 'sourceId', 'installed', 'initialized', 'photos', 'validated', 'radio2g', 'radio5g', 'radio6g', 'assetTag', 'serialNumber', 'enabled', 'infraType', 'provisioned','switchProfileId','switchProfile','apProfileId','apProfile', 'rfProfileId','rfProfile']);
            this.info(`createInfrastructure: [${identityId}][${_infraItemId}] payload : ${JSON.stringify(requiredData)}`);
            if (!requiredData.infraType) {
                this.debug(`createInfrastructure: [${identityId}][${_infraItemId}] infraType is missing`)
                const infraTypeData = await this.InfraTypeRepository.findOne({
                    where: { infraTypeId: requiredData.infraTypeId },
                });
                if (infraTypeData) {
                    requiredData.infraType = infraTypeData?.infraType;
                    this.info(`createInfrastructure: [${identityId}][${_infraItemId}] infraType found for id: ${requiredData.infraTypeId} infraType: ${infraTypeData?.infraType}`)
                } else {
                    this.debug(`createInfrastructure: [${identityId}][${_infraItemId}] infraType not found for id: ${requiredData.infraTypeId}`)
                }
            }
            await this.infrastructureMasterDBRepository.create(requiredData)
            this.debug(`createInfrastructure: [${identityId}][${_infraItemId}] created infra`);

            if (!isShell) {
                // Flushing all the keys related to the infra, it is exists
                await Promise.all([
                    this.RedisClient.delKey(item['macAddress'].toString()).catch((redisErr: any) => {
                        this.error(`createInfrastructure: [${identityId}][${_infraItemId}] del redis for key: ${item["macAddress"]}: `, redisErr)
                    }),
                    this.RedisClient.delKey(item['macAddress'].toString() + "_dns_unreachable").catch((redisErr: any) => {
                        this.error(`createInfrastructure: [${identityId}][${_infraItemId}] del redis for key: ${item["macAddress"]}_dns_unreachable: `, redisErr)
                    }),
                ])
                // Setting new values of infra meta data in Redis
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
                    if (data['enabled'] != undefined) {
                        payload['enabled'] = data["enabled"].toString().toLowerCase();
                    }
                    payload['org_type_id'] = _org?.orgTypeId;
                    return payload;
                })();
                await this.RedisClient.set(item['macAddress'], redisPayload).catch((redisErr: any) => {
                    this.error(`createInfrastructure: [${identityId}][${_infraItemId}] set redis for key: ${item["macAddress"]}: `, redisErr)
                })

                this.flushAlerts(item, identityId).catch((e: any) =>
                    this.error(`createInfrastructure: [${identityId}][${_infraItemId}] flushAlerts unhandled: `, e)
                );
            }
            this.debug(`createInfrastructure: [${identityId}][${_infraItemId}] done`);

        } catch (e) {
            this.error(`createInfrastructure: [${identityId}][${_infraItemId}]: `, e);
        }
    }

    async createInfrastructure(data: any, identityId: string = 'unknown') {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data.length > 1)
                await PromisePool.withConcurrency(Math.min(10, data.length))
                    .for(data)
                    .process(async (item: any) => {
                        await this._createInfrastructure(item, identityId)
                    })
            else
                await this._createInfrastructure(data[0], identityId)
        } catch (e) {
            this.error(`createInfrastructure: [${identityId}] :`, e);
        }
    }

    private async _updateInfrastructure(data: any, identityId: string = 'unknown') {
        const _infraItemId = data['infraItemId']
        try {
            const fields = ['infraItemId', 'infraDisplayName', 'venueId', 'macAddress', 'orgId', 'assetTag', 'serialNumber', 'enabled', 'infraType','infraCategory','realInfra','status','switchProfileId','switchProfile','apProfileId','apProfile','rfProfileId','rfProfile']
            let item = Util._objectWithoutUndefined(Util._objectWithProperties(data, fields), fields)
            item.updatedAt = new Date()
            const safeInfraItemId = parseInt(_infraItemId, 10);
            if(data?.status){
                item.status = STATUS_MAPPING[data?.status] || data?.status;
            }

            this.info(`updateInfrastructure: [${identityId}][${_infraItemId}] payload : ${JSON.stringify(item)}`);
            const {action} = data?.mapping || {};

            if(action == 'deactivate'){
                await this.markUEDisconnect({infraCategory: data?.infraCategory, macAddress: data?.mapping?.['macAddress']});
            }
            if(action == 'replace'){
                await this.markUEDisconnect({infraCategory: data?.infraCategory, macAddress: data?.mapping?.['oldMACAddress']});
            }
            await this.infrastructureMasterDBRepository.updateById(_infraItemId, item)
            this.debug(`updateInfrastructure: [${identityId}][${_infraItemId}] updated infra`);



            if (data.previousVenueId != undefined && data.venueId != data.previousVenueId) {

                const initialized = data.previousOrgId != undefined && data.previousOrgId != data.orgId ?  `initialized = case when status = 'shell' or status = 'demo' then null else false end,` : ''
                //reset task values when venue is changed
                await this.infrastructureMasterDBRepository.execute(`
                update "Infrastructure"
                    set installed = false,
                    photos = case when status = 'shell' then null else false end,
                    room = null,
                    location = null,
                    ${initialized}
                    validated = case when status = 'shell' or status = 'demo' or (infra_category = 2 and status != 'demo') then null else false end
                where infra_item_id = $1 and is_active = true`, [safeInfraItemId])
                this.debug(`updateInfrastructure: [${identityId}][${_infraItemId}] updated task of the infra`);
                const timestamp = moment().utc().format('YYYY-MM-DD HH:mm:ss')

                let alarmQuery = `
                    with update_rows as (
                        update alerts
                        set alert_status = case when alert_status = 'open' then 'acknowledge' when alert_status = 'silent' then 'silent_acknowledge' end, updated_at = '${timestamp}', is_active = false
                        where infra_id = $1 and alert_type = 'alarm' and (alert_status = 'open' or alert_status = 'silent')
                        returning *
                    )
                    insert into closed_alerts
                    select * FROM update_rows
                    returning id
                    `;

                let alarmRes = await this.infrastructureMasterDBRepository.execute(alarmQuery, [safeInfraItemId])
                this.debug(`updateInfrastructure: [${identityId}][${_infraItemId}] Insert alarms in closed_alerts | Result: ${JSON.stringify(alarmRes)}`);

                if (alarmRes.length > 0) {
                    let deleteQuery = Util.flushAlertsById(alarmRes)
                    let deleteRes = await this.infrastructureMasterDBRepository.execute(deleteQuery)
                    this.debug(`updateInfrastructure: [${identityId}][${_infraItemId}] Delete alarms from alerts | Result: ${JSON.stringify(deleteRes)}`);
                }
                else {
                    this.debug(`updateInfrastructure: [${identityId}][${_infraItemId}] No alarms to move to closed_alerts`);
                }
            }
            if(action == 'activate' || action == 'replace' || action == 'deactivate'){
                await Promise.all([
                    this.RedisClient.delKey(data?.mapping?.['macAddress'].toString()).catch((redisErr: any) => {
                        this.error(`createInfrastructure: [${identityId}][${_infraItemId}] del redis for key: ${data?.mapping?.['macAddress']}: `, redisErr)
                    }),
                    this.RedisClient.delKey(data?.mapping?.['macAddress'].toString() + "_dns_unreachable").catch((redisErr: any) => {
                        this.error(`createInfrastructure: [${identityId}][${_infraItemId}] del redis for key: ${data?.mapping?.['macAddress']}_dns_unreachable: `, redisErr)
                    }),
                ])
            }
            let updateTaskQuery = '';
            let updateTaskParams: any[] = [];
            if(action == 'replace'){
                updateTaskQuery = `
                 update "Infrastructure"
                    set initialized = case when status = 'shell' or status = 'demo' then null else false end,
                    validated = case when status = 'shell' or status = 'demo' or (infra_category = 2 and status != 'demo') then null else false end
                where infra_item_id = $1 and is_active = true`;
                updateTaskParams = [safeInfraItemId];
                await Promise.all([
                    this.RedisClient.delKey(data?.mapping?.['oldMACAddress'].toString()).catch((redisErr: any) => {
                        this.error(`createInfrastructure: [${identityId}][${_infraItemId}] del redis for key: ${data?.mapping?.['oldMACAddress']}: `, redisErr)
                    }),
                    this.RedisClient.delKey(data?.mapping?.['oldMACAddress'].toString() + "_dns_unreachable").catch((redisErr: any) => {
                        this.error(`createInfrastructure: [${identityId}][${_infraItemId}] del redis for key: ${data?.mapping?.['oldMACAddress']}_dns_unreachable: `, redisErr)
                    }),
                ])
            }
            if(action == 'activate'){
                updateTaskQuery = `
                 update "Infrastructure"
                    set
                    photos = case when status = 'shell' then null else false end,
                    initialized = case when status = 'shell' or status = 'demo' then null else false end,
                    validated = case when status = 'shell' or status = 'demo' or (infra_category = 2 and status != 'demo') then null else false end
                where infra_item_id = $1 and is_active = true`;
                updateTaskParams = [safeInfraItemId];
            }
            if(action == 'deactivate'){
                updateTaskQuery = `
                 update "Infrastructure"
                    set
                    photos = null,
                    initialized = null,
                    validated = null
                where infra_item_id = $1 and is_active = true`;
                updateTaskParams = [safeInfraItemId];
            }
            if(updateTaskQuery){
                await this.infrastructureMasterDBRepository.execute(updateTaskQuery, updateTaskParams)
            }
         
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
                if (data['enabled'] != undefined) {
                    payload['enabled'] = data["enabled"].toString().toLowerCase();
                }
                if (data["orgTypeId"] != undefined)
                    payload['org_type_id'] = data["orgTypeId"];
                return payload;
            })();
            this.debug(`updateInfrastructure: [${identityId}][${_infraItemId}] redis payload: ${JSON.stringify(redisPayload)}`)

            await this.RedisClient.set(item['macAddress'] ?? _infraItemId, redisPayload).catch((redisErr: any) => {
                this.error(`updateInfrastructure: [${identityId}][${_infraItemId}] set redis for key: ${item["macAddress"] ?? _infraItemId}: `, redisErr)
            })
            this.debug(`updateInfrastructure: [${identityId}][${_infraItemId}] done`);
        } catch (e) {
            this.error(`updateInfrastructure: [${identityId}][${_infraItemId}] `, e);
        }
    }

    async updateInfrastructure(data: any, identityId: string = 'unknown') {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                if (data.length > 1)
                    await PromisePool.withConcurrency(Math.min(10, data.length))
                        .for(data)
                        .process(async (item: any) => {
                            await this._updateInfrastructure(item, identityId)
                        })
                else
                    await this._updateInfrastructure(data[0], identityId)
        } catch (e) {
            this.error(`updateInfrastructure: [${identityId}] :`, e);
        }
    }

    private async _deleteInfrastructure(data: any, identityId: string = 'unknown') {
        const _infraItemId = data['infraItemId']
        try {
            const item = Util._objectWithProperties(data, ['infraItemId', 'macAddress', 'vwhVenueId', 'vwhOrgId'])
            this.info(`deleteInfrastructure: [${identityId}][${_infraItemId}] payload: ${JSON.stringify(item)}`);
            const isShell = item?.macAddress ? false : true;

            if (item?.vwhVenueId && item?.vwhOrgId) {
                await this.infrastructureMasterDBRepository.updateById(_infraItemId, { venueId: item?.vwhVenueId, orgId: item?.vwhOrgId });
                this.warn(`deleteInfrastructure: [${identityId}][${_infraItemId}] moved infra to virtual warehouse`);

                if (!isShell) {
                    let infraRes = await this.infrastructureMasterDBRepository.findById(_infraItemId);
                    // moving clients to disconnected state
                    try {
                        await this.markUEDisconnect({infraCategory: infraRes?.infraCategory, macAddress: infraRes?.macAddress!});                        
                        this.debug(`deleteInfrastructure: [${identityId}][${_infraItemId}] marked ue as disconnect`);

                    } catch (e) {
                        this.warn(`deleteInfrastructure: [${identityId}][${_infraItemId}] unable to mark the ue as disconnect:  `, e);
                    }
                }

            } else {
                await this.infrastructureMasterDBRepository.updateById(_infraItemId, { isActive: false });
                this.warn(`deleteInfrastructure: [${identityId}][${_infraItemId}] soft deleted infra`);
            }


            const safeInfraItemId = parseInt(_infraItemId, 10);
            const timestamp = moment().utc().format('YYYY-MM-DD HH:mm:ss')

            const alarmQuery =
                `
                    with update_rows as (
                        update public."alerts"
                        set alert_status = case when alert_status = 'open' then 'acknowledge' when alert_status = 'silent' then 'silent_acknowledge' end, updated_at = '${timestamp}', is_active = false
                        where alert_type = 'alarm' and infra_id = $1 and (alert_status = 'open' or alert_status = 'silent')
                        returning *
                    )
                    insert into closed_alerts
                    select * FROM update_rows
                    returning id
                    `

            const ticketQuery =
                `
                    with update_rows as (
                        update alerts
                        set updated_at = '${timestamp}', alert_status = case when alert_status = 'open' then 'acknowledge' when alert_status = 'silent' then 'silent_acknowledge' end, is_active = false
                        where ($1 = any(affected_infras) or infra_id = $1) and alert_type = 'ticket' and (alert_status = 'open' or alert_status = 'silent')
                        returning *
                    )
                    insert into closed_alerts
                    select * FROM update_rows
                    returning id
                    `

            const [alarmRes, ticketRes]: any[] = await Promise.all([
                this.infrastructureMasterDBRepository.execute(alarmQuery, [safeInfraItemId]),
                this.infrastructureMasterDBRepository.execute(ticketQuery, [safeInfraItemId]),
            ]);
            this.debug(`deleteInfrastructure: [${identityId}][${_infraItemId}] Insert alarms in closed_alerts | Result: ${JSON.stringify(alarmRes)}`);
            this.debug(`deleteInfrastructure: [${identityId}][${_infraItemId}] Insert tickets in closed_alerts | Result: ${JSON.stringify(ticketRes)}`);

            let combinedIds = [...alarmRes, ...ticketRes]
            if (combinedIds.length > 0) {
                let deleteQuery = Util.flushAlertsById(combinedIds)
                let deleteRes = await this.infrastructureMasterDBRepository.execute(deleteQuery)
                this.debug(`deleteInfrastructure: [${identityId}][${_infraItemId}] Delete alerts by ids from alerts | Result: ${JSON.stringify(deleteRes)}`);
            }
            else {
                this.debug(`deleteInfrastructure: [${identityId}][${_infraItemId}] No alerts to move to closed_alerts`);
            }

            const getNotifications =
                `
                        select * from "alerts"
                        where $1 = any(affected_infras) and alert_type = 'notification' and (alert_status = 'open' or alert_status = 'silent')
                    `

            const notificationRes = await this.infrastructureMasterDBRepository.execute(getNotifications, [safeInfraItemId])

            if (notificationRes?.length) {
                let allNotifications = await Util.createNotificationQuery(notificationRes, _infraItemId)
                await this.infrastructureMasterDBRepository.execute(allNotifications)
                this.debug(`deleteInfrastructure: [${identityId}][${_infraItemId}] Moved actionable notifications to historical`);
            }

            let uptime = '';
            let dhcpVsiObject = '';
            if (!isShell) {
                // get dhcp and uptime values before deleting stats
                const statsFields = await this.RedisClient.get(item['macAddress'].toString() + "_stats").catch((redisErr: any) => {
                    this.error(`deleteInfrastructure: [${identityId}][${_infraItemId}] Error fetching stats values: ${item["macAddress"]}_stats: `, redisErr)
                });
                uptime = statsFields.uptime || null;
                dhcpVsiObject = statsFields.dhcp_vsi_object || null;
                await Promise.all([
                    this.RedisClient.delKey(item['macAddress'].toString() + "_stats").catch((redisErr: any) => {
                        this.error(`deleteInfrastructure: [${identityId}][${_infraItemId}] del redis for key: ${item["macAddress"]}_stats: `, redisErr)
                    }),
                    this.RedisClient.delKey(item['macAddress'].toString() + "_dns_unreachable").catch((redisErr: any) => {
                        this.error(`deleteInfrastructure: [${identityId}][${_infraItemId}] del redis for key: ${item["macAddress"]}_dns_unreachable: `, redisErr)
                    }),
                    this.RedisClient.delKey((item['macAddress'] ?? _infraItemId).toString()).catch((redisErr: any) => {
                        this.error(`deleteInfrastructure: [${identityId}][${_infraItemId}] del redis for key: ${item["macAddress"] ?? _infraItemId}: `, redisErr)
                    }),
                ])
            } else {
                await this.RedisClient.delKey((item['macAddress'] ?? _infraItemId).toString()).catch((redisErr: any) => {
                    this.error(`deleteInfrastructure: [${identityId}][${_infraItemId}] del redis for key: ${item["macAddress"] ?? _infraItemId}: `, redisErr)
                });
            }

            if (isShell) {
                return;
            }

            var infraRes = await this.infrastructureMasterDBRepository.findById(_infraItemId)
            if (item?.vwhVenueId && item?.vwhOrgId) {
                // Setting new values of infra meta data in Redis
                const redisPayload = (() => {
                    const payload: any = { "is_supported_by_cloud": "true" };
                    payload['infra_id'] = data["infraItemId"];
                    payload['org_id'] = data["vwhOrgId"];
                    payload['venue_id'] = data["vwhVenueId"];
                    if (infraRes?.infraDisplayName != undefined)
                        payload['infra_name'] = infraRes?.infraDisplayName;
                    if (infraRes["enabled"] != undefined)
                        payload['enabled'] = infraRes["enabled"].toString().toLowerCase();
                    if (infraRes["org_type_id"] != undefined)
                        payload['org_type_id'] = CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID;
                    if (infraRes?.infraCategory != undefined)
                        payload['infra_category'] = infraRes?.infraCategory;
                    if (infraRes?.realInfra != undefined)
                        payload['is_real_infra'] = infraRes?.realInfra.toString();
                    return payload;
                })();

                this.debug(`deleteInfrastructure: [${identityId}][${_infraItemId}] while moving infra to virtual warehouse redis payload: ${JSON.stringify(redisPayload)}`)
                await this.RedisClient.set(item['macAddress'], redisPayload).catch((redisErr: any) => {
                    this.debug(`deleteInfrastructure: [${identityId}][${_infraItemId}] set redis for key: ${item["macAddress"]}: `, redisErr)
                })
            }

            if (infraRes?.status != undefined) {
                let statsPayload = {} as any;
                if (infraRes.status != null) { statsPayload['infra_status'] = infraRes.status }
                if (uptime != null) { statsPayload['uptime'] = uptime }
                if (dhcpVsiObject != null) { statsPayload['dhcp_vsi_object'] = dhcpVsiObject }
                this.info(`deleteInfrastructure: [${identityId}][${_infraItemId}] statsPayload: ${JSON.stringify(statsPayload)}`);

                await this.RedisClient.set(item['macAddress'].toString() + "_stats", statsPayload).catch((redisErr: any) => {
                    this.debug(`deleteInfrastructure: [${identityId}][${_infraItemId}] set redis for key: ${item["macAddress"]}_stats: `, redisErr)
                })
            }
            this.debug(`deleteInfrastructure: [${identityId}][${_infraItemId}] done`);
        } catch (e) {
            this.error(`deleteInfrastructure: [${identityId}][${_infraItemId}] `, e);
        }
    }

    async deleteInfrastructure(data: any, identityId: string = 'unknown') {
        try {
            data = Array.isArray(data) ? data : [data];
            if (data?.length)
                if (data.length > 1)
                    await PromisePool.withConcurrency(Math.min(10, data.length))
                        .for(data)
                        .process(async (item: any) => {
                            await this._deleteInfrastructure(item, identityId)
                        })
                else
                    await this._deleteInfrastructure(data[0], identityId)
        } catch (e) {
            this.error(`deleteInfrastructure: [${identityId}] :`, e);
        }
    }

    async createInfraType(data: any, identityId: string = "unknown") {
        try {
            let infraTypeData = data;

            let requiredData = Util._objectWithProperties(infraTypeData, [
                "infraTypeId",
                "infraType",
                "infraCategory",
                "color"
            ]);

            const threshold = infraTypeData?.ports?.commonCapabilities?.threshold;

            if (threshold && (Object.keys(threshold).length > 0)) {
                requiredData.minimumThreshold = threshold.minimumThreshold;
                requiredData.throttlingThreshold = threshold.throttlingThreshold;
                requiredData.dangerThreshold = threshold.dangerThreshold;
            }

            this.info(
                `createInfraType: [${identityId}] Telemetry Service InfraType Data [ ${KAFKA.CATEGORY.CREATE_INFRATYPE} ] : ${JSON.stringify(requiredData)}`
            );
            const response = await this.InfraTypeRepository.create(requiredData);
            this.debug(
                `createInfraType: [${identityId}] Telemetry Service InfraType Create Response [ ${KAFKA.CATEGORY.CREATE_INFRATYPE} ] : ${JSON.stringify(
                    response
                )}`
            );

            if (threshold && (Object.keys(threshold).length > 0)) {
                const redisPayload = (() => {
                    const payload: any = {};
                    if (threshold.minimumThreshold != undefined)
                        payload['minimumThreshold'] = threshold.minimumThreshold;
                    if (threshold.throttlingThreshold != undefined)
                        payload['throttlingThreshold'] = threshold.throttlingThreshold;
                    if(threshold.dangerThreshold != undefined)
                        payload['dangerThreshold'] = threshold.dangerThreshold;                    
                    return payload;
                })();

                await this.RedisClient.set(`hw:${infraTypeData.infraTypeId}:metadata`, redisPayload).catch((redisErr: any) => {
                    this.error(`createInfraType: [${identityId}][${infraTypeData.infraTypeId}] set redis for key: hw:${infraTypeData.infraTypeId}:metadata : `, redisErr)
                })
            }
        } catch (e) {
            this.error(
                `createInfraType: [${identityId}] Telemetry Service Error [ ${KAFKA.CATEGORY.CREATE_INFRATYPE} ] : ${JSON.stringify(e)}`
            );
        }
    }

    async updateInfraType(data: any, identityId: string = "unknown") {
        try {
            let infraTypeData = data;

            this.info(
                `updateInfraType: [${identityId}] InfraType Data [ ${KAFKA.CATEGORY.UPDATE_INFRATYPE
                } ] : ${JSON.stringify(infraTypeData)}`
            );

            let updateFields = ["infraTypeId", "infraType", "infraCategory", "color"]
            var requiredData = Util._objectWithoutUndefined(Util._objectWithProperties(infraTypeData, updateFields), updateFields);

            const threshold = infraTypeData?.ports?.commonCapabilities?.threshold;

            if (threshold && (Object.keys(threshold).length > 0)) {
                requiredData.minimumThreshold = threshold.minimumThreshold;
                requiredData.throttlingThreshold = threshold.throttlingThreshold;
                requiredData.dangerThreshold = threshold.dangerThreshold;
            }

            this.debug(`updateInfraType: [${identityId}] Required data: ${JSON.stringify(requiredData)}`)

            const prevInfraTypeData = await this.InfraTypeRepository.findOne({
                where: { infraTypeId: infraTypeData.infraTypeId },
            });

            if (!prevInfraTypeData) {
                this.error(
                    `updateInfraType: [${identityId}] Telemetry Service Error [ ${KAFKA.CATEGORY.UPDATE_INFRATYPE} ] : No Infra Type Data found for ${infraTypeData.infraTypeId}`
                );
                return;
            }

            const infraTypeChanged = !!(requiredData?.infraTypeId && requiredData?.infraType && prevInfraTypeData?.infraType != requiredData?.infraType);

            const redisPayload = threshold && Object.keys(threshold).length > 0 ? (() => {
                const payload: any = {};
                if (threshold.minimumThreshold != undefined) payload['minimumThreshold'] = threshold.minimumThreshold;
                if (threshold.throttlingThreshold != undefined) payload['throttlingThreshold'] = threshold.throttlingThreshold;
                if (threshold.dangerThreshold != undefined) payload['dangerThreshold'] = threshold.dangerThreshold;
                return payload;
            })() : null;

            const [response] = await Promise.all([
                this.InfraTypeRepository.updateById(infraTypeData.infraTypeId, requiredData),
                infraTypeChanged
                    ? this.infrastructureMasterDBRepository.execute(`update "Infrastructure" set infra_type = $1 where is_active = true and infra_type_id = $2`, [requiredData?.infraType, parseInt(requiredData?.infraTypeId, 10)])
                    : Promise.resolve(),
                redisPayload
                    ? this.RedisClient.set(`hw:${infraTypeData.infraTypeId}:metadata`, redisPayload).catch((redisErr: any) => {
                        this.error(`createInfraType: [${identityId}][${infraTypeData.infraTypeId}] set redis for key: hw:${infraTypeData.infraTypeId}:metadata : `, redisErr)
                      })
                    : Promise.resolve(),
            ]);
            this.debug(
                `updateInfraType: [${identityId}] Telemetry Service InfraType Update Response [ ${KAFKA.CATEGORY.UPDATE_INFRATYPE
                } ] : ${JSON.stringify(response)}`
            );

        } catch (e) {
            this.error(
                `updateInfraType: [${identityId}] Telemetry Service Error [ ${KAFKA.CATEGORY.UPDATE_INFRATYPE
                } ] : ${JSON.stringify(e)}`
            );
        }
    }

    async deleteInfraType(data: any, identityId: string = "unknown") {
        try {
            let infraTypeData = data;

            this.info(
                `deleteInfraType: [${identityId}] Telemetry Service InfraType Data [ ${KAFKA.CATEGORY.DELETE_INFRATYPE} ] : ${JSON.stringify(infraTypeData)}`
            );
            const response = await this.InfraTypeRepository.deleteById(infraTypeData.infraTypeId);
            this.info(
                `deleteInfraType: [${identityId}] Telemetry Service InfraType Delete Response [ ${KAFKA.CATEGORY.DELETE_INFRATYPE} ] : ${JSON.stringify(
                    response
                )}`
            );

            await this.RedisClient.delKey(`hw:${infraTypeData.infraTypeId}:metadata`).catch((redisErr: any) => {
                this.error(`deleteInfraType: [${identityId}][${infraTypeData.infraTypeId}] del redis for key: hw:${infraTypeData.infraTypeId}:metadata : `, redisErr)
            })

        } catch (e) {
            this.error(
                `deleteInfraType: [${identityId}] Telemetry Service Error [ ${KAFKA.CATEGORY.DELETE_INFRATYPE} ] : ${JSON.stringify(e)}`
            );
        }
    }

    async updatePlacementOfInfrastructure(data: any, identityId: string = 'unknown') {
        try {
            const infra = data

            // Update infra details
            let requiredData = Util._objectWithProperties(infra, ['infra_item_ids'])
            this.info(`updatePlacementOfInfrastructure: [${identityId}] Telemetry Service Required Data [ ${KAFKA.CATEGORY.RESET_PLACED_FLAG} ] : ${JSON.stringify(requiredData)}`);
            if (requiredData?.infra_item_ids && Array.isArray(requiredData?.infra_item_ids) && requiredData?.infra_item_ids?.length) {
                const safeInfraIds = requiredData.infra_item_ids.map((id: any) => parseInt(id, 10)).filter((id: number) => !isNaN(id));
                const response = await this.infrastructureMasterDBRepository.execute(`update "Infrastructure"
        set installed = false
        where infra_item_id = ANY($1::int[]) and (room is null or room = '') and (location is null or location = '')`, [safeInfraIds])
                this.debug(`updatePlacementOfInfrastructure: [${identityId}] Telemetry Service Response [ ${KAFKA.CATEGORY.RESET_PLACED_FLAG} ] : ${JSON.stringify(response)}`);
            }

        } catch (e) {
            this.error(`updatePlacementOfInfrastructure: [${identityId}] Telemetry Service Error [ ${KAFKA.CATEGORY.RESET_PLACED_FLAG} ] : `, e);
        }
    }

    async updateProfile(data: any, identityId: string = 'unknown') {
        try {
            const infra = data

            // Update profile details
            let requiredData = Util._objectWithProperties(infra, ['infraItemIds', 'rfProfile', 'rfProfileId', 'apProfile', 'apProfileId', 'switchProfile', 'switchProfileId', 'ban']);
            this.info(`updateProfile: [${identityId}] Telemetry Service Required Data [ ${KAFKA.CATEGORY.PROFILE_CHANGE} ] : ${JSON.stringify(requiredData)}`);

            if (requiredData?.infraItemIds && requiredData?.infraItemIds?.length) {

                // check added to create infra if update profile kafka message is received before create infra message
                if (requiredData?.infraItemIds?.length == 1) {
                    let infraId = requiredData?.infraItemIds[0];
                    let infraRes = await this.infrastructureMasterDBRepository.findOne({ where: { infraItemId: infraId, isActive: true } });

                    if (!infraRes) {
                        let infraDetails = await this.apiClient.interMicroServiceCall({ method: 'GET', url: `${process.env.INFRA_URL}/infrastructure/${infraId}/details` });

                        if (infraDetails?.data?.error) {
                            this.error(`updateProfile: [${identityId}]: [infraItemId: ${infraId}]: Error fetching details: ${JSON.stringify(infraDetails?.data?.error?.message)}`)
                        } else {
                            this.info(`updateProfile: [${identityId}]: [infraItemId: ${infraId}]: Infra Details: ${JSON.stringify(infraDetails?.data)}`)
                            let infraData = infraDetails?.data;
                            await this.createInfrastructure(infraData, identityId);
                        }
                    }
                }

                let queries = [] as any;
                let params = [] as any;
                let paramIndex = 1;

                const constructProfileQuery = (profileName: string, profileId: string, columnPrefix: string) => {
                    const name = requiredData[profileName] != null ? `$${paramIndex++}` : null;
                    const id = `$${paramIndex++}`;
                    params.push(requiredData[profileName], requiredData[profileId]);
                    return `${columnPrefix}_profile = ${name}, ${columnPrefix}_profile_id = ${id}`;
                };

                if (requiredData?.apProfile && requiredData?.apProfileId) {
                    queries.push(constructProfileQuery('apProfile', 'apProfileId', 'ap'));
                }

                if (requiredData?.switchProfile && requiredData?.switchProfileId) {
                    queries.push(constructProfileQuery('switchProfile', 'switchProfileId', 'switch'));
                }

                if (requiredData?.rfProfile && requiredData?.rfProfileId) {
                    var activeQuery = '';
                    if (requiredData?.ban && Array.isArray(requiredData?.ban)) {
                        var active2g = true, active5g = true, active6g = true;
                        if (requiredData?.ban?.length > 0) {

                            if (requiredData?.ban?.includes('2G')) { active2g = false; }
                            if (requiredData?.ban?.includes('5G')) { active5g = false; }
                            if (requiredData?.ban?.includes('6G')) { active6g = false; }

                            activeQuery = `,radio_2g = radio_2g ||  '{"active": ${active2g}}',
                            radio_5g = radio_5g ||  '{"active": ${active5g}}',
                            radio_6g = radio_6g ||  '{"active": ${active6g}}'`
                        } else if (requiredData?.ban?.length == 0) {

                            activeQuery = `,radio_2g = radio_2g ||  '{"active": ${active2g}}',
                            radio_5g = radio_5g ||  '{"active": ${active5g}}',
                            radio_6g = radio_6g ||  '{"active": ${active6g}}'`
                        }
                    }

                    const rfProfileQuery = constructProfileQuery('rfProfile', 'rfProfileId', 'rf');
                    queries.push(`${rfProfileQuery}${activeQuery}`);

                }

                if (queries?.length > 0 && requiredData?.infraItemIds?.length > 0) {

                    const safeInfraItemIds = (requiredData?.infraItemIds || []).map((id: any) => parseInt(id, 10)).filter((id: number) => !isNaN(id));
                    params.push(safeInfraItemIds);
                    const mainQuery = `
                      update "Infrastructure"
                      set ${queries.join(',')}
                      where is_active = true and infra_item_id = ANY($${paramIndex}::int[]);
                    `;

                    const response = await this.infrastructureMasterDBRepository.execute(mainQuery, params);
                    this.debug(`updateProfile: [${identityId}] Telemetry Service Response [ ${KAFKA.CATEGORY.PROFILE_CHANGE} ] : ${JSON.stringify(response)}`);
                }
            }

        } catch (e) {
            this.error(`updateProfile: [${identityId}] Telemetry Service Error [ ${KAFKA.CATEGORY.PROFILE_CHANGE} ] : `, e);
        }
    }
    private markUEDisconnect = async (params: {infraCategory: number, macAddress: string}) => {
        const {infraCategory, macAddress} = params;
        if (infraCategory == 1) {

            await this.infrastructureMasterDBRepository.execute(`
                    with disconnected_ap_ue_event as (
                    select org_id,venue_id,infra_id,device_serial,mac,vendor,now()::timestamp as timestamp,
                    'disconnected' as userdevice_status,
                    'pipeline.ap.down' as event_type,
                    'Minor' as impact,
                     case when client_type = 'wired' then port else null end as port,
                     ssid, band, channel
                     from device_realtime_clients_new where device_serial = $1 and userdevice_status = 'connected' and infra_id != -1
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
                    `, [macAddress]);




        } else if (infraCategory == 2) {
            await this.infrastructureMasterDBRepository.execute(`
            with disconnected_ue_event as (
            select org_id,venue_id,infra_id,device_serial,mac,vendor,now()::timestamp as timestamp,
            'disconnected' as userdevice_status,
            'pipeline.switch.down' as event_type,
            'Minor' as impact,
            port,vlan
            from device_switch_clients where device_serial = $1 and userdevice_status = 'connected'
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
            `, [macAddress]);
        }
    }

    async updateConfigStatus(data: any, identityId: string = 'unknown') {
        try {
            if (!data?.infraItemId || !data?.status) {
                this.warn(
                    `updateConfigStatus: [${identityId}] Invalid payload received`,
                    data
                );
                return;
            }

            const { infraItemId, status, lastUpdatedAt } = data;

            this.debug(
                `updateConfigStatus: [${identityId}] Updating infraItemId=${infraItemId} → status=${status}`
            );

            const incomingUpdatedAt = lastUpdatedAt ? new Date(lastUpdatedAt) : new Date();

            // Atomic conditional update: only applies if no existing timestamp or incoming is newer
            const updateResult: any = await this.infrastructureMasterDBRepository.execute(
                `UPDATE "Infrastructure"
                 SET config_status = $1, config_status_updated_at = $2
                 WHERE infra_item_id = $3
                   AND (config_status_updated_at IS NULL OR config_status_updated_at <= $2)
                 RETURNING infra_item_id`,
                [status, incomingUpdatedAt, parseInt(infraItemId, 10)]
            );

            if (!updateResult?.length) {
                // Distinguish not-found from stale by checking existence
                const exists: any = await this.infrastructureMasterDBRepository.execute(
                    `SELECT 1 FROM "Infrastructure" WHERE infra_item_id = $1`,
                    [parseInt(infraItemId, 10)]
                );
                if (!exists?.length) {
                    this.warn(`updateConfigStatus: [${identityId}] Infra not found for id=${infraItemId}`);
                } else {
                    this.warn(`updateConfigStatus: [${identityId}] Ignoring stale config status update for infraItemId=${infraItemId}`);
                }
                return;
            }

            this.info(
                `updateConfigStatus: [${identityId}] Successfully updated infraItemId=${infraItemId} → ${status}`
            );

        } catch (e) {
            this.error(`updateConfigStatus: [${identityId}] Telemetry Service Error [${KAFKA.CATEGORY.CONFIG_STATUS_UPDATE}]`, e);
        }
    }

}