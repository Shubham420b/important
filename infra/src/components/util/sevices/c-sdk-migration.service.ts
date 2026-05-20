import {
    BindingScope,
    ContextTags,
    inject,
    injectable
} from "@loopback/core";
import {UtilBindings} from "../keys";
import {BaseLogger} from "../../../logging";
import {EntityBindings, EntityHandler} from '../../entity';
import PromisePool from '@supercharge/promise-pool';
import {DbDataSource} from '../../../datasources';
import {KafkaBindings} from '../../kafka/keys';
import {KafkaProducerHandler} from '../../kafka';
import {attachAccessPointObj} from '../../../constants';
import {APIClient, APIClientBindings} from '../../api-client';
import {CGWBindings} from '../../cgw/keys';
import {TipBindings, TipRestAPI} from '../../tip';
import {CommonUtilSDK} from './comman-util-sdk';
import {CacheBindings} from '../../cache/keys';

import {InfraModelCache} from '../../cache';


/**
 * @class SDKMigrationUtil
 *
 */
@injectable({tags: {[ContextTags.KEY]: UtilBindings.CSDK_MIGRATION_UTIL}, scope: BindingScope.SINGLETON})
export class CSDKMigrationUtil extends BaseLogger {

    /**
     * Initializes the SDKMigrationUtil service with logging capabilities.
     *
     * @constructor
     * @private
     */
    constructor(@inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
        @inject('datasources.db')
        private db: DbDataSource,
        @inject(KafkaBindings.PRODUCER_HANDLER)
        private producer: KafkaProducerHandler,
        @inject(TipBindings.REST_API) private tipRestAPI: TipRestAPI,
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
        @inject(UtilBindings.COMMON_UTIL_SDK)
        private commonUtilSDK: CommonUtilSDK,
        @inject(CacheBindings.INFRA_MODEL_CACHE)
        private infraModelCache: InfraModelCache,
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
    ) {
        super({identifier: 'asm'});
    }

    async processStart(auditSDK: any, sdkType: string, identityId: string, groupData?: any) {
        try {

            //return {message: "Entity fetched successfully", data: res.data?.children, error: null};

            let result:any = {
                progress: '0.00%', total_entries: 0, total_entity: 0, total_venue: 0, total_infra: 0, total_entries_processed: 0, total_venue_processed: 0, total_infra_processed: 0, total_entity_processed: 0,
                entity: {total: 0, create_success: 0, create_error: 0, update_success: 0, update_error: 0, match: 0, unknown: 0, get_error: 0, failed_entity: []},
                venue: {venue_type: sdkType == 'CGW_SDK' ? 'site' : 'venue', total: 0, create_success: 0, create_error: 0, update_success: 0, update_error: 0, match: 0, unknown: 0, infra_success: 0, infra_partial_success: 0, infra_partial_failure: 0, infra_failure: 0, infra_no_group_found: 0, infra_failure_catch: 0, get_error: 0, failed_venue: []},
                infra: {total: 0, create_success: 0, create_error: 0, update_success: 0, update_error: 0, match: 0, unknown: 0, failed_infra: []}
            };
            const totalEntries = (await this.db.execute(`SELECT
                (SELECT count(*)::int FROM "Organization" WHERE is_active = true) AS total_entity,
                (SELECT count(*)::int FROM "Venue" WHERE is_active = true) AS total_venue,
                (SELECT count(*)::int FROM "Infrastructure" WHERE is_active = true) AS total_infra;`))[0];
            this.info(`[${sdkType}] Total entries: ${totalEntries}`);
            result.total_venue = totalEntries.total_venue;
            result.total_infra = totalEntries.total_infra;
            result.total_entity = totalEntries.total_entity;
            result.venue.total = totalEntries.total_venue;
            result.infra.total = totalEntries.total_infra;
            result.entity.total = totalEntries.total_entity;
            result.total_entries = totalEntries.total_entity + totalEntries.total_venue + totalEntries.total_infra;

            const orgs = await this.db.execute(`select org_id, org_type_id, tip_entity_id, display_name from "Organization" where is_active = true`);
            if (orgs.length > 0) {
                await PromisePool.withConcurrency(1)
                    .for(orgs)
                    .process(async (org: any, orgIndex: number) => {
                        try {
                            this.info(`[${sdkType}] Getting entity [index:${orgIndex}] [tip_entity_id:${org.tip_entity_id}] `);
                            const entityRes: any = await this.entityHandler.getEntity({id: org.tip_entity_id, name: org.display_name}, {identityId: 'sdk-migration'});
                            if (entityRes.error) {
                                this.error(`[${sdkType}] Error getting entity [index:${orgIndex}] [tip_entity_id:${org.tip_entity_id}] `, entityRes.error);

                                const isStillExist = await this.db.execute(`select org_id from "Organization" where is_active = true and org_id = $1`, [org.org_id])
                                if (isStillExist.length == 0) {
                                    this.info(`[${sdkType}] Entity already deleted from db [index:${orgIndex}] [tip_entity_id:${org.tip_entity_id}] `);
                                    org.event = 'delete_success';
                                    return;
                                }
                                const newEntityRes: any = await this.createEntity(org.org_id, org.display_name);
                                if (newEntityRes.error) {
                                    this.error(`[${sdkType}] Error creating entity [index:${orgIndex}] [tip_entity_id:${org.tip_entity_id}] `, newEntityRes.error);
                                    org.event = 'create_error';
                                    return;
                                }
                                org.event = 'create_success';
                                org.tip_entity_id = newEntityRes.data.id;
                                this.info(`[${sdkType}] Entity created successfully [index:${orgIndex}] [tip_entity_id:${org.tip_entity_id}] `);

                            } else {
                                if (org.display_name != entityRes.data.name) {
                                    this.info(`[${sdkType}] Entity name updated [index:${orgIndex}] [tip_entity_id:${org.tip_entity_id}] `);
                                    const updateEntityRes = await this.entityHandler.updateEntity({id: org.tip_entity_id, name: org.display_name}, {identityId: 'sdk-migration'});
                                    if (updateEntityRes.error) {
                                        this.error(`[${sdkType}] Error updating entity [index:${orgIndex}] [tip_entity_id:${org.tip_entity_id}] `, updateEntityRes.error);
                                        org.event = 'update_error';
                                        return;
                                    }
                                    org.event = 'update_success';
                                    this.info(`[${sdkType}] Entity updated successfully [index:${orgIndex}] [tip_entity_id:${org.tip_entity_id}] `);
                                } else {
                                    org.event = 'match';
                                }
                            }
                            if (org.org_type_id == 1 || org.org_type_id == 2) {
                                this.info(`[${sdkType}] Skipping venues for org [index:${orgIndex}] [tip_entity_id:${org.tip_entity_id}] as org type is ${org.org_type_id}`);
                                return;
                            }
                            const venues = await this.db.execute(`select venue_id as "venueId", site_id as "siteId", org_id as "orgId", venue_type as "venueType", tip_venue_id as "tipVenueId", name as "venueName" from "Venue" where is_active = true and org_id = $1 ${this.CGW_ENABLED ? 'and venue_type = 1' : ''} order by org_id, site_id, venue_type`, [org.org_id]);
                            if (venues.length == 0) {
                                this.info(`[${sdkType}] No venues found for org [index:${orgIndex}] [tip_entity_id:${org.tip_entity_id}]`);
                                return;
                            }
                            await PromisePool.withConcurrency(2)
                                .for(venues)
                                .process(async (venue: any, venueIndex: number) => {
                                    try {
                                        const venueSDKID = this.CGW_ENABLED ? venue.siteId : (venue.tipVenueId ?? 'tip_venue_id');
                                        const prefix = (`[${sdkType}] Getting ${this.CGW_ENABLED ? 'site' : 'venue'} [index:${venueIndex}] [venue_id:${venue.venueId}]`);
                                        this.info(prefix);
                                        const venueRes = await this.entityHandler.getVenue({id: venueSDKID}, {identityId: 'sdk-migration'});
                                        if (venueRes.error) {
                                            this.error(prefix, venueRes.error);
                                            this.info(`${prefix} Venue not found `);
                                            const isVenueExist = await this.db.execute(`select venue_id from "Venue" where is_active = true and venue_id = $1`, [venue.venueId]);
                                            if (isVenueExist.length == 0) {
                                                this.info(`${prefix} Venue already deleted from db `);
                                                venue.event = 'delete_success';
                                                return;
                                            }
                                            const newVenueRes: any = await this.createVenue(venue.venueId, venue.venueName, org.tip_entity_id);
                                            if (newVenueRes.error) {
                                                this.error(`[${sdkType}] Error creating venue [index:${venueIndex}] [${venueSDKID}] `, newVenueRes.error);
                                                venue.event = 'create_error';
                                                return;
                                            }
                                            venue.event = 'create_success';
                                            venue.tipVenueId = newVenueRes.data.id;
                                            this.info(`[${sdkType}] Venue created successfully [index:${venueIndex}] [tip_venue_id:${venue.tipVenueId}] `);

                                        } else {
                                            if (venueRes?.data?.name != venue.venueName || org.tip_entity_id != venueRes?.data?.entity) {
                                                this.info(`[${sdkType}] Venue name updated [index:${venueIndex}] [tip_venue_id:${venue.tipVenueId}] `);
                                                let payload:any = {};
                                                if(venue.venueName) payload['name'] = venue.venueName;
                                                if(org.tip_entity_id && org.tip_entity_id != venueRes?.data?.entity) payload['entity'] = org.tip_entity_id;
                                                console.log(payload);
                                                const updateVenueRes = await this.entityHandler.updateVenue({id: venue.tipVenueId, ...payload}, {identityId: 'sdk-migration'});
                                                if (updateVenueRes.error) {
                                                    venue.event = 'update_error';
                                                    this.error(`[${sdkType}] Error updating venue [index:${venueIndex}] [tip_venue_id:${venue.tipVenueId}] `, updateVenueRes.error);
                                                    return;
                                                }
                                                venue.event = 'update_success';
                                                this.info(`[${sdkType}] Venue updated successfully [index:${venueIndex}] [tip_venue_id:${venue.tipVenueId}] `);
                                            } else {
                                                venue.event = 'match';
                                            }
                                        }
                                        const infras = await this.db.execute(`select infra_item_id as "infraItemId",mac_address as "macAddress", infra_display_name as "infraDisplayName",
                                                                            infra.venue_id as "venueId", org_id as "orgId", infra_type_id as "infraTypeId"
                                                                            from "Infrastructure" infra
                                                                            where is_active = true and venue_id = $1`, [venue.venueId]);
                                        if (infras.length == 0) {
                                            this.info(`[${sdkType}] No infra found for venue [index:${venueIndex}] [tip_venue_id:${venue.tipVenueId}] `);
                                            return;
                                        }
                                        await PromisePool.withConcurrency(5)
                                            .for(infras)
                                            .process(async (infraItem: any, infraIndex: number) => {
                                                try {
                                                    if (!infraItem.macAddress) {
                                                        this.info(`[${sdkType}] No mac address found for infra [index:${infraIndex}] [infraItemId:${infraItem.infraItemId}] `);
                                                        infraItem.event = 'match';
                                                        return;
                                                    }
                                                    const infraTypeObj = await this.infraModelCache.get(infraItem.infraTypeId);

                                                    let infraItemDelObj: any = {...attachAccessPointObj};
                                                    infraItemDelObj.serialNumber = infraItem?.macAddress;
                                                    infraItemDelObj.name = infraItem?.infraDisplayName;
                                                    infraItemDelObj.deviceType = infraTypeObj?.tipDeviceType;
                                                    infraItemDelObj.venue = venue?.tipVenueId ?? "";
                                                    infraItemDelObj.siteId = venue?.siteId ?? "";
                                                    infraItemDelObj.venueId = venue?.venueId ?? "";
                                                    infraItemDelObj.infraItemId = infraItem?.infraItemId;
                                                    infraItemDelObj.infraCategory = infraTypeObj?.infraCategory;
                                                    this.info(`[${sdkType}] Updating/Creating infra [index:${infraIndex}] [infraItemId:${infraItem.infraItemId}] `);
                                                    const infraRes = await this.entityHandler.createInfrastructure(infraItemDelObj, {identityId: 'sdk-migration'});
                                                    if (infraRes.error) {
                                                        this.error(`[${sdkType}] Error updating/creating infra [index:${infraIndex}] [infraItemId:${infraItem.infraItemId}] `, infraRes.error);
                                                        infraItem.event = 'update_error';
                                                        return;
                                                    }
                                                    infraItem.event = 'update_success';
                                                    await this.producer.send(KAFKA.TOPIC.INFRASTRUCTURE_TOPIC, identityId, [
                                                        {
                                                            key: infraItem?.macAddress,
                                                            value: JSON.stringify({
                                                                id: identityId,
                                                                message: {
                                                                    category: KAFKA.CATEGORY.CONFIG_PUSH_INFRASTRUCTURE,
                                                                    data: {
                                                                        infraItemId: infraItem?.infraItemId,
                                                                        macAddress: infraItem?.macAddress,
                                                                        venueId: infraItem?.venueId,
                                                                        infraCategory: infraTypeObj?.infraCategory
                                                                    },
                                                                },
                                                            }),
                                                        },
                                                    ]);
                                                    this.info(`[${sdkType}] Updated/created infra successfully [index:${infraIndex}] [infraItemId:${infraItem.infraItemId}] `);
                                                } catch (e) {
                                                    this.error(`[${sdkType}] Error processing infra [index:${infraIndex}] [infraItemId:${infraItem.infraItemId}] `, e);
                                                } finally {
                                                    if (infraItem.event == 'update_error') {
                                                        result.infra.update_error++;
                                                        result.infra.failed_infra.push(infraItem.macAddress);
                                                    } else if (infraItem.event == 'update_success') {
                                                        result.infra.update_success++;
                                                    } else if (infraItem.event == 'match') {
                                                        result.infra.match++;
                                                    } else {
                                                        result.entity.unknown++;
                                                    }
                                                    result.total_entries_processed++;
                                                    result.total_infra_processed++;
                                                    result.progress = ((result.total_entries_processed / result.total_entries) * 100).toFixed(2) + '%';
                                                    await this.commonUtilSDK.updateProgress(auditSDK, sdkType, result);
                                                }

                                            });


                                        this.info(`[${sdkType}] Venue deleted successfully [index:${venueIndex}] [tip_venue_id:${venue.tipVenueId}] `);
                                        return;
                                    } catch (e) {
                                        this.error(`[${sdkType}] Error processing venue [index:${venueIndex}] [tip_venue_id:${venue.tipVenueId}] `, e);
                                    } finally {
                                        if (venue.event == 'update_error') {
                                            result.venue.update_error++;
                                            result.venue.failed_venue.push(venue.venueId);
                                        } else if (venue.event == 'update_success') {
                                            result.venue.update_success++;
                                        } else if (venue.event == 'match') {
                                            result.venue.match++;
                                        } else if (venue.event == 'create_error') {
                                            result.venue.failed_venue.push(venue.venueId);
                                            result.venue.create_error++;
                                        } else if (venue.event == 'create_success') {
                                            result.venue.create_success++;
                                        } else {
                                            result.entity.unknown++;
                                        }
                                        result.total_entries_processed++;
                                        result.total_venue_processed++;
                                        result.progress = ((result.total_entries_processed / result.total_entries) * 100).toFixed(2) + '%';
                                        await this.commonUtilSDK.updateProgress(auditSDK, sdkType, result);
                                    }
                                })
                            this.info(`[${sdkType}] Venues deleted successfully`);
                            return {message: "Venues deleted successfully", data: null, error: null};

                        } catch (e) {
                            this.error(`[${sdkType}] Error processing entity [index:${orgIndex}] [tip_entity_id:${org.tip_entity_id}] `, e);
                        } finally {
                            if (org.event == 'update_error') {
                                result.entity.failed_entity.push(org.org_id);
                                result.entity.update_error++;
                            } else if (org.event == 'update_success') {
                                result.entity.update_success++;
                            } else if (org.event == 'match') {
                                result.entity.match++;
                            } else if (org.event == 'create_error') {
                                result.entity.failed_entity.push(org.org_id);
                                result.entity.create_error++;
                            } else if (org.event == 'create_success') {
                                result.entity.create_success++;
                            } else {
                                result.entity.unknown++;
                            }
                            result.total_entries_processed++;
                            result.total_entity_processed++;
                            result.progress = ((result.total_entries_processed / result.total_entries) * 100).toFixed(2) + '%';
                            await this.commonUtilSDK.updateProgress(auditSDK, sdkType, result);
                        }
                    })
                this.info(`[${sdkType}] Entities processed successfully`);
            }
            this.info(`[${sdkType}] Fetching infra from ${sdkType}`);
            const res = groupData ?? await this.entityHandler.getEntity({id: '0000-0000-0000'}, {identityId});
            if (res.error) {
                this.error(`[${sdkType}] Error fetching entity: `, res.error);
                return {message: "Error fetching entity from " + sdkType, data: null, error: res.error};
            }
            this.info(`[${sdkType}] Fetched entity: length ${res.data?.children?.length}`);
            if (res.data?.children?.length == 0) {
                this.info(`[${sdkType}] No entity found`);
            }
            const entities = res.data.children || [];

            if (entities.length > 0) {
                let active = 0;
                let deactive = 0;
                const devicesRes = await this.entityHandler.getInventory();
                if(devicesRes.error){
                    this.error(`[${sdkType}] Error fetching inventory: `, devicesRes.error);
                    return {message: "Error fetching inventory from " + sdkType, data: null, error: null};
                }
                const deviceSet = devicesRes.data?.taglist?.reduce((acc: any, device: any) => {
                    if(device.venue){
                        acc.set(device.id, device.serialNumber);
                    }
                    return acc;
                }, new Map());
                await PromisePool.withConcurrency(1)
                    .for(entities)
                    .process(async (entity: any, entityIndex: number) => {
                        const org = await this.db.execute(`select org_id, tip_entity_id from "Organization" where is_active = true and tip_entity_id = $1`, [entity]);
                        if (org.length > 0) {
                            this.info(`[${sdkType}] Entity already part [index:${entityIndex}] [tip_entity_id:${entity}] `);
                            active++;
                            return;
                        }
                        deactive++;
                        this.info(`[${sdkType}] Deleting entity [index:${entityIndex}] [tip_entity_id:${entity}] `);
                        const entityRes = await this.deleteEntity(sdkType, entity, deviceSet);
                        if (entityRes.error) {
                            this.error(`[${sdkType}] Error deleting entity [index:${entityIndex}] [tip_entity_id:${entity}] `, entityRes.error);
                            return;
                        }
                        this.info(`[${sdkType}] Entity deleted successfully [index:${entityIndex}] [tip_entity_id:${entity}] `);
                    })
                console.log(active, deactive);
                this.info(`[${sdkType}] Entities deleted successfully`);
                return {message: "Entities deleted successfully", data: result, error: null};
            }
            await this.commonUtilSDK.updateProgress(auditSDK, sdkType, result);
            return {message: "Entities processed successfully", data: result, error: null};

        } catch (e) {
            this.error(`processStart: [${sdkType}] Error processing infra: `, e);
            return {message: "Error processing infra", data: null, error: e};
        }
    }

    async createEntity(orgId: number, orgDisplayName: string) {
        return new Promise(async (resolve, reject) => {
            const prefixLog = `createEntity: [${orgId}][${orgDisplayName}]`;
            try {
                this.info(`${prefixLog} Creating entity`);
                const entity: any = await this.entityHandler.createEntity({
                    name: orgDisplayName,
                    parent: "0000-0000-0000",
                }, {identityId: 'sdk-migration'});
                if (entity.error) {
                    this.error(`${prefixLog} Error creating entity: `, entity.error);
                    resolve({message: "Error creating entity", data: null, error: entity.error});
                }
                this.info(`${prefixLog} Entity created successfully`);
                try {
                    await this.db.execute(`update "Organization" set tip_entity_id = $1 where org_id = $2`, [entity.data.id, orgId]);
                    const res = await this.apiClient.interMicroServiceCall({method: 'POST', url: process.env.ORG_URL + '/orgDiscrepancies', data: {orgId: orgId, tipEntityId: entity.data.id}})
                    if (res.error) {
                        this.error(`${prefixLog} Error updating org discrepancies: `, res.error);
                        throw res.error;
                    }
                } catch (e) {
                    this.entityHandler.deleteEntity({id: entity.data.id}, {identityId: 'sdk-migration'});
                    this.error(`${prefixLog} Error updating org: `, e);
                    return resolve({message: "Error updating org", data: null, error: e});
                }
                resolve({message: "Entity created successfully", data: entity.data, error: null});
            } catch (e) {
                this.error(`${prefixLog} Error creating entity: `, e);
                return resolve({message: "Error creating entity", data: null, error: e});
            }
        })
    }

    async createVenue(venueId: number, venueName: string, entity: string) {
        return new Promise(async (resolve, reject) => {
            const prefixLog = `createVenue: [${venueId}][${venueName}]`;
            try {
                this.info(`${prefixLog} Creating venue`);
                const venue: any = await this.entityHandler.createVenue({
                    name: venueName,
                    parent: entity,
                }, {identityId: 'sdk-migration'});
                if (venue.error) {
                    this.error(`${prefixLog} Error creating venue: `, venue.error);
                    return resolve({message: "Error creating venue", data: null, error: venue.error});
                }
                this.info(`${prefixLog} Venue created successfully`);
                try {
                    await this.db.execute(`update "Venue" set tip_venue_id = $1 where venue_id = $2`, [venue.data.id, venueId]);
                    const res = await this.apiClient.interMicroServiceCall({method: 'POST', url: process.env.ORG_URL + '/venueDiscrepancies', data: {venueId: venueId, tipVenueId: venue.data.id}})
                    if (res.error) {
                        this.error(`${prefixLog} Error updating venue discrepancies: `, res.error);
                        throw res.error;
                    }
                } catch (e) {
                    this.entityHandler.deleteVenue({id: venue.data.id}, {identityId: 'sdk-migration'});
                    this.error(`${prefixLog} Error updating venue: `, e);
                    return resolve({message: "Error updating venue", data: null, error: e});
                }
                resolve({message: "Venue created successfully", data: venue.data, error: null});
            } catch (e) {
                this.error(`${prefixLog} Error creating venue: `, e);
                resolve({message: "Error creating venue", data: null, error: e});
            }
        })
    }
    async deleteEntity(sdkType: string, id: string, deviceSet: Map<string, string>): Promise<any> {
        const prefixLog = `deleteEntity: [${sdkType}][${id}]`;
        return new Promise(async (resolve, reject) => {
            try {
                const entity = await this.entityHandler.getEntity({id: id}, {identityId: 'sdk-migration'});
                if (entity.error) {
                    this.error(`${prefixLog} Error getting entity: `, entity.error);
                    resolve({message: "Error getting entity", data: null, error: entity.error});
                }
                const children = entity?.data?.children || [];
                if (children.length > 0) {
                    this.info(`${prefixLog} Children found ${children.length}`);
                    await PromisePool.withConcurrency(5)
                        .for(children)
                        .process(async (child: any, childIndex: number) => {
                            this.info(`${prefixLog} Deleting entity child [index:${childIndex}] [tip_entity_id:${child}] `);
                            const childRes = await this.deleteEntity(sdkType, child, deviceSet);
                            if (childRes.error) {
                                this.error(`${prefixLog} Error deleting entity child [index:${childIndex}] [tip_entity_id:${child}] `, childRes.error);
                                return;
                            }
                            this.info(`${prefixLog} Child deleted successfully [index:${childIndex}] [tip_entity_id:${child}] `);
                        })
                    this.info(`${prefixLog} Children deleted successfully`);
                }

                const venues = entity?.data?.venues;
                if (venues.length > 0) {
                    this.info(`${prefixLog} Venues found ${venues.length}`);
                    await PromisePool.withConcurrency(5)
                        .for(venues)
                        .process(async (venue: any, venueIndex: number) => {
                            this.info(`${prefixLog} Deleting venue [index:${venueIndex}] [tip_venue_id:${venue}] `);
                            const venueRes = await this.deleteVenue(sdkType, venue, deviceSet);
                            if (venueRes.error) {
                                this.error(`${prefixLog} Error deleting venue [index:${venueIndex}] [tip_venue_id:${venue}] `, venueRes.error);
                                return;
                            }
                            this.info(`${prefixLog} Venue deleted successfully [index:${venueIndex}] [tip_venue_id:${venue}] `);
                        })
                    this.info(`${prefixLog} Venues deleted successfully`);
                }

                this.info(`${prefixLog} Deleting entity`);
                const entityRes = await this.entityHandler.deleteEntity({id: id}, {identityId: 'sdk-migration'});
                if (entityRes.error) {
                    this.error(`${prefixLog} Error deleting entity: `, entityRes.error);
                    resolve({message: "Error deleting entity", data: null, error: entityRes.error});
                }
                this.info(`${prefixLog} Entity deleted successfully`);

                resolve({message: "Processed entity data", data: null, error: null});
            } catch (e) {
                this.error(`${prefixLog} Error processing entity data: `, e);
                resolve({message: "Error processing entity data", data: null, error: e});
            }
        });
    }
    async deleteVenue(sdkType: string, id: string, deviceSet: Map<string, string>): Promise<any> {
        const prefixLog = `deleteVenue: [${sdkType}][${id}]`;
        return new Promise(async (resolve, reject) => {
            try {
                const venue = await this.entityHandler.getVenue({id: id}, {identityId: 'sdk-migration'});
                if (venue.error) {
                    this.error(`${prefixLog} Error getting venue: `, venue.error);
                    resolve({message: "Error getting venue", data: null, error: venue.error});
                }
                const children = venue?.data?.children || [];
                if (children.length > 0) {
                    this.info(`${prefixLog} Children found ${children.length}`);
                    await PromisePool.withConcurrency(5)
                        .for(children)
                        .process(async (child: any, childIndex: number) => {
                            this.info(`${prefixLog} Deleting venue child [index:${childIndex}] [tip_venue_id:${child}] `);
                            const childRes = await this.deleteVenue(sdkType, child, deviceSet);
                            if (childRes.error) {
                                this.error(`${prefixLog} Error deleting venue child [index:${childIndex}] [tip_venue_id:${child}] `, childRes.error);
                                return;
                            }
                            this.info(`${prefixLog} Venue child deleted successfully [index:${childIndex}] [tip_venue_id:${child}] `);
                        })
                    this.info(`${prefixLog} Children deleted successfully`);
                }

                const devices = venue?.data?.devices;
                if (devices.length > 0) {
                    this.info(`${prefixLog} Devices found ${devices.length}`);
                    await PromisePool.withConcurrency(5)
                        .for(devices)
                        .process(async (device: any, deviceIndex: number) => {
                            const deviceSerial = deviceSet.get(device);
                            this.info(`${prefixLog} Deleting device [index:${deviceIndex}] [device:${deviceSerial || device}] `);
                            if(deviceSerial){
                                const [apRes, gwRes] = await Promise.all([
                                    this.tipRestAPI.deleteAccessPoint(deviceSerial),
                                    this.tipRestAPI.deleteAccessPointGateway(deviceSerial)
                                ])
                                if(apRes.error){
                                    this.error(`${prefixLog} Error deleting access point [index:${deviceIndex}] [device:${deviceSerial || device}] `, apRes.error);
                                }
                                if(gwRes.error){
                                    this.error(`${prefixLog} Error deleting access point gateway [index:${deviceIndex}] [device:${deviceSerial || device}] `, gwRes.error);
                                }


                            }
                            this.info(`${prefixLog} Device deleted successfully [index:${deviceIndex}] [tip_device_id:${device}] `);
                        })
                    this.info(`${prefixLog} Devices deleted successfully`);
                }
                this.info(`${prefixLog} Deleting venue [tip_venue_id:${id}] `);
                const venueRes = await this.entityHandler.deleteVenue({id, venueType: 1}, {identityId: 'sdk-migration'});
                if (venueRes.error) {
                    this.error(`${prefixLog} Error deleting venue [tip_venue_id:${id}] `, venueRes.error);
                    return resolve({message: "Error deleting venue", data: null, error: venueRes.error});
                }
                this.info(`${prefixLog} Venue deleted successfully [tip_venue_id:${id}] `);
                resolve({message: "Processed venue data", data: null, error: null});
            } catch (e) {
                this.error(`${prefixLog} Error processing venue data: `, e);
                resolve({message: "Error processing venue data", data: null, error: e});
            }
        });
    }

}
