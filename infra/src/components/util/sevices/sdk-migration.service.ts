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
import {CATEGORY_AP} from '../../../constants/string';
import {CommonUtilSDK} from './comman-util-sdk';
import {InfraModelCache} from '../../cache';
import {CacheBindings} from '../../cache/keys';


/**
 * @class SDKMigrationUtil
 *
 */
@injectable({tags: {[ContextTags.KEY]: UtilBindings.SDK_MIGRATION_UTIL}, scope: BindingScope.SINGLETON})
export class SDKMigrationUtil extends BaseLogger {

    // Configuration constants
    private static readonly DEFAULT_MAX_PAGES = 50;
    private static readonly DEFAULT_CONCURRENCY = 10;
    private static readonly MAX_MEMORY_ITEMS = 100000; // Safety limit for memory
    private static readonly DEFAULT_PAGE_SIZE = 1000;

    // Dynamic configuration from environment
    private get defaultPageSize(): number {
        const raw = process.env.SDK_MIGRATION_DEFAULT_PAGE_SIZE;
        if (!raw) {
            return SDKMigrationUtil.DEFAULT_PAGE_SIZE;
        }
        const parsed = Number.parseInt(raw, 10);
        if (Number.isNaN(parsed) || parsed <= 0) {
            return SDKMigrationUtil.DEFAULT_PAGE_SIZE;
        }
        return parsed;
    }

    /**
     * Initializes the SDKMigrationUtil service with logging capabilities.
     *
     * @constructor
     * @private
     */
    constructor(@inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
        @inject('datasources.db')
        private db: DbDataSource,
        @inject(UtilBindings.COMMON_UTIL_SDK)
        private commonUtilSDK: CommonUtilSDK,
        @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,
    ) {
        super({identifier: 'sdk-migration-util'});
    }


    async processStart(auditSDK: any, sdkType: string, identityId: string, groupData?: any, options?: any) {
        const {abortMigration = false, abortOnFail = true} = options || {};
        try {
            this.info(`[${sdkType}] Fetching infra from ${sdkType}`);
            const groupsRes = await this.entityHandler.fetchGroups(null, {identityId});
            if (groupsRes.error) {
                this.error(`[${sdkType}] Error fetching  groups: `, groupsRes.error);
                return {message: "Error fetching infra groups from " + sdkType, data: null, error: groupsRes.error};
            }
            this.info(`[${sdkType}] Fetched infra groups: length ${groupsRes?.data?.length}`);
            let _groupData: any = [];
            if (groupsRes?.data?.length != 0) {

                const {results, errors} = await PromisePool.withConcurrency(Math.min(groupsRes?.data?.length, SDKMigrationUtil.DEFAULT_CONCURRENCY))
                    .for(groupsRes?.data)
                    .process(async (item: any) => {
                        this.info(`[${sdkType}] [infra_group_id: ${item.infra_group_id}] item: ${JSON.stringify(item)}`);
                        return await this.fetchGroupInfraWithPagination(item, sdkType, identityId);
                    });
                if (errors.length > 0 && abortOnFail) {
                    this.error(`[${sdkType}] Error fetching infra groups: `, errors);
                    return {message: "Error fetching infra groups from " + sdkType, data: null, error: errors[0]};
                }
                _groupData = results?.flat();
            }
            this.info(`[${sdkType}] Fetched infra groups with infra data : length ${_groupData.length}`);
            if (_groupData.length == 0) {
                this.info(`[${sdkType}] No infra groups found`);
            }

            if (abortMigration) {
                this.info(`[${sdkType}] Aborting migration as user requested`);
                return {message: "Aborting migration", data: null, error: "Aborting migration"};
            }
            let result: any = {
                progress: '0.00%', total_entries: 0, total_venue: 0, total_infra: 0, total_entries_processed: 0, total_venue_processed: 0, total_infra_processed: 0,
                venue: {venue_type: sdkType == 'CGW_SDK' ? 'site' : 'venue', total: 0, create_success: 0, create_error: 0, update_success: 0, update_error: 0, match: 0, unknown: 0, infra_success: 0, infra_partial_success: 0, infra_partial_failure: 0, infra_failure: 0, infra_no_group_found: 0, infra_failure_catch: 0, failed_venue: []},
                infra: {total: 0, create_success: 0, create_error: 0, update_success: 0, update_error: 0, match: 0, unknown: 0, failed_infra: []}
            };
            const data = _groupData.map((item: any) => {
                const groupCloudHeader = this.commonUtilSDK.parseCloudHeader(item.infra_group_id, item['cloud-header']);
                return {
                    siteId: item.infra_group_id,
                    orgId: groupCloudHeader['shasta-org'],
                    cloudHeader: groupCloudHeader,
                    infras: item.infras.map((infra: any) => {
                        const infraCloudHeader = this.commonUtilSDK.parseCloudHeader(infra.mac_address, infra['cloud-header']);
                        return {
                            infraId: infraCloudHeader['shasta-infra'],
                            infraCategory: infraCloudHeader['shasta-infra-category'],
                            venueId: infraCloudHeader['shasta-venue'],
                            macAddress: infra.mac_address?.replace(/-/g, ''),
                            cloudHeader: infraCloudHeader,
                            connectionState: infra.connection_state
                        };
                    })
                };
            });

            const totalEntries = (await this.db.execute(`SELECT
    (SELECT count(*)::int FROM "Venue" WHERE is_active = true AND venue_type = 1) AS total_venue,
    (SELECT count(*)::int FROM "Infrastructure" WHERE is_active = true) AS total_infra;`))[0];
            this.info(`[${sdkType}] Total entries: ${totalEntries}`);
            result.total_venue = totalEntries.total_venue;
            result.total_infra = totalEntries.total_infra;
            result.venue.total = totalEntries.total_venue;
            result.infra.total = totalEntries.total_infra;
            result.total_entries = totalEntries.total_venue + totalEntries.total_infra;
            const venueData = await this.db.execute(`select venue_id as "venueId", site_id as "siteId", org_id as "orgId", venue_type as "venueType" from "Venue" where is_active = true and venue_type = 1 order by org_id, site_id, venue_type limit 1000`)
            this.info(`[${sdkType}] Fetched venue data: length ${venueData.length}`);
            if (venueData.length == 0) {
                this.info(`[${sdkType}] No venue data found`);
            }
            if (venueData.length > 0) {
                this.info(`[${sdkType}] started group info sync: length ${venueData.length}`);
                await PromisePool.withConcurrency(1)
                    .for(venueData)
                    .process(async (item: any, index: number) => {
                        const prefixLog = `groupInfoSync: [${sdkType}][venue_index:${index}][${item.venueId}]`;
                        try {
                            let isError = false;
                            this.info(`${prefixLog} Processing venue: ${item.venueId}`);
                            if (item.venueType == 1) {
                                const groupHandlerRes = await this.groupHandler(sdkType, item, data, index);
                                if (groupHandlerRes.error) {
                                    this.error(`${prefixLog} Error processing venue: `, groupHandlerRes.error);
                                    isError = true;
                                }
                                if (item.event == 'update_error') {
                                    result.venue.failed_venue.push(item.venueId);
                                    result.venue.update_error++;
                                } else if (item.event == 'update_success') {
                                    result.venue.update_success++;
                                } else if (item.event == 'match') {
                                    result.venue.match++;
                                } else if (item.event == 'create_error') {
                                    result.venue.failed_venue.push(item.venueId);
                                    result.venue.create_error++;
                                } else if (item.event == 'create_success') {
                                    result.venue.create_success++;
                                } else {
                                    result.venue.unknown++;
                                }
                                result.total_entries_processed++;
                                result.total_venue_processed++;
                                result.progress = ((result.total_entries_processed / result.total_entries) * 100).toFixed(2) + '%';
                                await this.commonUtilSDK.updateProgress(auditSDK, sdkType, result);
                            }
                            this.info(`${prefixLog} Processed venue: ${item.venueId} ${isError ? 'with error' : 'without error'}`);

                        } catch (e) {
                            this.error(`${prefixLog} Error processing venue: `, e);
                        }
                    });
                this.info(`[${sdkType}] completed group info sync: length ${venueData.length}`);
            }
            if (data.length > 0) {
                this.info(`[${sdkType}] started flush infra group: length ${data.length}`);
                await PromisePool.withConcurrency(10)
                    .for(data)
                    .process(async (item: any, index: number) => {
                        const prefixLog = `flushInfraGroup: [${sdkType}][venue_index:${index}][${item.siteId}]`;
                        try {
                            if (item.event) {
                                this.info(`${prefixLog} active group found. event: ${item.event}`);
                                return;
                            }
                            let isError = false;
                            const resvenuedel = await this.entityHandler.deleteVenue({id: item.siteId, venueType: 1});
                            if (resvenuedel.error) {
                                this.error(`${prefixLog} Error deleting venue: `, resvenuedel.error);
                                isError = true;
                                item.event = "delete_error";
                            } else {
                                item.event = "delete_success";
                            }
                            this.info(`${prefixLog} Processed venue: ${item.siteId} ${isError ? 'with error' : 'without error'}`);
                        } catch (e) {
                            this.error(`${prefixLog} Error processing venue: `, e);
                        }
                    });
                this.info(`[${sdkType}] completed flush infra group: length ${data.length}`);
            }
            if (venueData.length > 0) {

                this.info(`[${sdkType}] started infras sync: site length ${venueData.length}`);
                await PromisePool.withConcurrency(1)
                    .for(venueData)
                    .process(async (item: any, index: number) => {
                        const prefixLog = `groupInfoSync: [${sdkType}][venue_index:${index}][${item.venueId}]`;
                        try {
                            await this.infraProcess(sdkType, item, data, index, result, auditSDK);
                            await this.commonUtilSDK.updateProgress(auditSDK, sdkType, result);
                        } catch (e) {
                            this.error(`${prefixLog} Error processing venue: `, e);
                        }
                    });
                this.info(`[${sdkType}] completed infras sync: site length ${venueData.length}`);
            }
            // console.log(JSON.stringify(data, null, 2));
            if (venueData.length > 0) {
                this.info(`[${sdkType}] failed venue data: ${JSON.stringify(venueData.filter((item: any) => ["update_error", "create_error"].includes(item.event)), null, 2)}`);
                return {message: "Processed venue data", data: result, error: null};
            } else {
                this.info(`[${sdkType}] No venue data found, migration completed`);
                return {message: "No venue data found", data: null, error: null};
            }
        } catch (e) {
            this.error(`processStart: [${sdkType}] Error processing infra: `, e);
            return {message: "Error processing infra", data: null, error: e};
        }
    }

    /**
     * Fetches infrastructure data for a group with pagination, retry logic, and memory safety
     */
    private async fetchGroupInfraWithPagination(item: any, sdkType: string, identityId: string): Promise<any> {
        let __res: any = [];
        let infra_offset = 0;
        let max_num_to_fetch = this.defaultPageSize;
        let totalFetched = 0;

        for (let page = 0; page < SDKMigrationUtil.DEFAULT_MAX_PAGES; page++) {
            infra_offset = page * max_num_to_fetch;

            // Memory safety check
            if (totalFetched > SDKMigrationUtil.MAX_MEMORY_ITEMS) {
                this.warn(`[${sdkType}] [infra_group_id: ${item.infra_group_id}] Memory limit reached (${totalFetched} items), stopping pagination`);
                break;
            }

            const res = await this.entityHandler.fetchInfras({infra_group_id: item.infra_group_id, infra_offset: infra_offset, max_num_to_fetch: max_num_to_fetch}, {identityId});
            if (res.error) {
                this.error(`[${sdkType}] [infra_group_id: ${item.infra_group_id}] Failed to fetch page ${page} after retries`,res.error);
                if(__res.length > 0){
                    this.warn(`[${sdkType}] [infra_group_id: ${item.infra_group_id}] Returning partial data with ${__res[0]?.infras?.length} items`);
                    break;
                }else
                    throw res.error;
            }

            const fetchedCount = res.data?.length ? res.data[0]?.infras?.length || 0 : 0;
            totalFetched += fetchedCount;

            this.info(`[${sdkType}] [infra_group_id: ${item.infra_group_id}] Page ${page + 1}: offset=${infra_offset}, fetched=${fetchedCount}, total=${totalFetched}`);

            if (__res?.length > 0) {
                if (res.data?.length && res.data[0]?.infras?.length) {
                    __res[0] = {...__res[0], infras: [...(__res[0]?.infras || []), ...(res.data[0]?.infras || [])]};
                } else {
                    this.info(`[${sdkType}] [infra_group_id: ${item.infra_group_id}] No more infra data, ending pagination`);
                    break;
                }
            } else {
                __res = res.data || [];
            }

            if (!res.data?.length || !res.data[0]?.infras?.length) {
                this.info(`[${sdkType}] [infra_group_id: ${item.infra_group_id}] Pagination complete - no more data`);
                break;
            }
        }

        return __res;
    }
    async infraProcess(sdkType: string, data: {venueId: number, siteId: number, orgId: number, infraStatus?: string, infraCounter?: {total: number, create_success: number, create_error: number, update_success: number, update_error: number, match: number, unknown: number}}, groups: any, index: number, result: any, auditSDK: any) {
        return new Promise(async (resolve, reject) => {

            const prefixLog = `infraProcess: [${sdkType}][venue_index:${index}][${data.venueId}]`;
            try {
                const group = groups.find((item: any) => item.siteId == data.siteId);
                this.info(`${prefixLog} Processing venue: ${data.venueId}`);
                const infra: {infraItemId: number, macAddress: string, infraDisplayName: string, venueId: number, siteId: number, orgId: number, infraTypeId: number, tipVenueId: number}[] = await this.dbData(sdkType, data.siteId);
                this.info(`${prefixLog} Fetched infra data: length ${infra.length}`);

                if (!group || group.event == 'error') {
                    this.info(`${prefixLog} no group found. event: ${group?.event}`);
                    data.infraStatus = 'no_group_found';
                    if (infra.length > 0) {
                        data.infraStatus = 'failed';
                        data.infraCounter = {total: 0, create_success: 0, create_error: infra.length, update_success: 0, update_error: 0, match: 0, unknown: 0}
                        result.infra = this.commonUtilSDK.mergeObjects(result.infra, data.infraCounter);
                        result.total_infra_processed += infra.length;
                        result.total_entries_processed += infra.length;
                        result.infra.failed_infra.push(...infra.map((item: any) => item.macAddress).filter((it: any) => it));

                        this.commonUtilSDK.updateProgress(auditSDK, sdkType, result);
                    }
                    return resolve({message: "No group found", data: null, error: null});
                }
                if (infra.length == 0) {
                    this.info(`${prefixLog} No infra data found`);
                    data.infraStatus = 'success';
                    data.infraCounter = {total: 0, create_success: 0, create_error: 0, update_success: 0, update_error: 0, match: 0, unknown: 0}
                    const flushRes = await this.flushInfra(sdkType, data, groups, index);
                    this.info(`${prefixLog} Flushed infra data: ${flushRes?.message}`, flushRes?.error);

                    return resolve({message: "No infra data found", data: null, error: null});
                }

                await PromisePool.withConcurrency(1)
                    .for(infra)
                    .process(async (item: any, index: number) => {
                        const prefixLog = `infraProcess: [${sdkType}][venue_index:${index}][infra_index:${index}][${data.venueId}][${item.macAddress}]`;
                        try {
                            this.info(`${prefixLog} Processing infra: event ${item?.event}`);
                            if (!item.macAddress) {
                                this.info(`${prefixLog} infra mac address not found hence marked as match`);
                                item.event = "match";
                                return;
                            }
                            let infraCategory = await this.infraModelCache.getCategory(item.infraTypeId);
                            if (!infraCategory) {
                                this.info(`${prefixLog} infra category not found`);
                                item.event = "infra_category_not_found";
                                return;
                            }
                            item.infraCategory = infraCategory == CATEGORY_AP ? 1 : 2;
                            const existInfra = group.infras.find((infra: any) => infra.macAddress == item.macAddress);
                            if (existInfra) {
                                this.info(`${prefixLog} infra already exists: ${JSON.stringify(existInfra)}`);
                                if (existInfra.venueId != data.venueId || existInfra.infraId != item.infraItemId || existInfra.infraCategory != item.infraCategory) {
                                    this.info(`${prefixLog} infra already exists but with different venueId or infraItemId or infraCategory, valid infra: ${JSON.stringify(item)}, exist infra: ${JSON.stringify(existInfra)}`);
                                    const cheaderres = await this.entityHandler.setCloudHeader({...item, serialNumber: item.macAddress}, {identityId: 'sdk-migration'})
                                    if (cheaderres.error) {
                                        this.error(`${prefixLog} Error setting cloud header: `, cheaderres.error);
                                        existInfra.event = 'update_error';
                                        item.event = 'update_error';
                                        return;
                                    }
                                    this.info(`${prefixLog} infra cloud header set successfully`);
                                    existInfra.event = "update_success";
                                    item.event = "update_success";
                                    return;
                                }
                                this.info(`${prefixLog} infra already exists with same venueId and infraItemId and infraCategory`);
                                existInfra.event = "match";
                                item.event = "match";
                                return;
                            } else {
                                this.info(`${prefixLog} infra does not exist same group, searching in other groups`);
                                const otherGroup = groups.find((item: any) => item.infras.some((it: any) => it.macAddress == item.macAddress && (item?.event != 'delete_success')));
                                let found = false;
                                if (otherGroup) {
                                    found = true;
                                    this.info(`${prefixLog} infra found in other group: ${JSON.stringify(otherGroup)}`);
                                    const existInfra = otherGroup.infras.find((it: any) => it.macAddress == item.macAddress);
                                    const infrares = await this.entityHandler.deleteInfrastructure({siteId: existInfra.siteId, serialNumber: existInfra.macAddress} as any, {identityId: 'sdk-migration'});
                                    if (infrares.error) {
                                        this.error(`${prefixLog} Error deleting infra: `, infrares.error);
                                        item.event = "create_error";
                                        existInfra.event = "delete_error";
                                        return;
                                    }
                                    this.info(`${prefixLog} infra deleted successfully from other group ${existInfra.siteId}`);
                                    existInfra.event = "delete_success";
                                }
                                this.info(`${prefixLog} ${found ? 'infra found in other group and deleted' : 'infra does not exist in other groups'}, creating new infra`);
                                const createRes = await this.entityHandler.createInfrastructure({
                                    siteId: item.siteId,
                                    serialNumber: item.macAddress,
                                    infraItemId: item.infraItemId,
                                    infraCategory: item.infraCategory,
                                    venueId: item.venueId,
                                } as any, {identityId: 'sdk-migration'})
                                if (createRes.error) {
                                    this.error(`${prefixLog} Error creating infra: `, createRes.error);
                                    item.event = 'create_error';
                                    return;
                                }
                                this.info(`${prefixLog} infra created successfully`);
                                item.event = "create_success";
                                return;
                            }
                        } catch (e) {
                            this.error(`${prefixLog} Error processing infra of given venue: `, e);
                        } finally {

                            result.infra = this.commonUtilSDK.mergeObjects(result.infra, this.commonUtilSDK.mapCounter([item], prefixLog));
                            result.total_entries_processed++;
                            result.total_infra_processed++;
                            result.progress = ((result.total_entries_processed / result.total_entries) * 100).toFixed(2) + '%';
                            if (item.event == 'create_error' || item.event == 'update_error' || item.event == 'infra_category_not_found')
                                result.infra.failed_infra.push(item.macAddress);
                            await this.commonUtilSDK.updateProgress(auditSDK, sdkType, result);
                        }
                    });

                this.info(`${prefixLog} ${infra.length} infra processed`);
                this.info(`${prefixLog} failed_infra: ${JSON.stringify(infra.filter((item: any) => ["create_error", "update_error", "infra_category_not_found"].includes(item.event)), null, 2)}`);
                const infraCounter = this.commonUtilSDK.mapCounter(infra, prefixLog);

                if (infraCounter.total == infraCounter.create_success + infraCounter.update_success + infraCounter.match) {
                    data.infraStatus = 'success';
                } else if ((infraCounter.create_error > 0 || infraCounter.update_error > 0) && (infraCounter.create_success > 0 || infraCounter.update_success > 0 || infraCounter.match > 0)) {
                    data.infraStatus = (infraCounter.create_error + infraCounter.update_error) < (infraCounter.create_success + infraCounter.update_success + infraCounter.match) ? 'partial_success' : 'partial_failure';
                } else {
                    data.infraStatus = 'failure';
                }
                data.infraCounter = infraCounter;

                const flushRes = await this.flushInfra(sdkType, data, groups, index);
                this.info(`${prefixLog} Flushed infra data ${flushRes.message}`, flushRes?.error);
                resolve({message: "Processed infra data", data: null, error: null});
            } catch (e) {
                data.infraStatus = 'failure_catch';
                this.error(`${prefixLog} Error processing infra of given venue: `, e);
                resolve({message: "Error processing infra of given venue", data: null, error: e});
            }
        });
    }

    async dbData(sdkType: string, venueId: number) {
        try {
            const res = await this.db.execute(`select infra_item_id as "infraItemId",mac_address as "macAddress", infra_display_name as "infraDisplayName",
                infra.venue_id as "venueId",venue.site_id as "siteId", org_id as "orgId", infra_type_id as "infraTypeId" , tip_venue_id as "tipVenueId"
                from "Infrastructure" infra
                join (select venue_id, site_id, tip_venue_id from "Venue" where is_active = true and site_id = $1) venue on (venue.venue_id = infra.venue_id )
                where is_active = true

            `, [venueId]);
            return res;
        } catch (e) {
            this.error(`[${sdkType}] Error processing infra: `, e);
            return {message: "Error processing infra", data: null, error: e};
        }
    }
    async groupHandler(sdkType: string, data: {venueId: number, siteId: number, orgId: number, event?: string}, groups: any, index: number): Promise<{message: string, data: any, error: any}> {
        return new Promise(async (resolve, reject) => {
            const prefixLog = `groupHandler: [${sdkType}][venue_index:${index}][${data.siteId}]`;
            try {
                const siteId = data.siteId;
                const group = groups.find((item: any) => item.siteId == siteId);
                if (group) {
                    this.info(`${prefixLog} Found group`);
                    if (group.cloudHeader['shasta-org'] != data.orgId || group.cloudHeader['shasta-site-venue'] != data.siteId) {
                        this.info(`${prefixLog} Group cloud header not match`);
                        const venueres = await this.entityHandler.setSiteCloudHeader({siteId: data.siteId, orgId: data.orgId, venueType: 1}, {identityId: 'sdk-migration'});
                        if (venueres.error) {
                            this.error(`${prefixLog} Error updating group: `, venueres.error);
                            group.event = 'error';
                            data.event = 'update_error';
                            return resolve({message: "Error updating group", data: null, error: venueres.error});
                        } else {
                            this.info(`${prefixLog} Group updated successfully`);
                            group.cloudHeader = {"shasta-org": data.orgId, "shasta-site-venue": data.siteId};
                            group.event = "update";
                            group.orgId = data.orgId;
                            data.event = 'update_success';
                            return resolve({message: "Group updated successfully", data: null, error: null});
                        }
                    } else {
                        this.info(`${prefixLog} Group cloud header match`);
                        group.event = "match";
                        data.event = 'match';
                        return resolve({message: "Group cloud header match", data: null, error: null});
                    }
                } else {
                    this.info(`${prefixLog} No group found`);
                    const venueres = await this.entityHandler.createVenue({id: data.siteId, orgId: data.orgId, siteId: data.siteId, venueType: 1}, {identityId: 'sdk-migration'});
                    if (venueres.error) {
                        this.error(`${prefixLog} Error creating group: `, venueres.error);
                        data.event = 'create_error';
                        return resolve({message: "Error creating group", data: null, error: venueres.error});
                    } else {
                        this.info(`${prefixLog} Group created successfully`);
                        data.event = 'create_success';
                        groups.push({event: "create", siteId: data.siteId, orgId: data.orgId, cloudHeader: {"shasta-org": data.orgId, "shasta-site-venue": data.siteId}, infras: []});
                        return resolve({message: "Group created successfully", data: null, error: null});
                    }
                }
            } catch (e) {
                this.error(`${prefixLog} Error groupHandler: `, e);
                resolve({message: "Error groupHandler", data: null, error: e});
            }
        });

    }
    async flushInfra(sdkType: string, data: {venueId: number, siteId: number, orgId: number}, groups: any, index: number): Promise<any> {
        return new Promise(async (resolve, reject) => {
            const prefixLog = `flushInfra: [${sdkType}][venue_index:${index}][${data.venueId}]`;
            try {
                const group = groups.find((item: any) => item.siteId == data.siteId);
                if (!group || group.event == 'error') {
                    this.error(`${prefixLog} Issue with group ${data.siteId}, event ${group ? group?.event : 'not found'}`);
                    return resolve({message: "Issue with group", data: null, error: null});
                }
                this.info(`${prefixLog} Processing venue: ${data.venueId}`);
                if (!group?.infras || group.infras.length == 0) {
                    this.info(`${prefixLog} No infra found`);
                    return resolve({message: "No infra found", data: null, error: null});
                }
                await PromisePool.withConcurrency(1)
                    .for(group.infras)
                    .process(async (infra: any, infraIndex: number) => {
                        const prefixLog = `flushInfra: [${sdkType}][venue_index:${index}][infra_index:${infraIndex}][${data.venueId}][${infra.macAddress}]`;
                        try {
                            this.info(`${prefixLog} Processing infra: event ${infra?.event}`);
                            if (!infra.event || ["delete_error"].includes(infra.event)) {
                                const infrares = await this.entityHandler.deleteInfrastructure({siteId: data.siteId, serialNumber: infra.macAddress} as any, {identityId: 'sdk-migration'});
                                if (infrares.error) {
                                    this.error(`${prefixLog} Error deleting infra: `, infrares.error);
                                    infra.event = "delete_error";
                                    return;
                                }
                                this.info(`${prefixLog} infra deleted successfully`);
                                infra.event = "delete_success";
                                return;
                            }
                            return;
                        } catch (e) {
                            this.error(`${prefixLog} Error processing infra of given venue: `, e);
                            return;
                        }
                    });



                resolve({message: "Processed infra data", data: null, error: null});
            } catch (e) {
                this.error(`${prefixLog} Error processing infra of given venue: `, e);
                resolve({message: "Error processing infra of given venue", data: null, error: e});
            }
        });
    }


}
