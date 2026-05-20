import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { DbDataSource, ReaderDbDataSource } from '../../../datasources';
import { OrgCacheItem } from '../types';
import { LRUCache } from 'lru-cache'
import { CacheBindings } from '../keys';
import {REL_CACHE_ORG_CODE} from '../enum';

const fields: string = `org_id as "orgId", top_msp_id as "topMspId", org_type_id as "orgTypeId", parent_path as "parentPath"`;
/**
 * Temporary cache for organization data
 */
@injectable({ tags: { [ContextTags.KEY]: CacheBindings.ORG_CACHE }, scope: BindingScope.SINGLETON })
export class OrgCache {
    item: LRUCache<number, OrgCacheItem>
    private cacheLoadLock: Map<number, Promise<OrgCacheItem | undefined>> = new Map();

    constructor(
        @inject('datasources.reader_db') private readerDataSource: ReaderDbDataSource,
    ) {
        this.item = new LRUCache<number, OrgCacheItem>({
            max: 200 // Set maximum size of cache
        });
    }


    /**
     * Retrieves the cached organization data for the given orgId
     * @param orgId The id of the organization to retrieve
     * @returns A promise that resolves to the cached OrgCacheItem for the orgId if found, otherwise undefined
     */
    get(orgId: number): Promise<OrgCacheItem | undefined> {
        return new Promise((resolve, _) => {
            if (!orgId) {
                console.debug(`get: No orgId passed, `, orgId);
                resolve(undefined);
                return;
            }
            const value = this.item.get(orgId);
            if (value) {
                return resolve(value);
            }
            this.fetchFromDB(orgId)
                .then((value: OrgCacheItem | undefined) => {
                    if (!value) {
                        return resolve(undefined);
                    }
                    this.item.set(orgId, value);
                    resolve(value);
                })
        })
    }
    getVirtualWarehouse(orgId: number): Promise<OrgCacheItem | undefined> {
        return new Promise(async (resolve, _) => {
            if (!orgId) {
                console.debug(`getVirtualWarehouse: No orgId passed, `, orgId);
                resolve(undefined);
                return;
            }
            let value = this.item.get(orgId) ?? await this.get(orgId);
            if (value && value?.siteId) {
                return resolve(value);
            }
            if(!value){
                resolve(undefined);
                return;
            }
            for (const val of this.item.values()) {
                if(val?.topMspId === value?.topMspId && val?.orgTypeId === CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID && val?.siteId){
                    resolve(val);
                    return;
                }
            }
            const query = `select ${fields}, venue_id as "venueId", site_id as "siteId", org_id as "vwhOrgId", venue_id as "vwhVenueId", tip_venue_id as "tipVenueId", name as "venueName", vstack from "Organization"
                    join (select org_id as _org_id,venue_id, site_id, tip_venue_id, name,vstack from "Venue" where is_active = true) venue on _org_id = org_id
                where parent_org_id = $1 and org_type_id = ${CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID} and is_active = true`
            this.fetchFromDB(value.topMspId,query)
                .then((value: OrgCacheItem | undefined) => {
                    if (!value) {
                        return resolve(undefined);
                    }
                    this.item.set(value.orgId!, value);
                    resolve(value);
                })
        })
    }

    /**
     * Deletes the cached organization data for the given orgId
     * @param orgId The id of the organization to delete
     */
    del(orgId: number): void {
        if (!orgId) {
            console.debug(`del: No orgId passed, `, orgId);
            return;
        }
        this.item.delete(orgId);
    }
          /**
     * Check if the given childOrgId is under the given parentOrgId in the hierarchy
     * @param parentOrgId The id of the parent organization
     * @param childOrgId The id of the child organization
     * @returns A promise that resolves to REL_CACHE_ORG_CODE.SUCCESS if childOrgId is under the parentOrgId in hierarchy, REL_CACHE_ORG_CODE.FAILED if not, and REL_CACHE_ORG_CODE.NOT_FOUND if the childOrgId is not present in the cache
     */
          exist(parentOrgId: number, childOrgId: number): Promise<REL_CACHE_ORG_CODE> {
            return new Promise((resolve, _) => {
                if (!parentOrgId || !childOrgId) {
                    return resolve(REL_CACHE_ORG_CODE.NOT_FOUND);
                }
                const value = this.item.get(childOrgId);
                if(value){
                    return resolve(value.parentPath.includes(parentOrgId) ? REL_CACHE_ORG_CODE.SUCCESS : REL_CACHE_ORG_CODE.FAILED);
                }
                this.fetchFromDB(childOrgId)
                    .then((_value: OrgCacheItem | undefined) => {
                        if(!_value){
                            return resolve(REL_CACHE_ORG_CODE.NOT_FOUND);
                        }
                        this.item.set(childOrgId, _value);
                        resolve(_value.parentPath.includes(parentOrgId) ? REL_CACHE_ORG_CODE.SUCCESS : REL_CACHE_ORG_CODE.FAILED);
                    })
            })
        }
    /**
     * Fetches the organization data from the database for the given orgId and caches it in memory.
     * @param orgId The id of the organization to fetch
     * @returns A promise that resolves to true if the data is successfully fetched and cached, false otherwise.
     */
    private fetchFromDB(orgId: number, query: string = `select ${fields} from "Organization" where org_id = $1 and is_active = true`): Promise<OrgCacheItem | undefined> {
        // If we already have a pending load, return that promise
        if (this.cacheLoadLock.has(orgId)) {
            return this.cacheLoadLock.get(orgId)!;
        }
        const promise = new Promise<OrgCacheItem | undefined>(async (resolve, _) => {
            try {
                if (!orgId) {
                    console.debug(`storeFromDB: No orgId passed, `, orgId);
                    resolve(undefined);
                    return;
                }
                const res = await this.readerDataSource.execute(query, [orgId]);
                if (res.length) {
                    return resolve(res[0]);
                }
                console.debug(`storeFromDB: No org found for orgId: `, orgId);
                resolve(undefined);
            } catch (e) {
                console.error(`storeFromDB: Error`, e);
                resolve(undefined);
            }
        })
        this.cacheLoadLock.set(orgId, promise);
        promise.finally(() => {
            this.cacheLoadLock.delete(orgId);
        })
        return promise;
    }

}
