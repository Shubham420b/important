import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { CacheBindings } from '../keys';
import { DbDataSource, ReaderDbDataSource } from '../../../datasources';
import { OrgCacheItem } from '../types';
import { LRUCache } from 'lru-cache'
import { REL_CACHE_ORG_CODE } from '../enum';

const fields: string = `parent_path as "parentPath", org_type_id as "orgTypeId", top_msp_id as "topMspId", msp_id as "mspId", org_id as "orgId", tip_entity_id as "tipEntityId", capabilities->'vwh' as vwh`;
/**
 * Temporary cache for organization data
 */
@injectable({ tags: { [ContextTags.KEY]: CacheBindings.ORG_CACHE }, scope: BindingScope.SINGLETON })
export class OrgCache {  
    item: LRUCache<number, OrgCacheItem>
    constructor(
        @inject('datasources.reader_db') private readerDataSource: ReaderDbDataSource,
    ) {
        this.item = new LRUCache<number, OrgCacheItem>({
            max: 200 // Set maximum size of cache
        });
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
                .then((status: boolean) => {
                    if(!status){
                        return resolve(REL_CACHE_ORG_CODE.NOT_FOUND);
                    }
                    resolve((this.item.get(childOrgId)?.parentPath || []).includes(parentOrgId) ? REL_CACHE_ORG_CODE.SUCCESS : REL_CACHE_ORG_CODE.FAILED);
                })
        })
        
    }
    /**
     * Retrieves the cached organization data for the given orgId
     * @param orgId The id of the organization to retrieve
     * @returns A promise that resolves to the cached OrgCacheItem for the orgId if found, otherwise undefined
     */
    get(orgId: number): Promise<OrgCacheItem | undefined> {
        return new Promise((resolve, _) => {
            if(!orgId){
                console.debug(`get: No orgId passed, `, orgId);
                resolve(undefined);
                return;
            }
            const value = this.item.get(orgId);
            if(value){
                return resolve(value);
            }
            this.fetchFromDB(orgId)
            .then((status: boolean) => {
                if(!status){
                    return resolve(undefined);
                }
                resolve(this.item.get(orgId));
            })
        })
    }
    /**
     * Retrieves the cached organization data for the given orgId and returns an array of all parent organization ids including the orgId
     * @param orgId The id of the organization to retrieve
     * @returns A promise that resolves to an array of parent organization ids including the orgId if found, otherwise an empty array
     */
    getParentwithSelf(orgId: number): Promise<number[]>{
        return new Promise(async(resolve, _) => {
            if(!orgId){
                console.debug(`getParentwithSelf: No orgId passed, `, orgId);
                resolve([]);
                return;
            }
            const org = await this.get(orgId);
            if(org){
                return resolve([orgId, ...org.parentPath]);
            }
            resolve([])
        })
    }
    /**
     * Deletes the cached organization data for the given orgId
     * @param orgId The id of the organization to delete
     */
    del(orgId: number): void{
        if(!orgId){
            console.debug(`del: No orgId passed, `, orgId);
            return;
        }
        this.item.delete(orgId);
    }
    /**
     * Fetches the organization data from the database for the given orgId and caches it in memory.
     * @param orgId The id of the organization to fetch
     * @returns A promise that resolves to true if the data is successfully fetched and cached, false otherwise.
     */
    private fetchFromDB(orgId: number):Promise<boolean>{
        return new Promise(async(resolve, _) => {
            try{
                if(!orgId){
                    console.debug(`storeFromDB: No orgId passed, `, orgId);
                    resolve(false);
                    return;
                }
                const res = await this.readerDataSource.execute(`select ${fields} from "Organization" where org_id = $1 and is_active = true`,[orgId]);
                if(res.length){
                    this.item.set(orgId, res[0]);
                    return resolve(true);
                }
                resolve(false);
            }catch(e){
                console.error(`storeFromDB: Error`, e);
                resolve(false);
            }
        })
      
    }
  
}