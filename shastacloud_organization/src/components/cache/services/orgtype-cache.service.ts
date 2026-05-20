import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { CacheBindings } from '../keys';
import { ReaderDbDataSource } from '../../../datasources';
import { OrganizationType } from '../../../models';
import { util } from '../../util/decorators';
import { UtilBindings } from '../../util/keys';
import { RetryUtil } from '../../util/sevices';
const fields: string = `org_type_id as "orgTypeId", org_type as "orgType"`;

/**
 * Temporary cache for organization type data
 */
@injectable({ tags: { [ContextTags.KEY]: CacheBindings.ORG_TYPE_CACHE }, scope: BindingScope.SINGLETON })
export class OrgTypeCache {  
    item: OrganizationType[];
    private isCacheInitialized: boolean = false;
    private cacheLoadLock: Promise<boolean> | null = null;

    constructor(
        @inject(UtilBindings.RETRY_UTIL) private retryUtil: RetryUtil,
        @inject('datasources.reader_db') private readerDataSource: ReaderDbDataSource,
    ) {
        this.item = []
    }

    /**
     * Retrieves an organization type from the cache by its ID.
     * If the cache is not loaded, it will fetch the data from the database.
     * 
     * @param {number} orgTypeId - The ID of the organization type to retrieve.
     * @returns {Promise<OrganizationType | void>} A promise that resolves to the organization type object if found, or undefined otherwise.
     */
    @util.LoadDataIfNotPresent
    async getOrgType(orgTypeId: number): Promise<OrganizationType | void> {
        if (!orgTypeId) {
            return
        }
        return this.item.find((orgtype: OrganizationType) => orgtype.orgTypeId == orgTypeId)
    }

    /**
     * Retrieves all organization types from the cache.
     * If the filter parameter is given, it will filter out the organization type with the given ID.
     * 
     * @param {number} [filter=0] - The ID of the organization type to filter out.
     * @returns {Promise<OrganizationType[]>} A promise that resolves to an array of OrganizationType objects.
     */
    @util.LoadDataIfNotPresent
    async getOrgTypeAll(filter: number = 0): Promise<OrganizationType[]> {
        if(filter){
            return this.item.filter((it: OrganizationType) => it.orgTypeId != filter)
        }
        return this.item
    }
    /**
     * Fetches all organization types from the database and caches them in memory.
     * Ensures only one database load happens at a time.
     * @returns A promise that resolves to true if the data is successfully fetched and cached, false otherwise.
     */
    private async initializeCache(): Promise<boolean> {
        // If we already have a pending load, return that promise
        if (this.cacheLoadLock) {
            return this.cacheLoadLock;
        }

        // Create a new promise for this load
        this.cacheLoadLock = new Promise(async (resolve, reject) => {
            try {
                const res = await this.retryUtil.retry(
                    () => this.readerDataSource.execute(`select ${fields} from "OrganizationType"`), 
                    { invokeErrorMode: 'throw', tag: 'OrgTypeCache', maxRetry: 3, waitingPeriodMS: [2000, 4000, 6000]  });

                if (res.length) {
                    console.log(`initializeCache: ${res.length} organization types fetched`);
                    this.item = res;
                    this.isCacheInitialized = true;
                    resolve(true);
                } else {
                    resolve(false);
                }
            } catch (e) {
                console.error(`initializeCache: Error`, e);
                reject(e);
            } finally {
                // Clear the promise after completion
                this.cacheLoadLock = null;
            }
        });

        return this.cacheLoadLock;
    }
  
}