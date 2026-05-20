import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { TmDbDataSource } from '../../../datasources';
import { VenueCacheItem } from '../types';
import { LRUCache } from 'lru-cache'
import { CacheBindings } from '../keys';

const fields: string = `venue_id as "venueId", parent_path as "parentPath", org_id as "orgId"`;
/**
 * Temporary cache for organization data
 */
@injectable({ tags: { [ContextTags.KEY]: CacheBindings.VENUE_CACHE }, scope: BindingScope.SINGLETON })
export class VenueCache {
    item: LRUCache<number, VenueCacheItem>
    private cacheLoadLock: Map<number, Promise<boolean>> = new Map();

    constructor(
        @inject('datasources.tm_db') private dataSource: TmDbDataSource,
    ) {
        this.item = new LRUCache<number, VenueCacheItem>({
            max: 150 // Set maximum size of cache
        });
    }


    /**
     * Retrieves the cached venue data for the given venueId
     * @param venueId The id of the venue to retrieve
     * @returns A promise that resolves to the cached VenueCacheItem for the venueId if found, otherwise undefined
     */
    get(venueId: number): Promise<VenueCacheItem | undefined> {
        return new Promise((resolve, _) => {
            if (!venueId) {
                console.debug(`get: No venueId passed, `, venueId);
                resolve(undefined);
                return;
            }
            const value = this.item.get(venueId);
            if (value) {
                return resolve(value);
            }
            this.fetchFromDB(venueId)
                .then((status: boolean) => {
                    if (!status) {
                        return resolve(undefined);
                    }
                    resolve(this.item.get(venueId));
                })
        })
    }

    /**
     * Deletes the cached venue data for the given venueId
     * @param venueId The id of the venue to delete
     */
    del(venueId: number): void {
        if (!venueId) {
            console.debug(`del: No venueId passed, `, venueId);
            return;
        }
        this.item.delete(venueId);
    }
    /**
     * Fetches the venue data from the database for the given venueId and caches it in memory.
     * @param venueId The id of the venue to fetch
     * @returns A promise that resolves to true if the data is successfully fetched and cached, false otherwise.
     */
    private fetchFromDB(venueId: number): Promise<boolean> {
        // If we already have a pending load, return that promise
        if (this.cacheLoadLock.has(venueId)) {
            return this.cacheLoadLock.get(venueId)!;
        }
        const promise = new Promise<boolean>(async (resolve, _) => {
            try {
                if (!venueId) {
                    console.debug(`storeFromDB: No venueId passed, `, venueId);
                    resolve(false);
                    return;
                }
                const res = await this.dataSource.execute(`select ${fields} from "Venue" where venue_id = $1 and is_active = true`, [venueId]);
                if (res.length) {
                    this.item.set(venueId, res[0]);
                    return resolve(true);
                }
                resolve(false);
            } catch (e) {
                console.error(`storeFromDB: Error`, e);
                resolve(false);
            }
        })
        this.cacheLoadLock.set(venueId, promise);
        promise.finally(() => {
            this.cacheLoadLock.delete(venueId);
        })
        return promise;
    }

}