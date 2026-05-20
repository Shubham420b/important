import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { CacheBindings } from '../keys';
import { ReaderDbDataSource } from '../../../datasources';
import { LRUCache } from 'lru-cache';
import { VenueCacheItem } from '../types';

/**
 * Temporary cache for venue data
 */
@injectable({ tags: { [ContextTags.KEY]: CacheBindings.VENUE_CACHE }, scope: BindingScope.SINGLETON })
export class VenueCache {
    item: LRUCache<number, VenueCacheItem>;

    constructor(
        @inject('datasources.reader_db') private readerDataSource: ReaderDbDataSource,
    ) {
        this.item = new LRUCache<number, VenueCacheItem>({
            max: 200 // Set maximum size of cache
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
        });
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
     * Fetches venue data from database and caches it
     * @param venueId The id of the venue to fetch
     * @returns A promise that resolves to true if data was successfully fetched and cached, otherwise false
     */
    private fetchFromDB(venueId: number): Promise<boolean> {
        return new Promise(async (resolve, _) => {
            try {
                if (!venueId) {
                    console.debug(`fetchFromDB: No venueId passed, `, venueId);
                    resolve(false);
                    return;
                }
                const venue = await this.readerDataSource.execute(
                    `SELECT venue_id as "venueId",
                            site_id as "siteId"
                     FROM "Venue" WHERE venue_id = $1 AND is_active = true`,
                    [venueId]
                );

                if (venue && venue.length > 0) {
                    this.item.set(venueId, venue[0]);
                    resolve(true);
                    return;
                }
                resolve(false);
            } catch (error) {
                console.error(`fetchFromDB: Error fetching venue data for venueId ${venueId}:`, error);
                resolve(false);
            }
        });
    }

    /**
     * Clears the entire venue cache
     */
    clear(): void {
        this.item.clear();
    }
}
