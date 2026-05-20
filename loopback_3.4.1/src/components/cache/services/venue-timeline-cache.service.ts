import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { DbDataSource } from '../../../datasources';
import { LRUCache } from 'lru-cache';
import { CacheBindings } from '../keys';
import { CacheInfo } from '../types';

export interface VenueTimelineCacheItem {
    labelStart24Hours: string;
    labelStart7Days: string;
    labelStart30Days: string;
}

/**
 * Cache service for venue timeline data
 */
@injectable({ tags: { [ContextTags.KEY]: CacheBindings.VENUE_TIMELINE_CACHE }, scope: BindingScope.SINGLETON })
export class VenueTimelineCache {
    item: LRUCache<string, VenueTimelineCacheItem>;
    private cacheLoadLock: Map<string, Promise<boolean>> = new Map();
    tag: string;
    id: string;

    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
    ) {
        this.item = new LRUCache<string, VenueTimelineCacheItem>({
            max: 1000 // Set maximum size of cache
        });
        this.tag = 'VenueTimelineCache';
        this.id = `${this.tag ?? 'TTLCache'}-${Math.floor(Math.random() * 1000000)}`;
    }

    /**
     * Retrieves the cached timeline data for the given venue
     * @param venueId The venue ID
     * @param startDate The start date string
     * @param endDate The end date string
     * @param timezone_Offset The timezone offset
     * @returns A promise that resolves to the cached VenueTimelineCacheItem if found, otherwise undefined
     */
    get(venueId: number, startDate: string, endDate: string, diffDays: number): Promise<VenueTimelineCacheItem | undefined> {
        return new Promise((resolve, _) => {
            if (!venueId || !startDate || !endDate || diffDays == undefined) {
                resolve(undefined);
                return [];
            }

            let labelField: keyof VenueTimelineCacheItem;
            switch(diffDays) {
                case 0:
                    labelField = 'labelStart24Hours';
                    break;
                case 6:
                    labelField = 'labelStart7Days';
                    break;
                case 29:
                    labelField = 'labelStart30Days';
                    break;
                default:
                    return resolve(undefined);
            }

            const key = `${venueId}`;
            const value = this.item.get(key);

            if (value && value[labelField]) { // Found startLabel in cache
                startDate = new Date(value[labelField]).toISOString().slice(0, 19).replace('T', ' ');
                
                this.fetchFromDB(venueId, startDate, endDate, diffDays)
                    .then((res: any) => {
                        if (!res || !res.length) {
                            return resolve(undefined);
                        }

                        const requestStart = new Date(startDate);

                        // Filter results to only include entries between startDate and endDate
                        const filteredRes = res.filter((res: any) => {
                            return (res.labelend >= requestStart);
                        });

                        if (!filteredRes || !filteredRes.length) {
                            return resolve(undefined);
                        }

                        let closestEntry = filteredRes[0];

                        // Create new cache item or update existing one
                        const existingCache = this.item.get(key) || {
                            labelStart24Hours: '',
                            labelStart7Days: '',
                            labelStart30Days: ''
                        };

                        // Update the appropriate label based on diffDays
                        switch(diffDays) {
                            case 0:
                                existingCache.labelStart24Hours = closestEntry.labelstart;
                                break;
                            case 6:
                                existingCache.labelStart7Days = closestEntry.labelstart;
                                break;
                            case 29:
                                existingCache.labelStart30Days = closestEntry.labelstart;
                                break;
                        }

                        this.item.set(key, existingCache);
                        resolve(filteredRes);
                    });
            } else { // Not found startLabel in cache             
                // Adjust startDate to be 2 months earlier
                const startDateObj = new Date(startDate);
                startDateObj.setMonth(startDateObj.getMonth() - 2);
                let adjustedStartDate = startDateObj.toISOString().slice(0, 19).replace('T', ' ');

                this.fetchFromDB(venueId, adjustedStartDate, endDate, diffDays)
                    .then((res: any) => {
                        if (!res || !res.length) {
                            return resolve(undefined);
                        }
                        const requestStart = new Date(startDate);

                        // Filter results to only include entries between startDate and endDate
                        let filteredRes = res.filter((res: any) => {
                            return (res.labelend >= requestStart);
                        });

                        if (!filteredRes || !filteredRes.length) {
                            return resolve(undefined);
                        }

                        let closestEntry = filteredRes[0];

                        // Create new cache item or update existing one
                        let existingCache = this.item.get(key) || {
                            labelStart24Hours: '',
                            labelStart7Days: '',
                            labelStart30Days: ''
                        };

                        // Update the appropriate label based on diffDays
                        switch(diffDays) {
                            case 0:
                                existingCache.labelStart24Hours = closestEntry.labelstart;
                                break;
                            case 6:
                                existingCache.labelStart7Days = closestEntry.labelstart;
                                break;
                            case 29:
                                existingCache.labelStart30Days = closestEntry.labelstart;
                                break;
                        }

                        this.item.set(key, existingCache);
                        resolve(filteredRes);
                    });
            }
        });
    }

    /**
     * Fetches the timeline data from the database for the given venue
     * @param venueId The venue ID
     * @param startDate The start date string
     * @param endDate The end date string
     * @param diffDays The number of days to look back
     * @returns A promise that resolves to true if the data is successfully fetched and cached, false otherwise
     */
    private async fetchFromDB(venueId: number, startDate: string, endDate: string, diffDays: number): Promise<any> {
        const key = `${venueId}-${diffDays}`;
        if (this.cacheLoadLock.has(key)) {
            return this.cacheLoadLock.get(key)!;
        }
        const promise = new Promise<any>(async (resolve, _) => {
        try {
            if (!venueId || !startDate || !endDate) {
                resolve([]);
                return;
            }

            const query = `
            with basedata as (select labelStart, max(labelEnd) as labelEnd from (select * from (select device_status, timestamp as labelStart, lead(timestamp, 1, '${endDate}') over(partition by device_serial order by timestamp) as labelEnd from infra_connection_history where venue_id = ${venueId} and timestamp >= '${startDate}' and timestamp <= '${endDate}') as d where d.device_status = 'connected') as innerdata group by labelStart)
            select min(labelStart) as labelStart, max(labelEnd) as labelEnd from (select labelStart, labelEnd, gap, sum(gap) over(ROWS UNBOUNDED  PRECEDING)  as subpart from(select labelStart, labelEnd, case when (labelStart > max(labelEnd) OVER w) then row_number() OVER w else 0 end  AS gap from (select min(labelStart) as labelStart, labelEnd from basedata group by labelEnd order by labelStart asc) subquery1 WINDOW w AS (ORDER BY labelStart, labelEnd DESC ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)) subquery2) subquery3 group by subpart order by labelStart asc
            `

            const res = await this.dataSource.execute(query);
            resolve(res);
        } catch (e) {
            resolve([]);
        }   
        })
        this.cacheLoadLock.set(key, promise);
        promise.finally(() => {
            this.cacheLoadLock.delete(key);
        })
        return promise;
    }

    storageInfo(): CacheInfo {
        return {
            id: this.id,
            tag: this.tag,
            cache: Array.from(this.item.entries()),
            isCacheEnabled: true
        }
    }

    clear(): void {
        this.item.clear();
    }
} 