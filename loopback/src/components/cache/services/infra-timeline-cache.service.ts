import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { DbDataSource } from '../../../datasources';
import { LRUCache } from 'lru-cache';
import { CacheBindings } from '../keys';
import { CacheInfo } from '../types';

export interface InfraTimelineCacheItem {
    labelStart24Hours: string;
    labelStart7Days: string;
    labelStart30Days: string;
}

/**
 * Cache service for infrastructure timeline data
 */
@injectable({ tags: { [ContextTags.KEY]: CacheBindings.INFRA_TIMELINE_CACHE }, scope: BindingScope.SINGLETON })
export class InfraTimelineCache {
    item: LRUCache<string, InfraTimelineCacheItem>;
    private cacheLoadLock: Map<string, Promise<boolean>> = new Map();
    tag: string;
    id: string;

    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
    ) {
        this.item = new LRUCache<string, InfraTimelineCacheItem>({
            max: 1000 // Set maximum size of cache
        });
        this.tag = 'InfraTimelineCache';
        this.id = `${this.tag ?? 'TTLCache'}-${Math.floor(Math.random() * 1000000)}`;
    }

    /**
     * Retrieves the cached timeline data for the given device and venue
     * @param deviceSerial The device serial number
     * @param venueId The venue ID
     * @param startDate The start date string
     * @param endDate The end date string
     * @param diffDays The number of days to look back
     * @returns A promise that resolves to the cached InfraTimelineCacheItem if found, otherwise undefined
     */
    get(deviceSerial: string, venueId: number, startDate: string, endDate: string, diffDays: number): Promise<InfraTimelineCacheItem | undefined> {
        return new Promise((resolve, _) => {
            if (!deviceSerial || !venueId || !startDate || !endDate || diffDays == undefined) {
                resolve(undefined);
                return;
            }

            let labelField: keyof InfraTimelineCacheItem;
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

            const key = `${deviceSerial}-${venueId}`;
            const value = this.item.get(key);
            

            if (value && value[labelField]) { // Found startLabel in cache
                startDate = new Date(value[labelField]).toISOString().slice(0, 19).replace('T', ' ');
                
                this.fetchFromDB(deviceSerial, venueId, startDate, endDate, diffDays)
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

                        // Find the object where labelstart is just smaller than startDate or (greater than startDate and smaller than endDate)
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

                this.fetchFromDB(deviceSerial, venueId, adjustedStartDate, endDate, diffDays)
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
     * Fetches the timeline data from the database for the given device and venue
     * @param deviceSerial The device serial number
     * @param venueId The venue ID
     * @param startDate The start date string
     * @param endDate The end date string
     * @returns A promise that resolves to true if the data is successfully fetched and cached, false otherwise
     */
    private async fetchFromDB(deviceSerial: string, venueId: number, startDate: string, endDate: string, diffDays: number): Promise<any> {
        const key = `${deviceSerial}-${venueId}-${diffDays}`;
        if (this.cacheLoadLock.has(key)) {
            return this.cacheLoadLock.get(key)!;
        }
        const promise = new Promise<any>(async (resolve, _) => {
        try {
            if (!deviceSerial || !venueId || !startDate || !endDate) {
                resolve([]);
                return;
            }

            const query = `
            WITH
                BASEDATA AS (
                    SELECT
                        LABELSTART,
                        MAX(LABELEND) AS LABELEND
                    FROM
                        (
                            SELECT
                                *
                            FROM
                                (
                                    SELECT
                                        DEVICE_STATUS,
                                        TIMESTAMP AS LABELSTART,
                                        LEAD(TIMESTAMP, 1, '${endDate}') OVER (
                                            PARTITION BY
                                                DEVICE_SERIAL
                                            ORDER BY
                                                TIMESTAMP
                                        ) AS LABELEND
                                    FROM
                                        INFRA_CONNECTION_HISTORY
                                    WHERE
                                        DEVICE_SERIAL = '${deviceSerial}'
                                        AND VENUE_ID = ${venueId}
                                        AND TIMESTAMP >= '${startDate}'
                                        AND TIMESTAMP <= '${endDate}'
                                ) AS D
                            WHERE
                                D.DEVICE_STATUS = 'connected'
                        ) AS INNERDATA
                    GROUP BY
                        LABELSTART
                )
            SELECT
                MIN(LABELSTART) AS LABELSTART,
                MAX(LABELEND) AS LABELEND
            FROM
                (
                    SELECT
                        LABELSTART,
                        LABELEND,
                        GAP,
                        SUM(GAP) OVER (ROWS UNBOUNDED PRECEDING) AS SUBPART
                    FROM
                        (
                            SELECT
                                LABELSTART,
                                LABELEND,
                                CASE
                                    WHEN (LABELSTART > MAX(LABELEND) OVER W) THEN ROW_NUMBER() OVER W
                                    ELSE 0
                                END AS GAP
                            FROM
                                (
                                    SELECT
                                        MIN(LABELSTART) AS LABELSTART,
                                        LABELEND
                                    FROM
                                        BASEDATA
                                    GROUP BY
                                        LABELEND
                                    ORDER BY
                                        LABELSTART ASC
                                ) SUBQUERY1
                            WINDOW
                                W AS (
                                    ORDER BY
                                        LABELSTART,
                                        LABELEND DESC ROWS BETWEEN UNBOUNDED PRECEDING
                                        AND 1 PRECEDING
                                )
                        ) SUBQUERY2
                ) SUBQUERY3
            GROUP BY
                SUBPART
            ORDER BY
                LABELSTART ASC
            `;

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
