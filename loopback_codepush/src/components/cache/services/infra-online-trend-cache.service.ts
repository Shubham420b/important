import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { DbDataSource } from '../../../datasources';
import { CacheBindings } from '../keys';
import { BaseLogger } from '../../../logging/base-logger';
import { CacheInfo, InfraOnlineTrendCacheItem } from '../types';
import { TTLCacheService } from './ttl-cache.service';

/**
 * Cache service for infrastructure inventory data
 */
@injectable({ tags: { [ContextTags.KEY]: CacheBindings.INFRA_ONLINE_TREND_CACHE }, scope: BindingScope.SINGLETON })
export class InfraOnlineTrendCache extends BaseLogger {
    private cacheLoadLock: Map<string, Promise<boolean>> = new Map();
    cache: TTLCacheService<InfraOnlineTrendCacheItem[]>
    tag: string;
    isCacheEnabled: boolean;
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
    ) {
        super({ method: 'get', identifier: 'InfraOnlineTrendCache' })
        this.tag = 'InfraOnlineTrendCache';
        this.isCacheEnabled = process.env.CACHE_INFRA_ONLINE_TREND_ENABLE === 'true';

        if (this.isCacheEnabled) {
            this.cache = new TTLCacheService<InfraOnlineTrendCacheItem[]>({
                tag: this.tag,
                cronIntervalTime: 30,
            });
            console.log(`${this.tag} is enabled`);
        } else {
            console.log(`${this.tag} is disabled`);
        }
    }
    async get(orgId: number, diffDays: number, children: boolean, startDate: string, endDate: string): Promise<any> {
        if (!this.isCacheEnabled) {
            return this.fetch(orgId, diffDays, children, startDate, endDate);
        }

        const key = `${orgId}-${children}-${startDate}-${endDate}`;

        const cacheItem = this.cache.get(key);
        if (cacheItem) {
            return cacheItem as any;
        } else {
            const data = await this.fetch(orgId, diffDays, children, startDate, endDate);
            this.cache.set(key, data);
            return data;
        }
    }
    fetch(orgId: number, diffDays: number, children: boolean, startDate: string, endDate: string): Promise<any> {

        const key = `${orgId}-${children}-${startDate}-${endDate}`;
        if (this.cacheLoadLock.has(key)) {
            this.debug(`Found existing promise for ${key}, returning cached promise`)
            return this.cacheLoadLock.get(key)!;
        }
        const promise = new Promise<any>(async (resolve, _) => {
            try {
                let query = ''
                if (!orgId) {
                    resolve([]);
                    return;
                }


                if (diffDays == 0) {
                    if (children)
                        query = `
                        with org_list as (
                        select unnest(children) as org_id from public."Organization" where org_id = ${orgId} and is_active = true
                        union
                        select ${orgId} as org_id
                        ),
                        res as (select timestamp as label, infra_count from (
                         select coalesce(sum(infra_count),0)::INT as infra_count, 
                         date_bin('30 minutes', bucket_30_m, '${startDate}') as timestamp from infra_count_30_m_org where org_id in (
                         select org_id from org_list
                         ) and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'  group by timestamp
                        ) as graph_data)
                        select coalesce(res.infra_count,0) as infra_count, interval as label 
                        FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '30 minutes') as interval 
                        left join res on (res.label = interval) order by interval;
                        `
                    else
                        query = `
                        with res as ( select timestamp as label, infra_count from (
                        select coalesce(sum(infra_count),0)::INT as infra_count, 
                        date_bin('30 minutes', bucket_30_m, '${startDate}') as timestamp from infra_count_30_m_org where org_id = '${orgId}' and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'  group by timestamp
                        ) as graph_data)
                        select coalesce(res.infra_count,0) as infra_count, interval as label 
                        FROM generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '30 minutes') as interval 
                        left join res on (res.label = interval) order by interval
                        `
                } else {
                    if (children)
                        query = `
                        with org_list as (
                        select unnest(children) as org_id from public."Organization" where org_id = ${orgId} and is_active = true
                        union
                        select ${orgId} as org_id
                        ),
                        device_list as(select  bucket_30_m,
                            unnest(infra_list) as device_serial
                            from infra_count_30_m_org  where org_id in (
                                select org_id from org_list
                            ) and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
                        ),
                        res as(
                        select date_bin('1 day',bucket_30_m, '${startDate}') as label,
                                          count(distinct device_serial)::integer as infra_count from device_list
                                                  group by label
                        ),
                        ideal_series as (
                             SELECT * from generate_series(
                                '${startDate}',
                                '${endDate}', INTERVAL '1 day'
                              )
                        )
                        select generate_series as label, coalesce(infra_count, 0) as infra_count from ideal_series ids
                        left join res vs
                        on(vs.label = ids.generate_series)
                        order by ids.generate_series asc
                        `
                    else
                        query = `
                        with 
                        device_list as(select  bucket_30_m,
                            unnest(infra_list) as device_serial
                            from infra_count_30_m_org  where org_id = ${orgId} and bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
                        ),
                        res as(
                            select date_bin('1 day',bucket_30_m, '${startDate}') as label,
                                count(distinct device_serial)::integer as infra_count from device_list
                                group by label
                        ),
                        ideal_series as (
                            SELECT * from generate_series(
                                '${startDate}',
                                '${endDate}', INTERVAL '1 day'
                            )
                        )
                        select generate_series as label, coalesce(infra_count, 0) as infra_count from ideal_series ids
                        left join res vs
                        on(vs.label = ids.generate_series)
                        order by ids.generate_series asc
                        `
                }

                const graphDataInfraResponse = await this.dataSource.execute(query)
                resolve(diffDays == 0 ? Util.add30minutesToLabel(graphDataInfraResponse) : graphDataInfraResponse);
            } catch (e) {
                this.error(`${key} Error:`, e)
                resolve([]);
            }
        });

        this.cacheLoadLock.set(key, promise);
        promise.finally(() => {
            this.cacheLoadLock.delete(key);
        });
        return promise;
    }
    storageInfo(): CacheInfo {
        if (!this.isCacheEnabled) {
            return {
                id: '',
                tag: this.tag,
                cache: { cacheSize: 0, timerSize: 0 },
                isCacheEnabled: this.isCacheEnabled
            }
        }
        return {
            id: this.cache.id,
            tag: this.tag,
            cache: this.cache.size(),
            isCacheEnabled: this.isCacheEnabled
        }
    }
    clear(): void {
        if (!this.isCacheEnabled) {
            return;
        }
        this.cache.clear();
    }
} 