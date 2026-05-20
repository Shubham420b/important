import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { CacheBindings } from '../keys';
import { CacheInfo, InfraClientCacheItem } from '../types';
import { TTLCacheService } from './ttl-cache.service';
import { DbDataSource } from '../../../datasources';

@injectable({ tags: { [ContextTags.KEY]: CacheBindings.INFRA_CLIENT_CACHE }, scope: BindingScope.SINGLETON })
export class InfraClientCache {
    cache: TTLCacheService<InfraClientCacheItem[]>
    tag: string;
    isCacheEnabled: boolean;
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
    ) {
        this.tag = 'InfraClientCache';
        this.isCacheEnabled = process.env.CACHE_INFRA_CLIENT_ENABLE === 'true';

        if(this.isCacheEnabled){
            this.cache = new TTLCacheService<InfraClientCacheItem[]>({
                tag: this.tag,
                cronIntervalTime: 30,
            });
            console.log(`${this.tag} is enabled`);
        }else{
            console.log(`${this.tag} is disabled`);
        }
    }
    async get(infraItems: {macAddress: string, venueId: number}[], startDate: string, endDate: string): Promise<InfraClientCacheItem[]> {
        if (!this.isCacheEnabled) {
            return this.fetch(infraItems, startDate, endDate);
        }
        const record: InfraClientCacheItem[] = [];
        const cacheNotAvailableIds: {macAddress: string, venueId: number}[] = [];
        infraItems.forEach(infraItem => {
            const cacheItem = this.cache.get(infraItem.macAddress+'-'+infraItem.venueId+'-'+endDate);
            if (cacheItem) {
                record.push(...cacheItem);
            } else {
                cacheNotAvailableIds.push(infraItem);
            }
        });
        if (cacheNotAvailableIds.length > 0) {
            const data = await this.fetch(cacheNotAvailableIds, startDate, endDate);
            cacheNotAvailableIds.forEach(item => {
                this.cache.set(item.macAddress+'-'+item.venueId+'-'+endDate, data.filter((it: any) => it.device_serial == item.macAddress));
            });
            return record.concat(data);
        }
        return record;
    }
    async fetch(infraItems: {macAddress: string, venueId: number}[], startDate: string, endDate: string): Promise<InfraClientCacheItem[]> {
        if(!infraItems || !infraItems.length){
            return [];
        }
        return this.dataSource.execute(this.getClientGraphForMultipleInfras({infraItems, startDate, endDate}));
    }
    storageInfo(): CacheInfo {
        if(!this.isCacheEnabled){
            return {
                id: '',
                tag: this.tag,
                cache: {cacheSize: 0, timerSize: 0},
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
        if(!this.isCacheEnabled){
            return;
        }
        this.cache.clear();
    }
    
    private getClientGraphForMultipleInfras(params: any) {
        const {infraItems, startDate, endDate} = params;
        const query = `
            with res as(select  bucket_30_m,
                unnest(mac_list) as mac,
               userdevice_count_30_m_infra.device_serial
                from userdevice_count_30_m_infra
                join ( select device_serial,venue_id from (values ${infraItems.map((it: any) => `('${it.macAddress}',${it.venueId})`).join(',')}) as infra(device_serial, venue_id)) infra
                on (userdevice_count_30_m_infra.device_serial = infra.device_serial and userdevice_count_30_m_infra.venue_id = infra.venue_id)
                    where bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
            ),graph_data as(
            select 
            device_serial,
            date_bin('2 hours', bucket_30_m, '${startDate}') as label,
            coalesce(count(distinct mac), 0)::integer as device_count from res where bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
            group by label, device_serial
            order by label, device_serial),
            ideal_series as (
            select
            i.device_serial,
            generate_series(
            '${startDate}'::timestamp,
            '${endDate}'::timestamp,
            interval '2 hours'
            ) as interval
            from (select distinct device_serial from graph_data) as i
            )
            select 
            ideal_series.interval as label,
            ideal_series.device_serial,
            coalesce(graph_data.device_count, 0) as device_count
            from ideal_series
            left join graph_data on graph_data.label = ideal_series.interval and graph_data.device_serial = ideal_series.device_serial
            order by label, device_serial;
            `
          //  console.log(query);
        return query
    }








}