import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { CacheBindings } from '../keys';
import { CacheInfo, InfraTrafficCacheItem } from '../types';
import { TTLCacheService } from './ttl-cache.service';
import { DbDataSource } from '../../../datasources';

@injectable({ tags: { [ContextTags.KEY]: CacheBindings.INFRA_TRAFFIC_CACHE }, scope: BindingScope.SINGLETON })
export class InfraTrafficCache {
    cache: TTLCacheService<InfraTrafficCacheItem[]>
    tag: string;
    isCacheEnabled: boolean;
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
    ) {
        this.tag = 'InfraTrafficCache';
        this.isCacheEnabled = process.env.CACHE_INFRA_TRAFFIC_ENABLE === 'true';

        if(this.isCacheEnabled){
            this.cache = new TTLCacheService<InfraTrafficCacheItem[]>({
                tag: this.tag,
                cronIntervalTime: 30,
            });
            console.log(`${this.tag} is enabled`);
        }else{
            console.log(`${this.tag} is disabled`);
        }
    }
    async get(infraItems: {macAddress: string, venueId: number}[], startDate: string, endDate: string): Promise<InfraTrafficCacheItem[]> {
        if (!this.isCacheEnabled) {
            return this.fetch(infraItems, startDate, endDate);
        }
        const record: InfraTrafficCacheItem[] = [];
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
    async fetch(infraItems: {macAddress: string, venueId: number}[], startDate: string, endDate: string): Promise<InfraTrafficCacheItem[]> {
        if(!infraItems || !infraItems.length){
            return [];
        }
        return this.dataSource.execute(this.getTrafficGraphForMultipleInfras({infraItems, startDate, endDate}));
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
    private getTrafficGraphForMultipleInfras(params: any) {
        const {infraItems, startDate, endDate} = params;
        const query = `
        with res as (select
			traffic_avg_30_m_infra.device_serial,
			coalesce(avg(avg_tx_bytes::numeric*8)/86400::double precision, 0) as rx_bytes,
            coalesce(avg(avg_rx_bytes::numeric*8)/86400::double precision, 0) as tx_bytes,
			date_bin('2 hours', bucket_30_m, '${startDate}') as label
			from traffic_avg_30_m_infra
			join ( select device_serial,venue_id from (values ${infraItems.map((it: any) => `('${it.macAddress}',${it.venueId})`).join(',')}) as infra(device_serial, venue_id)) infra
			on (traffic_avg_30_m_infra.device_serial = infra.device_serial and traffic_avg_30_m_infra.venue_id = infra.venue_id)
			where
			bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}'
			and traffic_type is not null
			group by label, traffic_avg_30_m_infra.device_serial
            order by label, traffic_avg_30_m_infra.device_serial ),
            ideal_series as (
            select
            i.device_serial,
            generate_series(
            '${startDate}'::timestamp,
            '${endDate}'::timestamp,
            interval '2 hours'
            ) as interval
            from (select distinct device_serial from res) as i
            )
            select
            ideal_series.interval as label,
            ideal_series.device_serial,
            coalesce(res.tx_bytes, 0) as tx_bytes,
            coalesce(res.rx_bytes, 0) as rx_bytes
            from ideal_series
            left join res on res.label = ideal_series.interval and res.device_serial = ideal_series.device_serial
            order by label, device_serial;

        `
     //   console.log(query)
        return query
    }
    








}