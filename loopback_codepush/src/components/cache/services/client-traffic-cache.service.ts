import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { CacheBindings } from '../keys';
import { CacheInfo, InfraTrafficCacheItem } from '../types';
import { TTLCacheService } from './ttl-cache.service';
import { DbDataSource } from '../../../datasources';

@injectable({ tags: { [ContextTags.KEY]: CacheBindings.CLIENT_TRAFFIC_CACHE }, scope: BindingScope.SINGLETON })
export class ClientTrafficCache {
    cache: TTLCacheService<InfraTrafficCacheItem[]>
    tag: string;
    isCacheEnabled: boolean;
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
    ) {
        this.tag = 'ClientTrafficCache';
        this.isCacheEnabled = process.env.CACHE_CLIENT_TRAFFIC_ENABLE === 'true';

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
    async get(macs: string[], startDate: string, endDate: string): Promise<InfraTrafficCacheItem[]> {
        if (!this.isCacheEnabled) {
            return this.fetch(macs, startDate, endDate);
        }
        const record: InfraTrafficCacheItem[] = [];
        const cacheNotAvailableIds: string[] = [];
        macs.forEach(mac => {
            const cacheItem = this.cache.get(mac+'-'+endDate);
            if (cacheItem) {
                record.push(...cacheItem);
            } else {
                cacheNotAvailableIds.push(mac);
            }
        });
        if (cacheNotAvailableIds.length > 0) {
            const data = await this.fetch(cacheNotAvailableIds, startDate, endDate);
            cacheNotAvailableIds.forEach(mac => {
                this.cache.set(mac+'-'+endDate, data.filter((it: any) => it.mac == mac));
            });
            return record.concat(data);
        }
        return record;
    }
    async fetch(macs: string[], startDate: string, endDate: string): Promise<InfraTrafficCacheItem[]> {
        if(!macs || !macs.length){
            return [];
        }
        return this.dataSource.execute(this.getTrafficGraphForMultipleClients({macs, startDate, endDate}));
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
    private getTrafficGraphForMultipleClients(params: any) {
        const {macs, startDate, endDate} = params;
        const query = `
          with res as (select mac,timestamp as label, tx_bytes, rx_bytes from (
            select
			mac,
            coalesce(avg(avg_delta_tx::numeric*8)/86400::double precision, 0) as rx_bytes,
            coalesce(avg(avg_delta_rx::numeric*8)/86400::double precision, 0) as tx_bytes,
            date_bin('2 hours', bucket_30_m, '${startDate}') as timestamp 
			from "traffic_avg_30_m_ue" 
			where mac in (${macs.map((mac: string) => `'${mac}'`).join(',')}) and  bucket_30_m >= '${startDate}' and bucket_30_m <= '${endDate}' 
			group by timestamp,mac
            ) as graph_data),
			 ideal_series as (
            select
            i.mac,
            generate_series('${startDate}'::timestamp, '${endDate}'::timestamp, INTERVAL '2 hours') as interval
            from (select distinct mac from res) as i
            )
            select ideal_series.mac,coalesce(res.tx_bytes,0) as tx_bytes, coalesce(res.rx_bytes,0) as rx_bytes, interval as label
            FROM ideal_series
            left join res on (res.label = interval and res.mac = ideal_series.mac) 
			order by interval, mac

        `
        return query
    }
    








}