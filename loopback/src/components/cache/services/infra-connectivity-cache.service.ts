import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { CacheBindings } from '../keys';
import { CacheInfo, InfraConnectivityCacheItem } from '../types';
import { TTLCacheService } from './ttl-cache.service';
import { DbDataSource } from '../../../datasources';

@injectable({ tags: { [ContextTags.KEY]: CacheBindings.INFRA_CONNECTIVITY_CACHE }, scope: BindingScope.SINGLETON })
export class InfraConnectivityCache {
    cache: TTLCacheService<InfraConnectivityCacheItem[]>
    tag: string;
    isCacheEnabled: boolean;
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
    ) {
        this.tag = 'InfraConnectivityCache';
        this.isCacheEnabled = process.env.CACHE_INFRA_CONNECTIVITY_ENABLE === 'true';

        if(this.isCacheEnabled){
            this.cache = new TTLCacheService<InfraConnectivityCacheItem[]>({
                tag: this.tag,
                cronIntervalTime: 30,
            });
            console.log(`${this.tag} is enabled`);
        }else{
            console.log(`${this.tag} is disabled`);
        }
    }
    async get(infraItems: {macAddress: string, venueId: number}[], startDate: string, endDate: string, timezoneOffset: string): Promise<InfraConnectivityCacheItem[]> {
        if (!this.isCacheEnabled) {
            return this.fetch(infraItems, startDate, endDate, timezoneOffset);
        }
        const record: InfraConnectivityCacheItem[] = [];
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
            const data = await this.fetch(cacheNotAvailableIds, startDate, endDate, timezoneOffset);
            cacheNotAvailableIds.forEach(item => {
                this.cache.set(item.macAddress+'-'+item.venueId+'-'+endDate, data.filter((it: any) => it.mac_address == item.macAddress));
            });
            return record.concat(data);
        }
        return record;
    }
    async fetch(infraItems: {macAddress: string, venueId: number}[], startDate: string, endDate: string, timezoneOffset: string): Promise<InfraConnectivityCacheItem[]> {
        if(!infraItems || !infraItems.length){
            return [];
        }
        const result = await this.dataSource.execute(this.getCloudConnectivityForMultipleInfras({infraItems, startDate, endDate}));
        return Util.adjustTimeWithOffset(result, Number(timezoneOffset))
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
    private getCloudConnectivityForMultipleInfras(params: any) {
        const {infraItems, startDate, endDate} = params;
        const query = `
         with res as (
            select 
            infra.mac_address,
            sum(total_time) as "totalTime",
            sum(connected_time) as "connectedTime",
            date_bin('1 day', bucket_1_day, '${startDate}') as label 
            from  infra_connection_time_1_day connection
            join ( select mac_address,venue_id from (values ${infraItems.map((it: any) => `('${it.macAddress}',${it.venueId})`).join(',')}) as infra(mac_address, venue_id)) infra
            on (infra.mac_address = connection.device_serial and infra.venue_id = connection.venue_id)
            where  
                bucket_1_day >= '${startDate}' and 
                bucket_1_day < '${endDate}'
                group by label, infra.mac_address),
            ideal_series as (
            select
            o.mac_address,
            generate_series(
            '${startDate}'::timestamp,
            '${endDate}'::timestamp - interval '1 day',
            interval '1 day'
            ) as interval
            from (select distinct mac_address from res) as o
            )
            select 
            ideal_series.interval as label,
            ideal_series.mac_address,
            coalesce(res."connectedTime", 0)::double precision as "connectedTime",
            coalesce(round((res."connectedTime"::numeric/res."totalTime"::numeric)*100, 0),0)::double precision as "percentageConnected"
            from ideal_series
            left join res on res.label = ideal_series.interval and res.mac_address = ideal_series.mac_address
            order by label, mac_address;
        `;
        //console.log(query)
        return query
    }
    








}