import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { CacheBindings } from '../keys';
import { CacheInfo, InfraFirmwareCacheItem } from '../types';
import { TTLCacheService } from './ttl-cache.service';
import { APIClientBindings } from '../../../components';
import { APIClient } from '../../../components/api-client';

@injectable({ tags: { [ContextTags.KEY]: CacheBindings.INFRA_FIRMWARE_CACHE }, scope: BindingScope.SINGLETON })
export class InfraFirmwareCache {
    cache: TTLCacheService<InfraFirmwareCacheItem>
    tag: string;
    isCacheEnabled: boolean;
    constructor(
        @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
    ) {
        this.tag = 'InfraFirmwareCache';
        this.isCacheEnabled = process.env.CACHE_INFRA_FIRMWARE_ENABLE === 'true';

        if(this.isCacheEnabled){
            this.cache = new TTLCacheService<InfraFirmwareCacheItem>({
                tag: this.tag,
                defaultTTL: 5 * 60 * 1000
            });
            console.log(`${this.tag} is enabled`);
        }else{
            console.log(`${this.tag} is disabled`);
        }
    }
    async get(infraIds: number[]): Promise<Record<number, InfraFirmwareCacheItem>> {
        if (!this.isCacheEnabled) {
            return this.fetch(infraIds);
        }
        const record: Record<number, InfraFirmwareCacheItem> = {};
        const cacheNotAvailableIds: number[] = [];
        infraIds.forEach(infraId => {
            const cacheItem = this.cache.get(infraId);
            if (cacheItem) {
                record[infraId] = cacheItem;
            } else {
                cacheNotAvailableIds.push(infraId);
            }
        });
        if (cacheNotAvailableIds.length > 0) {
            let data = await this.fetch(cacheNotAvailableIds);
            this.cache.assign(data);
            return Object.assign(record, data);
        }
        return record;
    }
    async fetch(infraIds: number[]): Promise<Record<number, InfraFirmwareCacheItem>> {
        const record: Record<number, InfraFirmwareCacheItem> = {};
        if(!infraIds || !infraIds.length){
            return record;
        }
        const url:string = `${process.env.FIRMWARE_URL}/firmware/upgrade/version/list`;
        let firmwareRes = await this.apiClient.interMicroServiceCallWithSingleFlight({ method: 'POST', url: url, data: {infraIds: infraIds} })
        if (firmwareRes && firmwareRes?.data) {
            const data = (firmwareRes?.data || []) as InfraFirmwareCacheItem[];
            infraIds.forEach(infraId => {
                const cacheItem = data.find((item: any) => item.infraItemId == infraId) || {};
                record[infraId] = cacheItem as InfraFirmwareCacheItem;
            });
        }else if(firmwareRes.error){
            console.log(`${this.tag} url:${url} Error:`,firmwareRes.error)   
        }
        return record;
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
    








}