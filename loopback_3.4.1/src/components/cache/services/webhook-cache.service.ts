import { BindingScope, ContextTags, inject, injectable } from '@loopback/core';
import { DbDataSource } from '../../../datasources';
import { WebhookCacheItem } from '../types';
import { CacheBindings } from '../keys';
import { TTLCacheService } from './ttl-cache.service';

const fields: string = `webhook_id as "webhookId", enabled, request_type as "requestType", url, headers, rate_limit as "rateLimit", webhooks.org_id as "mspOrgId", port_events as "portEvents"`;
/**
 * Temporary cache for webhook data
 */
@injectable({ tags: { [ContextTags.KEY]: CacheBindings.WEBHOOK_CACHE }, scope: BindingScope.SINGLETON })
export class WebhookCache {
    private cacheLoadLock: Map<number, Promise<WebhookCacheItem | null>> = new Map();
    cache: TTLCacheService<WebhookCacheItem>
    tag: string;
    isCacheEnabled: boolean;
    constructor(
        @inject('datasources.db') private dataSource: DbDataSource,
    ) {
        this.tag = 'WebhookCache';
        this.isCacheEnabled = process.env.CACHE_WEBHOOK_ENABLE === 'true';

        if (this.isCacheEnabled) {
            this.cache = new TTLCacheService<WebhookCacheItem>({
                tag: this.tag,
                defaultTTL: 1 * 60 * 1000,
                cronIntervalTime: 1 * 60 * 1000
            });
            console.log(`${this.tag} is enabled`);
        } else {
            console.log(`${this.tag} is disabled`);
        }
    }


    /**
     * Retrieves the cached webhook data for the given orgId
     * @param orgId The id of the organization to retrieve
     * @returns A promise that resolves to the cached WebhookCacheItem for the orgId if found, otherwise undefined
     */
    get(orgId: number): Promise<WebhookCacheItem | undefined | null> {
        if(!this.isCacheEnabled){
            return this.fetchFromDB(orgId);
        }
        return new Promise(async (resolve, _) => {
            if (!orgId) {
                console.debug(`get: No orgId passed, `, orgId);
                resolve(undefined);
                return;
            }
            const value = this.cache.get(orgId);
            if (value) {
                return resolve(value);
            }
            resolve(this.fetchFromDB(orgId));
        })
    }

    /**
     * Deletes the cached webhook data for the given orgId
     * @param orgId The id of the organization to delete
     */
    del(orgId: number): void {
        if (!orgId) {
            console.debug(`del: No orgId passed, `, orgId);
            return;
        }
        this.cache.delete(orgId);
    }

    async getAllWebhooks() {
        return await this.dataSource.execute(`select org_id from webhooks where enabled = true limit 50`);
    }
    /**
     * Fetches the webhook data from the database for the given mspOrgId and caches it in memory.
     * @param mspOrgId The id of the organization to fetch
     * @returns A promise that resolves to true if the data is successfully fetched and cached, false otherwise.
     */
    private fetchFromDB(mspOrgId: number): Promise<WebhookCacheItem | null> {
        // If we already have a pending load, return that promise
        if (this.cacheLoadLock.has(mspOrgId)) {
            return this.cacheLoadLock.get(mspOrgId)!;
        }
        const promise = new Promise<WebhookCacheItem | null>(async (resolve, _) => {
            try {
                if (!mspOrgId) {
                    console.debug(`storeFromDB: No mspOrgId passed, `, mspOrgId);
                    resolve(null);
                    return;
                }

                const res = await this.dataSource.execute(`select ${fields} from webhooks where org_id = $1`, [mspOrgId]);
                if (res.length) {
                    if(this.isCacheEnabled){
                        this.cache.set(mspOrgId, res[0]);
                    }
                    return resolve(res[0]);
                }
                resolve(null);
            } catch (e) {
                console.error(`storeFromDB: Error`, e);
                resolve(null);
            }
        })
        this.cacheLoadLock.set(mspOrgId, promise);
        promise.finally(() => {
            this.cacheLoadLock.delete(mspOrgId);
        })
        return promise;
    }

}