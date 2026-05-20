import { inject } from '@loopback/core';

import {
    get,
    HttpErrors,
    param,
    put,
    response,
} from '@loopback/rest';
import { APIBaseClient, APIClientBindings, CacheBindings, InfraFirmwareCache, InfraConnectivityCache, InfraClientCache, InfraTrafficCache, MetricsBindings, MetricsCollector, MetricAPICollector, InfraTimelineCache, VenueTimelineCache, WebhookBindings, WebhookManager, ClientTrafficCache, InfraOnlineTrendCache } from '../../components';
import { authenticate, AuthenticationBindings } from '@loopback/authentication';
import { BaseLogger } from '../../logging';
import { OrgClientTrendCache } from '../../components/cache/services/org-client-trend-cache.service';

export class PlatformManageController extends BaseLogger {
    constructor(
        @inject(CacheBindings.INFRA_FIRMWARE_CACHE) private infraFirmwareCache: InfraFirmwareCache,
        @inject(APIClientBindings.BASE_CLIENT) private apiClient: APIBaseClient,
        @inject(CacheBindings.INFRA_CONNECTIVITY_CACHE) private infraConnectivityCache: InfraConnectivityCache,
        @inject(CacheBindings.INFRA_CLIENT_CACHE) private infraClientCache: InfraClientCache,
        @inject(CacheBindings.INFRA_TRAFFIC_CACHE) private infraTrafficCache: InfraTrafficCache,
        @inject(CacheBindings.INFRA_TIMELINE_CACHE) private infraTimelineCache: InfraTimelineCache,
        @inject(CacheBindings.VENUE_TIMELINE_CACHE) private venueTimelineCache: VenueTimelineCache,
        @inject(CacheBindings.CLIENT_TRAFFIC_CACHE) private clientTrafficCache: ClientTrafficCache,
        @inject(CacheBindings.INFRA_ONLINE_TREND_CACHE) private infraOnlineTrendCache: InfraOnlineTrendCache,
        @inject(CacheBindings.ORG_CLIENT_TREND_CACHE) private orgClientTrendCache: OrgClientTrendCache,
        @inject(MetricsBindings.API_COLLECTOR) private apiCollector: MetricAPICollector,
        @inject(WebhookBindings.WEBHOOK_MANAGER) private webhookManager: WebhookManager,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,

    ) {
        super({ method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.PLATFORM.MANAGE] },
    })
    @get('/cache-storage-info')
    @response(200, {
        description: '',
        content: {
            'application/json': {
                schema: {
                    type: 'object',
                    properties: {
                        lockInfo: { type: 'object' },
                        cacheInfo: { type: 'object' },
                        infraConnectivityCacheInfo: { type: 'object' },
                        infraClientCacheInfo: { type: 'object' },
                        infraTrafficCacheInfo: { type: 'object' },
                        infraTimelineCacheInfo: { type: 'object' },
                        venueTimelineCacheInfo: { type: 'object' },
                        clientTrafficCacheInfo: { type: 'object' },
                        infraOnlineTrendCacheInfo: { type: 'object' },
                        orgClientTrendCacheInfo: { type: 'object' }
                    }
                }   
            }
        }
    })
    async getCacheStorageInfo(
    ): Promise<any> {
        return {
            lockInfo: this.apiClient.getLockInfo(),
            cacheInfo: this.infraFirmwareCache.storageInfo(),
            infraConnectivityCacheInfo: this.infraConnectivityCache.storageInfo(),
            infraClientCacheInfo: this.infraClientCache.storageInfo(),
            infraTrafficCacheInfo: this.infraTrafficCache.storageInfo(),
            infraTimelineCacheInfo: this.infraTimelineCache.storageInfo(),
            venueTimelineCacheInfo: this.venueTimelineCache.storageInfo(),
            clientTrafficCacheInfo: this.clientTrafficCache.storageInfo(),
            webhookManagerInfo: this.webhookManager.storageInfo(),
            infraOnlineTrendCacheInfo: this.infraOnlineTrendCache.storageInfo(),
            orgClientTrendCacheInfo: this.orgClientTrendCache.storageInfo()
        }
    }
    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.PLATFORM.MANAGE] },
    })
    @put('/cache-storage-info/{cacheId}')
    @response(200, {
        description: '',
        content: {
            'application/json': {
                schema: {
                    type: 'object',
                    properties: {
                    }
                }   
            }
        }
    })
    async clearCacheStorageInfo(
        @param.path.string('cacheId') cacheId: string
    ): Promise<any> {
        if(!cacheId){
            throw new HttpErrors.BadRequest('cacheId is required');
        }
        for(const cache of [this.infraFirmwareCache, this.infraConnectivityCache, this.infraClientCache, this.infraTrafficCache, this.infraTimelineCache, this.venueTimelineCache, this.clientTrafficCache]){
            const info = cache.storageInfo();
            if(info.id === cacheId){
                cache.clear();
                return cache.storageInfo();
            }  
        }
        throw new HttpErrors.BadRequest('cacheId is invalid');
    }
    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.PLATFORM.MANAGE] },
    })
    @get('/metrics-api')
    @response(200, {
        description: '',
        content: {
            'application/json': {
                schema: {
                    type: 'object',
                    properties:{}
                }   
            }
        }
    })
    async getMetricsInfo(
    ): Promise<any> {
       return this.apiCollector.getMetrics()
    }

}