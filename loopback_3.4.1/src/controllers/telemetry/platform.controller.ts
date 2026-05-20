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
    @get('/cache-storage-info', {
        responses: {
            '200': {
                description: 'Cache storage information retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            properties: {
                                lockInfo: { type: 'object', description: 'API client lock information' },
                                cacheInfo: { type: 'object', description: 'Infrastructure firmware cache details' },
                                infraConnectivityCacheInfo: { type: 'object', description: 'Infrastructure connectivity cache details' },
                                infraClientCacheInfo: { type: 'object', description: 'Infrastructure client cache details' },
                                infraTrafficCacheInfo: { type: 'object', description: 'Infrastructure traffic cache details' },
                                infraTimelineCacheInfo: { type: 'object', description: 'Infrastructure timeline cache details' },
                                venueTimelineCacheInfo: { type: 'object', description: 'Venue timeline cache details' },
                                clientTrafficCacheInfo: { type: 'object', description: 'Client traffic cache details' },
                                webhookManagerInfo: { type: 'object', description: 'Webhook manager cache details' },
                                infraOnlineTrendCacheInfo: { type: 'object', description: 'Infrastructure online trend cache details' },
                                orgClientTrendCacheInfo: { type: 'object', description: 'Organization client trend cache details' }
                            }
                        }   
                    }
                }
            }
        },
        summary: "Retrieve cache storage information and metrics",
        description: `Returns comprehensive cache storage information including TTL configurations, entry counts, hit/miss ratios, and lock states for all active cache services in the telemetry platform. Used for monitoring cache performance and troubleshooting cache-related issues.

**Purpose:**
Provides real-time visibility into the health and configuration of all cache layers, enabling administrators to monitor cache effectiveness, identify performance bottlenecks, and verify cache configuration settings.

**Response:**
Returns an object containing storage information for all cache services:

- \`lockInfo\`: API client lock states and configuration
- \`cacheInfo\`: Infrastructure firmware cache statistics (TTL, size, hit rate)
- \`infraConnectivityCacheInfo\`: Infrastructure connectivity data cache metrics
- \`infraClientCacheInfo\`: Infrastructure client association cache metrics
- \`infraTrafficCacheInfo\`: Infrastructure traffic statistics cache metrics
- \`infraTimelineCacheInfo\`: Infrastructure timeline/history cache metrics
- \`venueTimelineCacheInfo\`: Venue timeline/history cache metrics
- \`clientTrafficCacheInfo\`: Client traffic patterns cache metrics
- \`webhookManagerInfo\`: Webhook delivery queue and cache statistics
- \`infraOnlineTrendCacheInfo\`: Infrastructure online trend analysis cache metrics
- \`orgClientTrendCacheInfo\`: Organization-level client trend cache metrics

Each cache info object typically includes:
- \`id\`: Unique cache identifier
- \`ttl\`: Time-to-live in seconds
- \`size\`: Current number of cached entries
- \`maxSize\`: Maximum cache capacity
- \`hits\`: Cache hit count
- \`misses\`: Cache miss count
- \`hitRate\`: Calculated hit rate percentage

**Behavior:**
- **Read-only**: Does not modify any cache state
- **Real-time**: Returns current cache statistics at the moment of request
- **Comprehensive**: Includes all active cache services in a single response
- **No filtering**: Returns all cache information regardless of state

**Error Responses:**
- **401**: Authentication required or token invalid
- **403**: Insufficient permissions (requires \`PERMISSION.PLATFORM.MANAGE\` scope)
- **500**: Internal errors retrieving cache information`,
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
    @put('/cache-storage-info/{cacheId}', {
        responses: {
            '200': {
                description: 'Cache cleared successfully',
                content: {
                    'application/json': {
                        schema: {
                            type: 'object',
                            description: 'Updated storage info for the cleared cache',
                            properties: {
                                id: { type: 'string', description: 'Cache identifier' },
                                ttl: { type: 'number', description: 'Time-to-live in seconds' },
                                size: { type: 'number', description: 'Current entry count (0 after clear)' },
                                maxSize: { type: 'number', description: 'Maximum cache capacity' },
                                hits: { type: 'number', description: 'Cache hit count' },
                                misses: { type: 'number', description: 'Cache miss count' },
                                hitRate: { type: 'number', description: 'Hit rate percentage' }
                            }
                        }   
                    }
                }
            }
        },
        summary: "Clear specific cache storage by cache ID",
        description: `Clears all entries from a specific cache storage service identified by its unique cache ID. Resets cache statistics and removes all cached data, forcing fresh data retrieval on subsequent requests. Used for troubleshooting cache inconsistencies or forcing data refresh.

**Purpose:**
Provides a mechanism to manually invalidate and clear specific cache layers when data becomes stale, inconsistent, or when testing cache behavior. Useful for resolving caching issues without restarting the entire service.

**Key Validations:**
- \`cacheId\` path parameter must be present and non-empty
- \`cacheId\` must match one of the valid cache service identifiers
- Invalid \`cacheId\` values return 400 Bad Request error

**Path Parameters:**
- \`cacheId\` (string, required): Unique identifier of the cache service to clear

**Valid Cache IDs:**
- Infrastructure firmware cache ID
- Infrastructure connectivity cache ID
- Infrastructure client cache ID  
- Infrastructure traffic cache ID
- Infrastructure timeline cache ID
- Venue timeline cache ID
- Client traffic cache ID

Note: \`lockInfo\`, \`webhookManagerInfo\`, \`infraOnlineTrendCacheInfo\`, and \`orgClientTrendCacheInfo\` are not clearable via this endpoint.

**Response:**
Returns the updated storage information object for the cleared cache, including:
- \`id\`: Cache identifier that was cleared
- \`ttl\`: TTL configuration (unchanged)
- \`size\`: Entry count (reset to 0)
- \`maxSize\`: Maximum capacity (unchanged)
- \`hits\`: Hit count (reset or unchanged depending on implementation)
- \`misses\`: Miss count (reset or unchanged depending on implementation)
- \`hitRate\`: Recalculated hit rate percentage

**Behavior:**
- **Destructive Operation**: Permanently removes all cached entries from the specified cache
- **Immediate Effect**: Cache is cleared synchronously before response is returned
- **Statistics Reset**: Cache size is reset to 0; hit/miss counters may be reset
- **No Data Loss**: Only removes cached data; source data in database remains intact
- **Service Continuity**: Service continues to operate; fresh data is fetched on next request
- **Scope Limited**: Only clears the specified cache; other caches remain unaffected

**Error Responses:**
- **400**: Missing \`cacheId\` parameter or invalid \`cacheId\` value (not found in cache service list)
- **401**: Authentication required or token invalid
- **403**: Insufficient permissions (requires \`PERMISSION.PLATFORM.MANAGE\` scope)
- **500**: Internal errors during cache clearing operation`,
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
    @get('/metrics-api', {
        responses: {
            '200': {
                description: 'API metrics retrieved successfully',
                content: {
                    'application/json': {
                        schema: {
                            type: 'array',
                            description: 'Array of API metrics data chunks',
                            items: {
                                type: 'object',
                                description: 'Individual metrics chunk object'
                            }
                        }   
                    }
                }
            }
        },
        summary: "Retrieve API performance metrics",
        description: `Returns an array of API performance metrics chunks including request counts, response times, error rates, and other API-level statistics. Used for monitoring API health, performance analysis, and tracking service usage patterns.

**Purpose:**
Provides real-time API performance and usage metrics for monitoring system health, analyzing traffic patterns, identifying performance bottlenecks, and tracking error rates across all API endpoints.

**Response:**
Returns an array of metrics objects. Each object represents a metrics chunk containing performance and usage data for API endpoints.

The array structure allows for:
- Granular metrics per endpoint or metric type
- Time-series data collection
- Aggregated statistics across multiple dimensions
- Flexible metric categorization

Typical metrics data includes:
- Request counts by endpoint, method, and status code
- Response time statistics (min, max, average, percentiles)
- Error counts and error rate percentages
- Throughput metrics (requests per second)
- Active request counts
- Resource utilization data

**Behavior:**
- **Real-time**: Metrics reflect current state and cumulative statistics at time of request
- **Cumulative Counters**: Request counts are cumulative since service start
- **Array Format**: Returns multiple metrics chunks for comprehensive monitoring
- **No Reset**: Metrics persist until service restart
- **Performance Impact**: Minimal overhead on metric collection

**Error Responses:**
- **401**: Authentication required or token invalid
- **403**: Insufficient permissions (requires \`PERMISSION.PLATFORM.MANAGE\` scope)
- **500**: Internal errors collecting or formatting metrics data`,
    })
    async getMetricsInfo(
    ): Promise<any> {
       return this.apiCollector.getMetrics()
    }

}