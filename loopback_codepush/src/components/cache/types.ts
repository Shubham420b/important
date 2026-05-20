import { Organization } from "../../models/organization.model";

export interface TTLCacheOptions {
    tag?: string;
    defaultTTL?: number;
    cleanupIntervalTime?: number;
    cronIntervalTime?: number;
}

export interface CacheEntry<T> {
    value: T;
    expiration: number;
}
export interface InfraFirmwareCacheItem {
    infraItemId: number,
    firmwareVersion: string,
    firmwareStatus: string,
    scheduleId: number,
    scheduleDate: string,
    scheduleSnoozed: string,
    defaultSchedule: boolean,
    venueTimezone: string
}
export type OrgCacheItem = Pick<Organization, 'parentPath' | 'orgId' | 'orgTypeId' | 'mspId'>;

export interface InfraConnectivityCacheItem {
    mac_address: string,
    label: string,
    connectedTime: number,
    percentageConnected: number,
}
export interface InfraClientCacheItem {
    label: string,
    device_serial: string,
    device_count: number,
}
export interface CacheInfo {
    tag: string;
    id: string;
    cache: { cacheSize: number, timerSize: number } | any;
    isCacheEnabled: boolean;
}
export interface InfraTrafficCacheItem {
    label: string,
    device_serial: string,
    rx_bytes: number,
    tx_bytes: number,
}
export interface InfraOnlineTrendCacheItem {
    label: string,
    infra_count: number,
}
export interface OrgClientTrendCacheItem {
    label: string,
    device_count: number,
}

export interface VenueCacheItem {
    venueId: number,
    orgId: number,
    parentPath: string
}
export interface WebhookCacheItem {
    webhookId: number,
    enabled: boolean,
    requestType: string,
    url: string,
    headers: string,
    rateLimit: number,
    mspOrgId: number,
    portEvents: boolean
}
    