import { CacheEntry, TTLCacheOptions } from "../types";



/**
 * A generic TTL (Time-To-Live) cache service that stores key-value pairs with expiration times.
 * 
 * This service allows setting, retrieving, and deleting cache entries. Each entry has its 
 * own TTL, after which it will be automatically removed from the cache. The service also 
 * provides a mechanism to clean up expired entries in case of timer failures.
 * 
 * @template T The type of the cached values.
 *
 * @property tag A string used for logging purposes.
 * @property defaultTTL The default time-to-live for cache entries in milliseconds.
 * @property cleanupIntervalTime The interval time for cleaning up expired entries in milliseconds.
 * @property cache A Map storing the cache entries with keys and their corresponding CacheEntry objects.
 * @property timers A Map storing the timers associated with each cache entry for automatic expiration.
 * @property cleanupInterval A NodeJS.Timeout for periodically cleaning up expired entries.
 * 
 * Default options:
 * - tag: 'TTLCache'
 * - defaultTTL: 5 minutes (300,000 milliseconds)
 * - cleanupIntervalTime: 5 minutes (300,000 milliseconds)
 */
export class TTLCacheService<T> {
    private tag: string;
    private defaultTTL: number;
    private cleanupIntervalTime: number;
    private cache = new Map<string | number, CacheEntry<T>>();
    private timers = new Map<string | number, NodeJS.Timeout>();
    private cleanupInterval: NodeJS.Timeout;
    private cronIntervalTime: number;
    public id: string

    constructor(options: TTLCacheOptions = {}) {
        this.id = `${options.tag ?? 'TTLCache'}-${Math.floor(Math.random() * 1000000)}`;
        this.tag = options.tag ?? 'TTLCache';
        this.defaultTTL = options.defaultTTL ?? 0;
        this.cronIntervalTime = options.cronIntervalTime ?? 0;
        if (!this.cronIntervalTime) {
            this.cleanupIntervalTime = options.cleanupIntervalTime ?? 5 * 60 * 1000;
            this.cleanupInterval = setInterval(() => this.cleanupExpiredEntries(), this.cleanupIntervalTime);
        }

    }

    set(key: string | number, value: T, ttl: number = this.defaultTTL): void {

        // Clear existing timer if exists
        const existingTimer = this.timers.get(key);
        if (existingTimer) {
            clearTimeout(existingTimer);
        }
        if (!ttl) {
            this.cache.set(key, { value, expiration: 0 });
            return;
        }

        // Set new value with expiration
        const expiration = Date.now() + ttl;
        this.cache.set(key, { value, expiration });

        // Set timer for this key
        const timer = setTimeout(() => {
            this.cache.delete(key);
            this.timers.delete(key);
        }, ttl);

        this.timers.set(key, timer);
    }
    assign(record: Record<string | number, T>): void {
        for (const [key, value] of Object.entries(record)) {
            this.set(key, value);
        }
    }
    get(key: string | number): T | null {
        return this.cache.get(key)?.value || null;
    }

    delete(key: string | number): void {
        this.cache.delete(key);
        const timer = this.timers.get(key);
        if (timer) {
            clearTimeout(timer);
            this.timers.delete(key);
        }
    }

    clear(): void {
        this.cache.clear();
        this.timers.forEach(timer => clearTimeout(timer));
        this.timers.clear();
    }

    size(): { cacheSize: number, timerSize: number } {
        return {
            cacheSize: this.cache.size,
            timerSize: this.timers.size
        }
    }
    private cleanupExpiredEntries(): void {
        // This is now redundant as each key has its own timer
        // but we keep it for safety in case of timer failures
        const now = Date.now();
        for (const [key, entry] of this.cache.entries()) {
            if (entry.expiration < now) {
                console.log(`[${this.tag}] Expired entry removed:`, key);
                this.cache.delete(key);
                this.timers.delete(key);
            }
        }
    }


}