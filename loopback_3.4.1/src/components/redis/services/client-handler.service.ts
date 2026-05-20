import { BindingScope, ContextTags, inject, injectable } from "@loopback/core";
import { RedisBindings } from "../keys";
import { BaseLogger } from "../../../logging";
import { RedisClient } from '../types';
import { redis } from "../decorators";
import { MetricsBindings } from "../../metrics/keys";
import { MetricRedisCollector } from "../../metrics/metrics-collector";
import { REDIS_EVENT } from "../../metrics/constant";

@injectable({
    scope: BindingScope.SINGLETON,
    tags: { [ContextTags.KEY]: RedisBindings.CLIENT_HANDLER },
})
export class RedisClientHandler extends BaseLogger {
    // Indicates whether the redis is connected or not.
    private isConnected = false;
    private connectionLock: Promise<void> | null = null;

    constructor(@inject(RedisBindings.REDIS) private redisClient: RedisClient,
        @inject(RedisBindings.REDIS_ENABLED) private enabled: boolean,
        @inject(MetricsBindings.REDIS_COLLECTOR) private redisCollector: MetricRedisCollector,
    ) {
        super({ method: 'redis', identifier: 'RedisClient' })
        this.redisClient.on('error', (err: any) => {
            this.isConnected = false;
            this.error(`onError: `, err)
            this.redisCollector.add({
                name: REDIS_EVENT.error
            })
        })
        this.redisClient.on('connect', () => {
            this.info(`onConnect: Redis connected`)
            this.redisCollector.add({
                name: REDIS_EVENT.connect
            })
            this.redisCollector.add({
                name: REDIS_EVENT.connection_status,
                status: 1
            })
        })
        this.redisClient.on('reconnecting', () => {
            this.info(`onReConnect: Redis reconnecting`)
            this.redisCollector.add({
                name: REDIS_EVENT.reconnect
            })
            this.redisCollector.add({
                name: REDIS_EVENT.connection_status,
                status: 0
            })
        })
        this.redisClient.on('ready', () => {
            this.info(`onReady: Redis is ready`)
            this.isConnected = true;
            this.redisCollector.add({
                name: REDIS_EVENT.ready
            })
            this.redisCollector.add({
                name: REDIS_EVENT.connection_status,
                status: 1
            })
        })
    }




    @redis.EnsureRedisConnected
    public async set(key: string, data: any): Promise<any> {
        await this.redisClient.hSet(key, data)
    }
    @redis.EnsureRedisConnected
    public async del(key: string, data: any): Promise<any> {
        await this.redisClient.hDel(key, data)
    }
    @redis.EnsureRedisConnected
    public async get(key: string): Promise<any> {
        return await this.redisClient.hGetAll(key)
    }
    @redis.EnsureRedisConnected
    public async delKey(key: string): Promise<any> {
        await this.redisClient.del(key)
    }

    /**
     * Closes the connection to Redis.
     *
     * It returns a promise that resolves when the connection is closed,
     * or rejects if there's an error.
     *
     * If Redis is not connected, it does nothing.
     * @returns A promise that resolves when the connection is closed.
     */
    public async quit() {
        try {
            if (this.isConnected) {
                this.info(`quit: Redis disconnecting`)
                await this.redisClient.quit()
                this.isConnected = false;
                this.info(`quit: Redis disconnected`)
            }
        }
        catch (e) {
            this.error(`quit: Error disconnecting Redis: `, e)
        }
    }

    /**
     * Establishes a connection to Redis.
     *
     * This method is idempotent, so it's safe to call it multiple times.
     * It returns a promise that resolves when the connection is established,
     * or rejects if there's an error.
     *
     * If Redis is not enabled, it throws an error.
     * @returns A promise that resolves when the connection is established.
     */
    private async establishConnection() {
        if (!this.enabled) {
            throw new Error('Redis is not enabled. please enable it with `REDIS_ENABLED = true` in env')
        }
        if (this.connectionLock) {
            return this.connectionLock;
        }

        this.connectionLock = new Promise(async (resolve, reject) => {
            try {
                await this.redisClient.connect();
                resolve();
            } catch (error) {
                this.error('Error connecting Redis:', error);
                reject(error);
            } finally {
                this.connectionLock = null;
            }
        });

        return this.connectionLock;
    }
    @redis.EnsureRedisConnected
    public async getSubKey(key: string, subKey: string): Promise<any> {
        return await this.redisClient.hGet(key, subKey)
    }
    @redis.EnsureRedisConnected
    public async setSubKeyWithExpiry(key: string, subKey: string, data: any): Promise<any> {
        try {
            let result = await this.redisClient.hGet(key, subKey)

            let currentMinute = new Date().getMinutes()
            let currentSeconds = new Date().getSeconds()
            currentMinute = currentMinute % 5
            let remaining_seconds = ((5 - currentMinute) * 60) - currentSeconds

            if (result) {
                await this.redisClient.HINCRBY(key, subKey, 1)
                const ttl = await this.redisClient.ttl(key)
                if (ttl < 0) {
                    this.info(`current TTL set on this key ${key} is : ${ttl}`)
                    this.redisClient.expire(key, remaining_seconds)
                }
            } else {
                await this.redisClient.hSet(key, subKey, data)
                await this.redisClient.expire(key, remaining_seconds)
            }
        }
        catch (e) {
            this.error(`setSubKeyWithExpiry: Error: `, e)
        }
    }
    @redis.EnsureRedisConnected
    public async getKeyValue(key: string): Promise<any> {
        return await this.redisClient.get(key)
    }
    @redis.EnsureRedisConnected
    public async decrementKeyValue(key: string): Promise<any> {
        await this.redisClient.decr(key)
    }
    
    @redis.EnsureRedisConnected
    public async removeFromSet(setKey: string, member: string): Promise<any> {
        return await this.redisClient.sRem(setKey, member)
    }
}

