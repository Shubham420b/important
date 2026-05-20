import { BindingScope, ContextTags, inject, injectable } from "@loopback/core";
import { RedisBindings } from "../keys";
import { BaseLogger } from "../../../logging";
import { RedisClient } from '../types';
import { redis } from "../decorators";

@injectable({
    scope: BindingScope.SINGLETON,
    tags: { [ContextTags.KEY]: RedisBindings.CLIENT_HANDLER },
})
export class RedisClientHandler extends BaseLogger {
    // Indicates whether the producer is connected or not.
    private isConnected = false;
    private connectionLock: Promise<void> | null = null;

    constructor(@inject(RedisBindings.REDIS) private redisClient: RedisClient,
        @inject(RedisBindings.REDIS_ENABLED) private enabled: boolean,

    ) {
        super({ method: 'redis', identifier: 'RedisClient' })
        this.redisClient.on('error', (err: any) => {
            this.error(`onError: `, err)
        })
        this.redisClient.on('connect', () => this.info(`onConnect: Redis connected`))
        this.redisClient.on('reconnecting', () => this.info(`onReConnect: Redis reconnecting`))
        this.redisClient.on('ready', () => {
            this.info(`onReady: Redis is ready`)
            this.isConnected = true;
        })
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
    public async hGetAll(key: string) {
        return this.redisClient.hGetAll(key);
    }

    @redis.EnsureRedisConnected
    public async hSet(key: string, fieldOrValue: string | Record<string, any>, value?: string | number | Buffer): Promise<number> {
        if (typeof fieldOrValue === 'string' && value !== undefined) {
            this.debug(`[Redis hSet] Setting single field - key="${key}", field="${fieldOrValue}", value="${value}"`);
            return this.redisClient.hSet(key, fieldOrValue, value);
        } else if (typeof fieldOrValue === 'object') {
            const fieldCount = Object.keys(fieldOrValue).length;
            this.debug(`[Redis hSet] Setting ${fieldCount} field(s) - key="${key}", data=${JSON.stringify(fieldOrValue)}`);
            return this.redisClient.hSet(key, fieldOrValue);
        }
        throw new Error('Invalid arguments for hSet');
    }
    @redis.EnsureRedisConnected
    public async del(key: string | string[]) {
        if (Array.isArray(key)) {
            this.debug(`[Redis del] Deleting ${key.length} key(s) - keys=[${key.join(', ')}]`);
            if (key.length === 0) return 0;
            return this.redisClient.del(key);
        }
        this.debug(`[Redis del] Deleting single key - key="${key}"`);
        return this.redisClient.del(key);
    }
}

