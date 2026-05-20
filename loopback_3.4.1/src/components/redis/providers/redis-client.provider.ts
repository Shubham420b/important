import { bind, BindingScope, config, ContextTags, inject, Provider } from "@loopback/core";
import { RedisBindings } from "../keys";
import { RedisClient, RedisOptions } from '../types';
import { createClient } from "redis";


@bind({
    tags: { [ContextTags.KEY]: RedisBindings.REDIS },
    scope: BindingScope.SINGLETON,
})
export class RedisClientProvider implements Provider<RedisClient> {
    redis: RedisClient;
    constructor(@inject(RedisBindings.CONFIG) private config: RedisOptions,
    ) {
        this.redis = createClient(config)
    }

    value(): RedisClient {
        return this.redis;
    }
}