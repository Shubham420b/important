import { BindingScope, ContextTags, inject, LifeCycleObserver, lifeCycleObserver } from "@loopback/core";
import { RedisBindings } from "../keys";
import { RedisClientHandler } from "../services/client-handler.service";


@lifeCycleObserver('server', {
    tags: { [ContextTags.KEY]: RedisBindings.OBSERVER },
    scope: BindingScope.SINGLETON,
})
export class RedisObserver implements LifeCycleObserver {
    constructor(
        @inject(RedisBindings.CLIENT_HANDLER) private redisClientHandler: RedisClientHandler,
    ) {
    }
    async start(): Promise<void> {
    }
    async stop(): Promise<void> {
        await this.redisClientHandler.quit()
    }
}