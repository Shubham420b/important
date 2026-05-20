import { BindingScope, config, ContextTags, inject, injectable } from "@loopback/core";
import { MetricsCollector, MetricsPayload, MerticsOptions, RedisMetricsChunk } from "../types";
import { BaseLogger } from "../../../logging";
import { metrics } from "../decorators";
import { MetricsBindings } from "../keys";
import { Counter, Gauge, Registry } from "prom-client";
import { REDIS_EVENT } from "../constant";


/**
 * A decorator to define this class as an injectable singleton within the LoopBack context.
 * This ensures that only one instance of the APICollector class is created and shared
 * across the application.
 */
@injectable({ tags: { [ContextTags.KEY]: MetricsBindings.REDIS_COLLECTOR }, scope: BindingScope.SINGLETON })
@metrics.merticsOption({
    category: 'redis',
    description: 'Redis Metrics Collector',
})
export class MetricRedisCollector extends BaseLogger implements MetricsCollector {
    private counter: Record<string, Counter | Gauge> = {};
    constructor(
        @config() private options: MerticsOptions,
        @inject(MetricsBindings.REGISTRY) private registry: Registry,
    ) {
        super({ method: 'metricscltr', identifier: options?.category || 'Metrics' })
        if (this.options?.enableMetrics) {


            this.counter = {
                [REDIS_EVENT.connect]: new Counter({
                    name: REDIS_EVENT.connect,
                    help: 'Redis connect total',
                    registers: [this.registry]
                }),
                [REDIS_EVENT.error]: new Counter({
                    name: REDIS_EVENT.error,
                    help: 'Redis error total',
                    registers: [this.registry]
                }),
                [REDIS_EVENT.ready]: new Counter({
                    name: REDIS_EVENT.ready,
                    help: 'Redis ready total',
                    registers: [this.registry]
                }),
                [REDIS_EVENT.reconnect]: new Counter({
                    name: REDIS_EVENT.reconnect,
                    help: 'Redis reconnect total',
                    registers: [this.registry]
                }),
                [REDIS_EVENT.connection_status]: new Gauge({
                    name: REDIS_EVENT.connection_status,
                    help: 'Status of the Redis connection (1 = connected, 0 = disconnected)',
                    registers: [this.registry]
                }),
            }
        }
    }


    async add(chunk: Omit<RedisMetricsChunk, 'count'>): Promise<void> {
        if (!this.options?.enableMetrics) {
            return;
        }
        const counter = this.counter[chunk.name];
        if (!counter) {
            this.error(`Invalid Redis metrics chunk: ${chunk.name}`);
            return;
        }
        if (chunk.name === REDIS_EVENT.connection_status) {
            (counter as Gauge).set(chunk.status || 0);
        } else {
            counter.inc();
        }
    }
    async reset(): Promise<void> {
        // for (const counter of Object.values(this.counter)) {
        //     if(counter instanceof Counter){
        //         counter.reset();
        //     }
        // }
    }
}