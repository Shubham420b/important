import { BindingScope, config, ContextTags, inject, injectable } from "@loopback/core";
import { MetricsCollector, MetricsChunk, MetricsPayload, MerticsOptions, KafkaProducerMetricsChunk } from "../types";
import { BaseLogger } from "../../../logging";
import { metrics } from "../decorators";
import { MetricsBindings } from "../keys";
import { Counter, Gauge, Registry } from "prom-client";
import { KAFKA_PRODUCER_EVENT } from "../constant";

/**
 * A decorator to define this class as an injectable singleton within the LoopBack context.
 * This ensures that only one instance of the KafkaProducerCollector class is created and shared
 * across the application.
 */
@injectable({ tags: { [ContextTags.KEY]: MetricsBindings.KAFKA_PRODUCER_COLLECTOR }, scope: BindingScope.SINGLETON })
@metrics.merticsOption({
    category: 'kafka_producer',
    description: 'Kafka Producer Metrics Collector',
})
export class MetricsKafkaProducerCollector extends BaseLogger implements MetricsCollector {
    private counter: Record<string, Counter> = {};
    constructor(
        @config() private options: MerticsOptions,
        @inject(MetricsBindings.REGISTRY) private registry: Registry,
    ) {
        super({ method: 'metricscltr', identifier: options?.category || 'Metrics' })
        if (this.options?.enableMetrics) {
            this.counter = {
                [KAFKA_PRODUCER_EVENT.connect]: new Counter({
                    name: KAFKA_PRODUCER_EVENT.connect,
                    help: 'Kafka producer connect total',
                    registers: [this.registry]
                }),
                [KAFKA_PRODUCER_EVENT.disconnect]: new Counter({
                    name: KAFKA_PRODUCER_EVENT.disconnect,
                    help: 'Kafka producer disconnect total',
                    registers: [this.registry]
                }),
                [KAFKA_PRODUCER_EVENT.request_timeout]: new Counter({
                    name: KAFKA_PRODUCER_EVENT.request_timeout,
                    help: 'Kafka producer request timeout total',
                    registers: [this.registry]
                }),
                [KAFKA_PRODUCER_EVENT.produce]: new Counter({
                    name: KAFKA_PRODUCER_EVENT.produce,
                    help: 'Kafka producer produce total',
                    labelNames: ['topic'],
                    registers: [this.registry]
                }),
                [KAFKA_PRODUCER_EVENT.produce_error]: new Counter({
                    name: KAFKA_PRODUCER_EVENT.produce_error,
                    help: 'Kafka producer produce error total',
                    labelNames: ['topic'],
                    registers: [this.registry]
                }),
                [KAFKA_PRODUCER_EVENT.connection_status]: new Gauge({
                    name: KAFKA_PRODUCER_EVENT.connection_status,
                    help: 'Status of the Kafka producer connection (1 = connected, 0 = disconnected)',
                    registers: [this.registry]
                }),
            }
        }
    }


    /**
     * Adds a new metrics chunk to the collection.
     * 
     * @param chunk The metrics chunk to add.
     * @returns A promise that resolves when the addition is complete.
     */
    async add(chunk: Omit<KafkaProducerMetricsChunk, 'count'>): Promise<void> {
        if (!this.options?.enableMetrics) {
            return;
        }
        const counter = this.counter[chunk.name];
        if (!counter) {
            this.error(`Invalid Kafka producer metrics chunk: ${chunk.name}`);
            return;
        }
        if (chunk.name === KAFKA_PRODUCER_EVENT.produce || chunk.name === KAFKA_PRODUCER_EVENT.produce_error) {
            counter.labels({ topic: chunk.topic }).inc();
        } else if (chunk.name === KAFKA_PRODUCER_EVENT.connection_status) {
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