import { BindingScope, config, ContextTags, inject, injectable } from "@loopback/core";
import { MetricsCollector, MetricsPayload, MerticsOptions, KafkaConsumerMetricsChunk } from "../types";
import { BaseLogger } from "../../../logging";
import { metrics } from "../decorators";
import { MetricsBindings } from "../keys";
import { KafkaBindings } from "../../kafka/keys";
import { KafkaAdminHandler } from "../../kafka/services/kafka-admin-handler.service";
import { Counter, Gauge, Registry } from "prom-client";
import { KAFKA_CONSUMER_EVENT } from "../constant";

/**
 * A decorator to define this class as an injectable singleton within the LoopBack context.
 * This ensures that only one instance of the KafkaConsumerCollector class is created and shared
 * across the application.
 */
@injectable({tags: {[ContextTags.KEY]: MetricsBindings.KAFKA_CONSUMER_COLLECTOR}, scope: BindingScope.SINGLETON })
@metrics.merticsOption({
    category: 'kafka_consumer',
    description: 'Kafka Consumer Metrics Collector',
})
export class MetricsKafkaConsumerCollector extends BaseLogger implements MetricsCollector {
    private counter: Record<string, Counter> = {};
    constructor(
        @config() private options: MerticsOptions,
        @inject(KafkaBindings.ADMIN_HANDLER) private admin: KafkaAdminHandler,
        @inject(MetricsBindings.REGISTRY) private registry: Registry,
    ) {
        super({ method: 'metricscltr', identifier: options?.category || 'Metrics' })
        if (this.options?.enableMetrics) {
            this.counter = {
                [KAFKA_CONSUMER_EVENT.connect]: new Counter({
                    name: KAFKA_CONSUMER_EVENT.connect,
                    help: 'Kafka consumer connect total',
                    labelNames: ['groupId'],
                    registers: [this.registry]
                }),
                [KAFKA_CONSUMER_EVENT.disconnect]: new Counter({
                    name: KAFKA_CONSUMER_EVENT.disconnect,
                    help: 'Kafka consumer disconnect total',
                    labelNames: ['groupId'],
                    registers: [this.registry]
                }),
                [KAFKA_CONSUMER_EVENT.crash]: new Counter({
                    name: KAFKA_CONSUMER_EVENT.crash,
                    help: 'Kafka consumer crash total',
                    labelNames: ['groupId'],
                    registers: [this.registry]
                }),
                [KAFKA_CONSUMER_EVENT.stop]: new Counter({
                    name: KAFKA_CONSUMER_EVENT.stop,
                    help: 'Kafka consumer stop total',
                    labelNames: ['groupId'],
                    registers: [this.registry]
                }),
                [KAFKA_CONSUMER_EVENT.connection_status]: new Gauge({
                    name: KAFKA_CONSUMER_EVENT.connection_status,
                    help: 'Status of the Kafka consumer connection (1 = connected, 0 = disconnected)',
                    labelNames: ['groupId'],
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
    async add(chunk: Omit<KafkaConsumerMetricsChunk, 'count'>): Promise<void> {
        if(!this.options?.enableMetrics){
            return;
        }
        const counter = this.counter[chunk.name];
        if (!counter) {
            this.error(`Invalid Kafka consumer metrics chunk: ${chunk.name}`);
            return;
        }
        if(chunk.name === KAFKA_CONSUMER_EVENT.connection_status){
            (counter as Gauge).labels({ groupId: chunk.groupId }).set(chunk.status || 0);
            return;
        }
        counter.labels({ groupId: chunk.groupId }).inc();
    }


    /**
     * Calculates consumer lag for a specific topic and consumer group.
     * This method assumes the admin client is already connected.
     * 
     * @param topic The Kafka topic
     * @param groupId The consumer group ID
     * @returns Array of lag information objects
     */
    private async getConsumerLag(topic: string, groupId: string) {
        try {
            this.info(`Fetching consumer lag for topic ${topic} and group ${groupId}`);
            
            const groupOffsets = await this.admin.fetchOffsets({
                groupId: groupId,
                topics: [topic],
            });
            
            const topicPartitions = await this.admin.fetchTopicMetadata({ topics: [topic] });
            
            const topicOffsets = await this.admin.fetchTopicOffsets(topic);
            
            const lagInfo = [];
            for (const topicData of topicPartitions.topics) {
                for (const partitionData of topicData.partitions) {
                    const partitionId = partitionData.partitionId;
                    
                    const partitionOffset = topicOffsets.find(offset => offset.partition === partitionId);
                    if (!partitionOffset) {
                        this.warn(`No offset found for partition ${partitionId} of topic ${topic}`);
                        continue;
                    }
                    
                    const logEndOffset = partitionOffset.high;
                    
                    const consumerOffset = groupOffsets
                        .flatMap((offsetInfo) => offsetInfo.partitions.map(partition => ({
                            topic: offsetInfo.topic,
                            partition: partition.partition,
                            offset: partition.offset,
                        })))
                        .find(
                            (partitionInfo) =>
                                partitionInfo.topic === topic && partitionInfo.partition === partitionId
                        )?.offset || '0';
                    
                    const lag = Math.max(0, parseInt(logEndOffset) - parseInt(consumerOffset));
                    lagInfo.push({
                        topic: topic,
                        partition: partitionId,
                        consumerOffset: consumerOffset,
                        logEndOffset: logEndOffset,
                        lag: lag,
                    });
                }
            }
            
            this.debug(`Lag info for topic ${topic} and group ${groupId}:`, lagInfo);
            return lagInfo;
        } catch (error) {
            this.error(`Error fetching consumer lag for topic ${topic} and group ${groupId}:`, error);
            return [];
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