import { Application, BindingScope, config, Context, ContextTags, CoreBindings, inject, LifeCycleObserver, lifeCycleObserver } from "@loopback/core";
import { Consumer, ConsumerGroupJoinEvent, Kafka } from "kafkajs";
import { KafkaBindings } from "../keys";
import { BaseLogger } from "../../../logging";
import { KafkaConsumerOptions, MessageProcessor } from "../types";
import { MetricsBindings } from "../../metrics";
import { MetricsKafkaConsumerCollector } from "../../metrics/metrics-collector/kafka-consumer.collector";
import { KAFKA_CONSUMER_EVENT } from "../../metrics/constant";
import { MPSK_TAG_PREFIX, MPSKBindings, MPSKTopicInfoMap } from "../../mpsk";
import { CGW_TAG_PREFIX, CGWBindings, CGWTopicInfoMap } from "../../cgw";

@lifeCycleObserver('server', {
    tags: { [ContextTags.KEY]: KafkaBindings.CONSUMER_OBSERVER },
    scope: BindingScope.SINGLETON,
})
export class KafkaConsumerObserver extends BaseLogger implements LifeCycleObserver {

    private consumers: Map<string, Consumer[]>;
    constructor(
        @config() private consumerOptions: KafkaConsumerOptions[],
        @inject(CoreBindings.APPLICATION_INSTANCE) public app: Application,
        @inject(KafkaBindings.CONSUMER_ENABLED) private enabled: boolean,
        @inject(KafkaBindings.KAFKA) private kafka: Kafka,
        @inject(MetricsBindings.KAFKA_CONSUMER_COLLECTOR) private kafkaConsumerCollector: MetricsKafkaConsumerCollector,
        @inject(MPSKBindings.MPSK_TOPIC_INFO_MAP) private mpskTopicInfoMap: MPSKTopicInfoMap,
        @inject(CGWBindings.CGW_TOPIC_INFO_MAP) private cgwTopicInfoMap: CGWTopicInfoMap

    ) {
        super({ method: 'kafkaconsumer', identifier: 'organization-group-' + process.env.NODE_ENV || 'Kafka' })
        this.consumers = new Map();
    }

    getOptions() {
        return [...this.consumerOptions];
    }
    async start(): Promise<void> {
        if (!this.enabled) {
            this.warn('Kafka consumer is disabled');
            return
        }
        this.info('Starting Kafka consumers...');
        console.log(this.consumerOptions)
        this._init();
    }
    private async _init() {
        for (const options of this.consumerOptions) {
            for (let i = 0; i < (options.maxConsumer || 1); i++)
                await this.createConsumer(options);
        }
    }
    async stop(): Promise<void> {
        this.info('Stopping Kafka consumers...');
        if (this.consumers.size > 0) {
            const allConsumers = [];
            for (const [groupId, consumer] of this.consumers) {
                for (const c of consumer)
                    allConsumers.push(this.stopFunc(groupId, c))
            }
            await Promise.all(allConsumers);
        }
    }
    async stopFunc(groupId: string, consumer: Consumer) {
        try {
            await consumer.disconnect();
            this.consumers.delete(groupId);
            this.info(`stop: [groupId:${groupId}] Consumer disconnected.`);
        } catch (error) {
            this.error(`stop: [groupId:${groupId}] Error:`, error);
        }
    }
    async removeConsumer(groupId: string): Promise<boolean> {
        if (this.consumers.has(groupId)) {

            const allConsumers = [];
            const consumerList = this.consumers.get(groupId);
            if (consumerList) {
                for (let i = 0; i < consumerList.length; i++) {
                    allConsumers.push(this.stopFunc(groupId, consumerList[i]))
                }
            }else{
                return false;
            }
            await Promise.all(allConsumers);
            return consumerList.length > 0;
        }
        return false;
    }

    async createConsumer(options: KafkaConsumerOptions): Promise<void> {
        const groupId = options.config.groupId;

        if (options.tag && options?.tag == 'cloud-webhook-msp') {
            console.log('cloud-webhook-msp ', options)
            return;
        }

        try {
            const consumer = this.kafka.consumer(options.config);
            const consumerList = this.consumers.get(groupId) || []
            consumerList?.push(consumer);
            this.consumers.set(groupId, consumerList);
            if(options.tag?.includes(MPSK_TAG_PREFIX)){
                this.eventListener(consumer);
            }
            if(options.tag?.includes(CGW_TAG_PREFIX)){
                this.cgwEventListener(consumer);
            }
            consumer.on('consumer.connect', (data) => {
                this.kafkaConsumerCollector.add({
                    name: KAFKA_CONSUMER_EVENT.connect,
                    groupId
                })
                this.kafkaConsumerCollector.add({
                    name: KAFKA_CONSUMER_EVENT.connection_status,
                    groupId,
                    status: 1
                })
            })

            consumer.on('consumer.disconnect', (data) => {
                this.kafkaConsumerCollector.add({
                    name: KAFKA_CONSUMER_EVENT.disconnect,
                    groupId
                })
                this.kafkaConsumerCollector.add({
                    name: KAFKA_CONSUMER_EVENT.connection_status,
                    groupId,
                    status: 0
                })
            })
            consumer.on('consumer.crash', (data) => {
                this.kafkaConsumerCollector.add({
                    name: KAFKA_CONSUMER_EVENT.crash,
                    groupId
                })
            })
            consumer.on('consumer.stop', (data) => {
                this.kafkaConsumerCollector.add({
                    name: KAFKA_CONSUMER_EVENT.stop,
                    groupId
                })
            })
            await consumer.connect();
            this.debug(`createConsumer: [groupId:${groupId}] Consumer connected.`);

            for (const topic of options.topics) {
                await consumer.subscribe({ topic, fromBeginning: options.fromBeginning });
                this.debug(`createConsumer: [groupId:${groupId}] Consumer subscribed with topic:`, topic);
            }
            const processorInstance = await this.app.getBinding(options.processorBindingKey!).getValue(this.app)

            await this.runner(consumer, processorInstance, groupId, options);

            this.info(`createConsumer: [groupId:${groupId}] Consumer started.`);
        } catch (error) {
            this.error(`createConsumer: [groupId:${groupId}] Error. `, error);
        }
    }
    private async runner(consumer: Consumer, processorInstance: MessageProcessor, groupId: string, options: KafkaConsumerOptions): Promise<void> {
        await consumer.run({
            eachMessage: async (payload) => {
                try {
                    await processorInstance.process(payload);
                } catch (error) {
                    this.error(`Error processing message from ${payload.topic} partition ${payload.partition} offset ${payload.message.offset} in group ${groupId}:`, error);
                    // Implement retry logic or dead-letter queue here
                }
            },
        });
    }

    private eventListener(consumer: Consumer){
        consumer.on('consumer.group_join', (event: ConsumerGroupJoinEvent) => {
            console.log(JSON.stringify(event, null, 2));
            const memberAssignment = event.payload.memberAssignment;
            for (let [topic] of Object.entries(memberAssignment)) {
                this.mpskTopicInfoMap.set(topic,{
                    groupId: event.payload.groupId,
                    memberId: event.payload.memberId,
                    timestamp: event.timestamp,
                })
            }

        })
    }

    private cgwEventListener(consumer: Consumer){
        consumer.on('consumer.group_join', (event: ConsumerGroupJoinEvent) => {
            console.log(JSON.stringify(event, null, 2));
            const memberAssignment = event.payload.memberAssignment;
            for (let [topic, partition] of Object.entries(memberAssignment)) {
                this.cgwTopicInfoMap.set(topic, {
                    groupId: event.payload.groupId,
                    memberId: event.payload.memberId,
                    timestamp: event.timestamp,
                    partition
                })
            }
        })
    }
}