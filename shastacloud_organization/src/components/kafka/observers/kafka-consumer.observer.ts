import { Application, ApplicationMetadata, BindingScope, config, Context, ContextTags, CoreBindings, inject, LifeCycleObserver, lifeCycleObserver } from "@loopback/core";
import { Consumer, ConsumerConfig, ConsumerGroupJoinEvent, Kafka } from "kafkajs";
import { KafkaBindings } from "../keys";
import { BaseLogger } from "../../../logging";
import { KafkaConsumerOptions, KafkaProducer, MessageProcessor } from "../types";
import { KafkaAdminHandler } from "../services";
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
        @inject(CoreBindings.APPLICATION_METADATA) private appMetadata: ApplicationMetadata,
        @inject(KafkaBindings.CONSUMER_ENABLED) private enabled: boolean,
        @inject(KafkaBindings.KAFKA) private kafka: Kafka,
        @inject(KafkaBindings.PRODUCER) private producer: KafkaProducer,
        @inject(KafkaBindings.ADMIN_HANDLER) private adminHandler:KafkaAdminHandler,
        @inject(CGWBindings.CGW_TOPIC_INFO_MAP) private cgwTopicInfoMap: CGWTopicInfoMap
    ) {
        super({ method: 'kafkaconsumer', identifier: appMetadata.name + '-' + process.env.NODE_ENV })
        this.consumers = new Map();
    }


    async start(): Promise<void> {
        if (!this.enabled) {
            this.warn('Kafka consumer is disabled');
            return
        }
        this.info('Starting Kafka consumers...');

        this._init()
    }
    private async _init() {
        for (const options of this.consumerOptions) {
            for (let i = 0; i < (options.maxConsumer || 1); i++)
                await this.createConsumer(options);
        }
    }
    async stop(): Promise<void> {
        this.info('Stopping Kafka consumers...');
        if(this.consumers.size > 0) {
            const stopFunc = async(groupId: string, consumer: Consumer) => {
                try {
                    await consumer.disconnect();
                    this.consumers.delete(groupId);
                    this.info(`stop: [groupId:${groupId}] Consumer disconnected.`);
                } catch (error) {
                    this.error(`stop: [groupId:${groupId}] Error:`, error);
                }
            }
            const allConsumers = [];
            for (const [groupId, consumer] of this.consumers) {
                for(const c of consumer)
                    allConsumers.push(stopFunc(groupId,c))
            }
            await Promise.all(allConsumers);
        }
        await this.cleanUpGroups();
        await this.producer.stop();
    }
    private async createConsumer(options: KafkaConsumerOptions): Promise<void> {
        const groupId = options.config.groupId;

        // if (this.consumers.has(groupId)) {
        //     this.warn(`createConsumer: [groupId:${groupId}] Consumer already exists. Skipping.`);
        //     return;
        // }

        try {
            const consumer = this.kafka.consumer(options.config);
            const consumerList = this.consumers.get(groupId) || []
            consumerList?.push(consumer);
            this.consumers.set(groupId,consumerList);

            if(options.tag?.includes(CGW_TAG_PREFIX)){
                this.eventListener(consumer);
            }
            await consumer.connect();
            this.debug(`createConsumer: [groupId:${groupId}] Consumer connected.`);

            for (const topic of options.topics) {
                await consumer.subscribe({ topic, fromBeginning: options.fromBeginning });
                this.debug(`createConsumer: [groupId:${groupId}] Consumer subscribed with topic:`,topic);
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
    private async cleanUpGroups(){
        if(!this.enabled){
            return
        }
        const randomGroupIds = this.consumerOptions.filter(group => group.useRandomGroupId).map(group => group.config.groupId)
        console.log(randomGroupIds)
        if(randomGroupIds?.length){
            await this.adminHandler.deleteGroups(randomGroupIds)
        }

    }
    private eventListener(consumer: Consumer){
        consumer.on('consumer.group_join', (event: ConsumerGroupJoinEvent) => {
            console.log(JSON.stringify(event, null, 2));
            const memberAssignment = event.payload.memberAssignment;
            for (let [topic, partition] of Object.entries(memberAssignment)) {
                this.cgwTopicInfoMap.set(topic,{
                    groupId: event.payload.groupId,
                    memberId: event.payload.memberId,
                    timestamp: event.timestamp,
                    partition
                })
            }
            
        })
    }
}