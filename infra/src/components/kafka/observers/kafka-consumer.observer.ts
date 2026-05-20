import { Application, ApplicationMetadata, BindingScope, config, Context, ContextTags, CoreBindings, inject, LifeCycleObserver, lifeCycleObserver } from "@loopback/core";
import { Consumer, ConsumerGroupJoinEvent, Kafka } from "kafkajs";
import { KafkaBindings } from "../keys";
import { BaseLogger } from "../../../logging";
import { KafkaConsumerOptions, KafkaProducer, MessageProcessor } from "../types";
import {CGWTopicInfoMap, CGW_TAG_PREFIX} from '../../cgw';
import { CGWBindings} from '../../cgw/keys';
import {MPSK_TAG_PREFIX, MPSKBindings, MPSKTopicInfoMap} from '../../mpsk';


@lifeCycleObserver('server', {
    tags: { [ContextTags.KEY]: KafkaBindings.CONSUMER_OBSERVER },
    scope: BindingScope.SINGLETON,
})
export class KafkaConsumerObserver extends BaseLogger implements LifeCycleObserver {

    private consumers: Map<string, Consumer>;
    constructor(
        @config() private consumerOptions: KafkaConsumerOptions[],
        @inject(CoreBindings.APPLICATION_INSTANCE) public app: Application,
        @inject(CoreBindings.APPLICATION_METADATA) private appMetadata: ApplicationMetadata,
        @inject(KafkaBindings.CONSUMER_ENABLED) private enabled: boolean,
        @inject(KafkaBindings.KAFKA) private kafka: Kafka,
        @inject(KafkaBindings.PRODUCER) private producer: KafkaProducer,
        @inject(CGWBindings.CGW_TOPIC_INFO_MAP) private cgwTopicInfoMap: CGWTopicInfoMap,
        @inject(MPSKBindings.MPSK_TOPIC_INFO_MAP) private mpskTopicInfoMap: MPSKTopicInfoMap,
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

        for (const options of this.consumerOptions) {
            await this.createConsumer(options);
        }
    }
    async stop(): Promise<void> {
        this.info('Stopping Kafka consumers...');
        // for (const [groupId, consumer] of this.consumers) {
        //     try {
        //         await consumer.disconnect();
        //         this.consumers.delete(groupId);
        //         this.info(`stop: [groupId:${groupId}] Consumer disconnected.`);
        //     } catch (error) {
        //         this.error(`stop: [groupId:${groupId}] Error:`, error);
        //     }
        // }
        // await this.producer.stop();
    }
    private async createConsumer(options: KafkaConsumerOptions): Promise<void> {
        const groupId = options.config.groupId;

        if (this.consumers.has(groupId)) {
            this.warn(`createConsumer: [groupId:${groupId}] Consumer already exists. Skipping.`);
            return;
        }

        try {
            const consumer = this.kafka.consumer(options.config);
            this.consumers.set(groupId, consumer);
            if(options.tag?.includes(CGW_TAG_PREFIX)){
                this.eventListener(consumer);
            }

            if(options.tag?.includes(MPSK_TAG_PREFIX)){
                this.mpskEventListener(consumer);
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

    private mpskEventListener(consumer: Consumer){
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
