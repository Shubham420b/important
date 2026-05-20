import { BindingScope, config, inject, injectable } from "@loopback/core";
import { KafkaConsumerOptions, MessageProcessor } from "../types";
import { EachMessagePayload } from "kafkajs";
import { BaseLogger } from "../../../logging";
import { kafka } from "../decorators";
import { extractKafkaPayload } from "../utils";
import { KafkaProducerHandler,KafkaBindings } from "../../kafka";

@injectable({ scope: BindingScope.SINGLETON })
@kafka.consumerOption({
    topics: [KAFKA.TOPIC.WEBHOOK_TOPIC],
    config: { groupId: 'cloud-webhook' },
    fromBeginning: true,
    maxConsumer:2
})
export class CloudWebhookProcessor extends BaseLogger implements MessageProcessor {
    private cacheLoadLock: Map<number, Promise<any>> = new Map();

    constructor(
        @config() options: KafkaConsumerOptions,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producerHandler: KafkaProducerHandler,
        ) {
        super({ method: 'msgproc', identifier: options?.config?.groupId || 'Kafka' })
    }

    /**
     * Processes each Kafka message payload.
     *
     * @param payload - The Kafka message payload containing the message value.
     * @returns A Promise that resolves when the message processing is complete.
     */
    async process({ topic, message }: EachMessagePayload): Promise<void> {
        try {
            const messageValue = message.value?.toString();
            if (messageValue) {
                let { id, category, raw_data, data } = extractKafkaPayload(topic, messageValue)
                this.debug(`process: [${id}] travel_time:${Date.now() - parseInt(message.timestamp)}ms, topic: ${topic}, message: ${messageValue}`);

                if (topic == KAFKA.TOPIC.WEBHOOK_TOPIC) {
                    switch (category) {
                        case KAFKA.CATEGORY.SEND_WEBHOOK:
                            if(data?.msp_id){
                                await this.producerHandler.send(KAFKA.TOPIC.WEBHOOK_TOPIC+'_'+data?.msp_id, id,[message]);
                            }
                            break;
                        default:
                            this.debug(`process: [${id}] No category found: ${category}`);
                    }
                }

            }
        }
        catch (e) {
            this.error(`process: [topic: ${topic}] Error processing message: `, e);
        }
    }


      
}