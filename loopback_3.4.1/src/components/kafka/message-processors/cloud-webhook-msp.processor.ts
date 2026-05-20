import { BindingScope, config, inject, injectable } from "@loopback/core";
import { KafkaConsumerOptions, MessageProcessor } from "../types";
import { EachMessagePayload } from "kafkajs";
import { BaseLogger } from "../../../logging";
import { kafka } from "../decorators";
import { extractKafkaPayload } from "../utils";
import { WebhookHandler, WebhookBindings } from "../../webhook";

@injectable({ scope: BindingScope.SINGLETON })
@kafka.consumerOption({
    topics: [KAFKA.TOPIC.WEBHOOK_MSP_TOPIC],
    config: { groupId: 'cloud-webhook-msp' },
    fromBeginning: true,
    maxConsumer:1,
    tag: 'cloud-webhook-msp'
})
export class CloudWebhookMSPProcessor extends BaseLogger implements MessageProcessor {

    constructor(
        @config() options: KafkaConsumerOptions,
        @inject(WebhookBindings.WEBHOOK_HANDLER) private webhookHandler: WebhookHandler,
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

                await this.webhookHandler.sendWebhook(data);
            }
        }
        catch (e) {
            this.error(`process: [topic: ${topic}] Error processing message: `, e);
        }
    }
      
}