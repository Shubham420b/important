import { ApplicationMetadata, BindingScope, ContextTags, CoreBindings, inject, injectable } from "@loopback/core";
import { KafkaProducer } from "../types";
import { KafkaBindings } from "../keys";
import { BaseLogger } from "../../../logging";
import { Message, ProducerRecord, TopicMessages } from "kafkajs";

@injectable({
    scope: BindingScope.SINGLETON,
    tags: { [ContextTags.KEY]: KafkaBindings.PRODUCER_HANDLER },
})
/**
 * A service class responsible for handling Kafka producer operations.
 * It extends the BaseLogger class for logging purposes.
 */
export class KafkaProducerHandler extends BaseLogger {
    constructor(@inject(KafkaBindings.PRODUCER) private producer: KafkaProducer,
        @inject(CoreBindings.APPLICATION_METADATA) private appMetadata: ApplicationMetadata,
    ) {
        super({ method: 'kafkaproducer', identifier: appMetadata.name + '-' + process.env.NODE_ENV })
    }

    /**
     * Sends a message to the specified Kafka topic.
     *
     * @param topic - The Kafka topic to send the message to.
     * @param identityId - The identifier of the sender.
     * @param message - The message to be sent.
     *
     * @returns {Promise<void>} - A promise that resolves when the message is sent successfully.
     *
     * @throws Will print an error if the message sending fails.
     */
    send(topic: string, identityId: string, messages: Message[]): Promise<void> {
        return new Promise<void>(async (resolve, _) => {
            try {
                await this.producer.send({
                    topic: topic,
                    messages: messages,
                });
                this.info(`send: [${identityId}] Successfully sent, topic:${topic} message: ${messages[0].value} `);
                resolve();
            } catch (e) {
                this.error(`send: [${identityId}] topic:${topic} Error:`, e);
                resolve();
            }
        })
    }
    sendBatch(identityId: string, topicMessages: TopicMessages[]): Promise<void> {
        return new Promise<void>(async (resolve, _) => {
            try {
                await this.producer.sendBatch({ topicMessages });
                this.info(`send: [${identityId}] Successfully sent message:`, JSON.stringify(topicMessages));
                resolve();
            } catch (e) {
                this.error(`send: [${identityId}] Error:`, e);
                resolve();
            }
        })
    }
}
