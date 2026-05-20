import {ApplicationMetadata, BindingScope, config, CoreBindings, inject, injectable} from "@loopback/core";
import {KafkaConsumerOptions, MessageProcessor} from "../types";
import {EachMessagePayload} from "kafkajs";
import {BaseLogger} from "../../../logging";
import {kafka} from "../decorators";
import {CGWBindings, CGWResponseHandler} from "../../cgw";


@injectable({scope: BindingScope.SINGLETON})
@kafka.consumerOption({
    topics: [KAFKA.TOPIC.CGW_CNC_RES],
    config: {groupId: 'cgw-cnc'},
    fromBeginning: false,
    tag: 'cgw-cnc',
    useRandomGroupId: false
})
export class CGWCncProcessor extends BaseLogger implements MessageProcessor {
    constructor(
        @config() options: KafkaConsumerOptions,
        @inject(CoreBindings.APPLICATION_METADATA) private appMetadata: ApplicationMetadata,
        @inject(CGWBindings.CGW_RES_HANDLER) private cgwResHandler: CGWResponseHandler,
    ) {
        super({method: 'msgproc', identifier: options?.config?.groupId || 'Kafka'})
    }

    async process({topic, partition, message}: EachMessagePayload): Promise<void> {
        try {
            const messageValue = message.value?.toString();
            this.debug(`process: [topic: ${topic}] [partition: ${partition}] ${messageValue}`);
            if (messageValue) {
                const response = JSON.parse(messageValue) || {};
                const consumer_metadata = response.consumer_metadata || {};
                if (consumer_metadata && consumer_metadata?.sender_id && consumer_metadata?.sender_id?.includes(this.appMetadata.name)) {
                    await this.cgwResHandler.handler({topic, partition, consumer_metadata, response_str: messageValue})
                }
            }
        }
        catch (e) {
            this.error(`process: [topic: ${topic}] Error processing message: `, e);
        }
    }
}
