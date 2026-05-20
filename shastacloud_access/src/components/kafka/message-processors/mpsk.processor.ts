import {ApplicationMetadata, BindingScope, config, CoreBindings, inject, injectable} from "@loopback/core";
import {KafkaConsumerOptions, MessageProcessor} from "../types";
import {EachMessagePayload} from "kafkajs";
import {BaseLogger} from "../../../logging";
import {kafka} from "../decorators";
import {MPSKBindings, MPSKResponseHandler} from "../../mpsk";

@injectable({scope: BindingScope.SINGLETON})
@kafka.consumerOption({
    topics: [KAFKA.TOPIC.MPSK_RES],
    config: {groupId: 'mpsk-cloud'},
    fromBeginning: false,
    tag: 'mpsk_',
    useRandomGroupId: true
})
export class MPSKProcessor extends BaseLogger implements MessageProcessor {
    constructor(
        @config() options: KafkaConsumerOptions,
        @inject(CoreBindings.APPLICATION_METADATA) private appMetadata: ApplicationMetadata,
        @inject(MPSKBindings.MPSK_RES_HANDLER) private mpskResHandler: MPSKResponseHandler,
    ) {
        super({method: 'msgproc', identifier: options?.config?.groupId || 'Kafka'})
    }

    async process({topic, partition, message}: EachMessagePayload): Promise<void> {
        try {
            const messageValue = message.value?.toString();
            this.debug(`process: [topic: ${topic}] [partition: ${partition}] ${messageValue}`);
            if (messageValue) {
                const response = JSON.parse(messageValue) || {};
                await this.mpskResHandler.handler({topic, partition, response_str: messageValue});
            }
        }
        catch (e) {
            this.error(`process: [topic: ${topic}] Error processing message: `, e);
        }
    }
}
