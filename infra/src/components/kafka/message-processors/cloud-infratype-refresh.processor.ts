import {BindingScope, config, inject, injectable} from "@loopback/core";
import {EachMessagePayload} from "kafkajs";
import {BaseLogger} from "../../../logging";
import {kafka} from "../decorators";
import {KafkaConsumerOptions, MessageProcessor} from "../types";
import {extractKafkaPayload} from "../utils";
import {CacheBindings, InfraModelCache} from '../../cache';


@injectable({scope: BindingScope.SINGLETON})
@kafka.consumerOption({
    topics: [KAFKA.TOPIC.INFRA_TYPE_REFRESH_TOPIC],
    config: {groupId: 'cloud-infratype-refresh'},
    fromBeginning: false,
    useRandomGroupId: true
})
export class CloudInfraTypeRefreshProcessor extends BaseLogger implements MessageProcessor {
    constructor(
        @config() options: KafkaConsumerOptions,
        @inject(CacheBindings.INFRA_MODEL_CACHE) private infraModelCache: InfraModelCache,

    ) {
        super({method: 'msgproc', identifier: options?.config?.groupId || 'Kafka'})
    }

    /**
     * Processes each Kafka message payload.
     *
     * @param payload - The Kafka message payload containing the message value.
     * @returns A Promise that resolves when the message processing is complete.
     */
    async process({topic, message}: EachMessagePayload): Promise<void> {
        try {
            const messageValue = message.value?.toString();
            if (messageValue) {
                let {id, category, raw_data, data} = extractKafkaPayload(topic, messageValue)
                this.debug(`process: [${id}] travel_time:${Date.now() - parseInt(message.timestamp)}ms, topic: ${topic}, message: ${messageValue}`);

                if (topic == KAFKA.TOPIC.INFRA_TYPE_REFRESH_TOPIC) {
                    switch (category) {
                        case KAFKA.CATEGORY.REFRESH_INFRATYPE:
                            await this.infraModelCache.reset();
                            break;
                        default:
                    }
                }

            }
        }
        catch (e) {
            this.error(`process: [topic: ${topic}] Error processing message: `, e);
        }
    }
}
