import {BindingScope, config, inject, injectable} from "@loopback/core";
import {EachMessagePayload} from "kafkajs";
import {BaseLogger} from "../../../logging";
import {kafka} from "../decorators";
import {KafkaConsumerOptions, MessageProcessor} from "../types";
import {extractKafkaPayload} from "../utils";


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
                            this.updateInfraTypeCache(data, id);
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

    async updateInfraTypeCache(data: any, identityId: string = "unknown") {
        try {

            this.info(
                `updateInfraTypeCache: [${identityId}] ${KAFKA.CATEGORY.REFRESH_INFRATYPE
                } Kafka Topic Subscribed in Infra Service Data [ ${KAFKA.CATEGORY.REFRESH_INFRATYPE
                } ] : ${JSON.stringify(data)}`
            );


            let requiredData = Util._objectWithProperties(data, [
                "infraTypeId",
                "infraType",
                "lanPort",
                "uplinkPort",
                "usbPort",
                "ports",
                "infraCategory",
                "bands",
                "tipDeviceType",
              ]);

            this.info(
                `updateInfraTypeCache: [${identityId}] InfraType Data [ ${
                  KAFKA.CATEGORY.REFRESH_INFRATYPE
                } ] : ${JSON.stringify(requiredData)}`
              );

            var refreshCache = await global.infraTypeCache.init();

        } catch (e) {
            this.error(
                `updateInfraTypeCache: [${identityId}] Infra Service Error [ ${KAFKA.CATEGORY.REFRESH_INFRATYPE} ] : ${e}`
            );
        }
    }

}
