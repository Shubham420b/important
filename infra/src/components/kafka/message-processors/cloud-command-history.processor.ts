import {BindingScope, config, inject, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import {EachMessagePayload} from "kafkajs";
import {BaseLogger} from "../../../logging";
import {CommandHistoryRepository} from "../../../repositories";
import {kafka} from "../decorators";
import {KafkaConsumerOptions, MessageProcessor} from "../types";
import {extractKafkaPayload} from "../utils";
import {EntityBindings, EntityHandler} from '../../entity';
import {CommandHistoryBindings, CommandHistoryBroadcaster} from '../../command-history';


@injectable({scope: BindingScope.SINGLETON})
@kafka.consumerOption({
    topics: [KAFKA.TOPIC.CLOUD_COMMAND_HISTORY],
    config: {groupId: 'cloud-command-history'},
    fromBeginning: true,
})
export class CloudCommandHistoryProcessor extends BaseLogger implements MessageProcessor {
    constructor(
        @config() options: KafkaConsumerOptions,
        @repository(CommandHistoryRepository)
        public commandHistoryRepository: CommandHistoryRepository,
        @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
        @inject(CommandHistoryBindings.BROADCASTER) private broadcaster: CommandHistoryBroadcaster,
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

                if (topic == KAFKA.TOPIC.CLOUD_COMMAND_HISTORY) {
                    switch (category) {
                        case KAFKA.CATEGORY.COMMAND_HISTORY:
                            await this.createCommandHistory(data, id);
                            break;
                        case KAFKA.CATEGORY.UPDATE_COMMAND_HISTORY:
                            await this.updateCommandHistory(data, id);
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

    async updateCommandHistory(data: any, identityId: string = "unknown") {
        try {

            this.info(
                `updateCommandHistory: [${identityId}] ${KAFKA.CATEGORY.UPDATE_COMMAND_HISTORY
                } Kafka Topic Subscribed in Infra Service Data [ ${KAFKA.CATEGORY.UPDATE_COMMAND_HISTORY
                } ] : ${JSON.stringify(data)}`
            );

            var requiredData = Util._objectWithProperties(data, [
                "macAddress",
                "status",
                "result",
                "uuid",
                "completedAt",
                "executedAt",
                "infraItemId"
            ]);

            if(requiredData.result){
                let res = await this.entityHandler.parseResult(requiredData.result, requiredData.uuid);

                this.info(`updateCommandHistory: [${identityId}] Parse Result Response [ ${KAFKA.CATEGORY.UPDATE_COMMAND_HISTORY} ] : ${JSON.stringify(res)}`)

                requiredData.result = res.data.result;
                requiredData.statusDetails = res.data.error;
            }

            const maxRetries = 5;
            const baseDelay = 100; // milliseconds
            let existingRecord = null;

            for (let attempt = 0; attempt < maxRetries; attempt++) {
                existingRecord = await this.commandHistoryRepository.findOne({
                    where: {
                        infraItemId: requiredData.infraItemId,
                        macAddress: requiredData.macAddress,
                        uuid: requiredData.uuid
                    }
                });

                if (existingRecord) {
                    this.debug(`updateCommandHistory: [${identityId}] Record found on attempt ${attempt + 1}`);
                    break;
                }

                if (attempt < maxRetries - 1) {
                    const delay = Math.min(baseDelay * Math.pow(2, attempt), 2000); // 100ms, 200ms, 400ms, 800ms, 1600ms
                    this.debug(`updateCommandHistory: [${identityId}] Record not found, retrying in ${delay}ms (attempt ${attempt + 1}/${maxRetries})`);
                    await new Promise(resolve => setTimeout(resolve, delay));
                }
            }

            if (!existingRecord) {
                this.warn(`updateCommandHistory: [${identityId}] Record not found after ${maxRetries} attempts. Create message may not have been processed yet.`);
            }

            const response = await this.commandHistoryRepository.updateAll(
                requiredData,
                {
                    infraItemId: requiredData.infraItemId,
                    macAddress: requiredData.macAddress,
                    uuid: requiredData.uuid
                }
            );
            this.debug(
                `updateCommandHistory: [${identityId}] Infra Service Response [ ${KAFKA.CATEGORY.UPDATE_COMMAND_HISTORY
                } ] : ${JSON.stringify(response)}`
            );

            if (existingRecord) {
                await this.broadcaster.broadcast({...existingRecord, ...requiredData}, identityId);
            } else if (response?.count && response.count > 0) {
                // Race: create message landed during our retry wait. The row
                // exists now even though pre-fetch couldn't find it — re-query
                // and broadcast so WS clients don't miss this update.
                await this.broadcaster.broadcastByKey({
                    infraItemId: requiredData.infraItemId,
                    macAddress: requiredData.macAddress,
                    uuid: requiredData.uuid,
                }, identityId);
            }

            return response;

        } catch (e) {
            this.error(
                `updateCommandHistory: [${identityId}] Infra Service Error [ ${KAFKA.CATEGORY.UPDATE_COMMAND_HISTORY} ] : ${e}`
            );
        }
    }

    async createCommandHistory(data: any, identityId: string = "unknown") {
        try {

            this.info(
                `createCommandHistory: [${identityId}] ${KAFKA.CATEGORY.COMMAND_HISTORY
                } Kafka Topic Subscribed in Infra Service Data [ ${KAFKA.CATEGORY.COMMAND_HISTORY
                } ] : ${JSON.stringify(data)}`
            );

            var requiredData = Util._objectWithProperties(data, [
                "macAddress",
                "status",
                "payload",
                "result",
                "email",
                "userName",
                "identityId",
                "commandName",
                "createdAt",
                "uuid",
                "completedAt",
                "executedAt",
                "infraItemId",
                "orgId",
                "venueId",
            ]);

            if(requiredData.identityId?.includes("LAMBDA") || requiredData.identityId?.includes("CAPABILITIES")) {
                requiredData.email = requiredData.identityId;
                requiredData.userName = requiredData.identityId;
            } else if(requiredData.identityId && (!requiredData.email || !requiredData.userName)){

                try {

                    const res = await this.entityHandler.getIdentityInfo(requiredData.identityId);

                    this.info(
                        `createCommandHistory: [${identityId}] ${KAFKA.CATEGORY.COMMAND_HISTORY
                        } Fetching identity info in Infra Service Data [ ${KAFKA.CATEGORY.COMMAND_HISTORY
                        } ] : ${JSON.stringify(res)}`
                    );

                    if (res.email !== "" && res.userName !== "") {
                        requiredData.email = res.email;
                        requiredData.userName = res.userName;
                    } else {
                        this.warn(`createCommandHistory: [${identityId}] No identity info found for ${requiredData.identityId}`);
                    }

                } catch (e) {

                    this.error(`createCommandHistory: [${identityId}] Error in getting identity info`, e);
                }
            }


            requiredData.ingestionTimeStamp = new Date().toISOString();

            let res = await this.entityHandler.parseResult(requiredData.result, requiredData.commandName);

            requiredData.result = res.data.result;
            requiredData.statusDetails = res.data.error;

            const response = await this.commandHistoryRepository.create(requiredData);
            this.debug(
                `createCommandHistory: [${identityId}] Infra Service Response [ ${KAFKA.CATEGORY.COMMAND_HISTORY
                } ] : ${JSON.stringify(response)}`
            );

            await this.broadcaster.broadcast(response, identityId);

            return response;

        } catch (e) {
            this.error(
                `createCommandHistory: [${identityId}] Infra Service Error [ ${KAFKA.CATEGORY.COMMAND_HISTORY} ] : ${e}`
            );
        }
    }

}
