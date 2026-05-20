import {BindingScope, config, inject, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import {EachMessagePayload} from "kafkajs";
import {DbDataSource} from '../../../datasources';
import {BaseLogger} from "../../../logging";
import {InfraTypeRepository, InfrastructureRepository, VenueRepository} from "../../../repositories";
import {kafka} from "../decorators";
import {KafkaConsumerOptions, MessageProcessor} from "../types";
import {extractKafkaPayload} from "../utils";
import {STATUS_MAPPING} from '../../../constants/string';
import {TipBindings, TipRestAPI} from '../../tip';


@injectable({scope: BindingScope.SINGLETON})
@kafka.consumerOption({
    topics: [KAFKA.TOPIC.INFRA_STATUS_TOPIC],
    config: {groupId: 'cloud-infra-status'},
    fromBeginning: true,
})
export class CloudInfraStatusProcessor extends BaseLogger implements MessageProcessor {
    constructor(
        @config() options: KafkaConsumerOptions,
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @repository(InfrastructureRepository)
        public infrastructureRepository: InfrastructureRepository,
        @inject('datasources.db')
        private DataSource: DbDataSource,
        @repository(InfraTypeRepository)
        public InfraTypeRepository: InfraTypeRepository,
        @inject(TipBindings.REST_API) public tipService: TipRestAPI,
    ) {
        super({method: 'msgproc', identifier: options?.config?.groupId || 'Kafka', log_level: 'error'})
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

                if (topic == KAFKA.TOPIC.INFRA_STATUS_TOPIC) {
                    switch (category) {
                        case KAFKA.CATEGORY.UPDATE_STATUS_INFRASTRUCTURE:
                            await this.updateInfrastructureStatus(data, id);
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

    async updateInfrastructureStatus(data: any, identityId: string = "unknown") {
        try {
            if(data.newStatus == data.oldStatus){
                return;
            }
            const infra = data;
            if (!infra.infraItemId) {
                return;
            }
            let requiredData = Util._objectWithProperties(infra, [
                "macAddress",
                "infraItemId",
                "oldStatus",
                "newStatus",
            ]);
            requiredData.updatedAt = new Date();


            const id = Util._objectWithProperties(infra, ["infraItemId"]);
            const updatedStatus = requiredData.newStatus.toUpperCase();

            let infrares: any = await this.infrastructureRepository.findOne({
                where: {infraItemId: id.infraItemId, isActive: true},
                fields: ["orgId", "macAddress", "status"],
            });
            if (!infrares) {
                return;
            }
            if (infrares.status != updatedStatus) {
                this.info(
                    `updateInfrastructureStatus: [${identityId}] Infra Service Required Data [ ${KAFKA.CATEGORY.UPDATE_STATUS_INFRASTRUCTURE
                    } ] : ${JSON.stringify(requiredData)}`
                );
            }


            if (updatedStatus == "DISCONNECTED") {
                await this.infrastructureRepository.updateAll(
                    {
                        status: STATUS_MAPPING[updatedStatus],
                        realInfra: true,
                        alarm: true,
                        updatedAt: new Date(),
                    },
                    {infraItemId: id.infraItemId, isActive: true}
                );
            } else {
                await this.infrastructureRepository.updateAll(
                    {
                        status: STATUS_MAPPING[updatedStatus],
                        realInfra: true,
                        alarm: false,
                        updatedAt: new Date(),
                    },
                    {infraItemId: id.infraItemId, isActive: true}
                );
            }

        } catch (e) {
            this.error(
                `updateInfrastructureStatus: [${identityId}] Infra Service Error [ ${KAFKA.CATEGORY.UPDATE_STATUS_INFRASTRUCTURE} ] : ${e}`
            );
        }
    }

}
