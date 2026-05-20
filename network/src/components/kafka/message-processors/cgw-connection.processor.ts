import {BindingScope, config, inject, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import {EachMessagePayload} from "kafkajs";
import {BaseLogger} from "../../../logging";
import {InfraTypeRepository, InfrastructureRepository, VenueRepository} from "../../../repositories";
import {kafka} from "../decorators";
import {KafkaConsumerOptions, MessageProcessor} from "../types";
import {extractKafkaPayload} from "../utils";
import {TipBindings, TipRestAPI} from '../../tip';
import {CGW_TYPE} from '../../cgw';
import {InfraProcessingService} from '../../../services';
import {APIClient, APIClientBindings} from '../..';


@injectable({scope: BindingScope.SINGLETON})
@kafka.consumerOption({
  topics: [KAFKA.TOPIC.DISCONNECTION],
  config: {groupId: 'cgw-connection'},
  fromBeginning: false,
  tag: 'cgw-cnc',
  useRandomGroupId: false
})
export class CGWConnectionProcessor extends BaseLogger implements MessageProcessor {
  constructor(
    @config() options: KafkaConsumerOptions,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @inject("services.infraprocessing-service") private infraProcessing: InfraProcessingService,
    @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
    @inject(TipBindings.REST_API) public tipService: TipRestAPI,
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
      this.info(`connection process: [topic: ${JSON.stringify(topic)}] ${JSON.stringify(message)}`);
      const messageValue = message.value?.toString();
      this.debug(`process: [topic: ${topic}] ${messageValue}`);
      if (messageValue) {
        let {raw_data, data}:any = extractKafkaPayload(topic, messageValue)

        if(raw_data?.type === CGW_TYPE.CAPABILITIES) {
          if(raw_data?.changes && raw_data?.changes.length > 0){

            raw_data.changes.map((change:any) => {
              if(change.changed === "uuid"){

                let infraData = {
                  siteId: raw_data?.infra_group_id,
                  macAddress: raw_data?.infra_group_infra.split("-").join("")
                }

                this.updateInfrastructureConfiguration(infraData);
              }
            })

          }
        }

      }
    }
    catch (e) {
      this.error(`process: [topic: ${topic}] Error processing message: `, e);
    }
  }

  private async updateInfrastructureConfiguration(data: any) {
    try {

      this.info(`updateInfrastructureConfiguration: macAddress:${data.macAddress} Data ${JSON.stringify(data)}`);


      var infraData:any = await this.infrastructureRepository.findOne({where: {macAddress: data.macAddress, isActive:true}});

      if(infraData){

        const venueData = await this.venueRepository.findOne({where: {venueId: infraData.venueId, isActive: true, siteId: data.siteId}});

        const updatePending = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.FIRMWARE_URL}/firmware/upgrade/infra/${infraData?.infraItemId}`});

        this.info(`updateInfrastructureConfiguration: macAddress:${data.macAddress} updatePending ${JSON.stringify(updatePending)}`);

        infraData.updatePending = updatePending;

        if(venueData){

          let category = await global.infraTypeCache.getCategory(infraData.infraTypeId);

          this.infraProcessing.updateInfrastructureConfiguration([infraData], "CAPABILITIES", category, "CAPABILITIES");

        }
      }


    } catch (e) {
      this.error(
        `updateInfrastructureConfiguration: [${data.macAddress}] Connection Error [ ${KAFKA.TOPIC.DISCONNECTION} ] : ${e}`
      );
    }
  }

}
