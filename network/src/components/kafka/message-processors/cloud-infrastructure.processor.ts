import {BindingScope, config, inject, injectable} from "@loopback/core";
import {KafkaConsumerOptions, MessageProcessor} from "../types";
import {EachMessagePayload} from "kafkajs";
import {BaseLogger} from "../../../logging";
import {kafka} from "../decorators";
import {extractKafkaPayload} from "../utils";
import {FailedOperationRepository, InfraNetworkRepository, InfraPasswordRepository, InfraTypeRepository, InfrastructureRepository, InheritRepository, VenueRepository} from "../../../repositories";
import {repository} from "@loopback/repository";
import PromisePool from "@supercharge/promise-pool";
import {isEqual} from 'lodash';
import {switchGoldenConfiguration, goldenConfiguration, CATEGORY_AP, CATEGORY_SWITCH} from '../../../constants';
import {ProfileService, BackProcessingService, ConfigAuditService, InfraFunctionService} from '../../../services';
import {STATUS_MAPPING} from '../../../constants/string';


@injectable({scope: BindingScope.SINGLETON})
@kafka.consumerOption({
  topics: [KAFKA.TOPIC.INFRASTRUCTURE_TOPIC],
  config: {groupId: 'cloud-infrastructure'},
  fromBeginning: true,
})
export class CloudInfrastructureProcessor extends BaseLogger implements MessageProcessor {
  constructor(
    @config() options: KafkaConsumerOptions,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(InfraTypeRepository)
    public infraTypeRepository: InfraTypeRepository,
    @repository(InheritRepository)
    public inheritRepository: InheritRepository,
    @repository(InfraNetworkRepository)
    public infraNetworkRepository: InfraNetworkRepository,
    @repository(InfraPasswordRepository)
    public infraPasswordRepository: InfraPasswordRepository,
    @repository(FailedOperationRepository)
    public failedOperationRepository: FailedOperationRepository,
    @inject("services.function-service") private infraFunction: InfraFunctionService,
    @inject("services.profile-service")
    private profileService: ProfileService,
    @inject("services.backprocessing-service")
    private backProcessing: BackProcessingService,
    @inject("services.configaudit-service")
    private configService: ConfigAuditService,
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

        if (topic == KAFKA.TOPIC.INFRASTRUCTURE_TOPIC) {
          switch (category) {
            case KAFKA.CATEGORY.CREATE_INFRASTRUCTURE:
             await this.createInfrastructure(data, id);
              break;
            case KAFKA.CATEGORY.UPDATE_INFRASTRUCTURE:
             await this.updateInfrastructure(data, id);
              break;
            case KAFKA.CATEGORY.DELETE_INFRASTRUCTURE:
             await this.deleteInfrastructure(data, id);
              break;
            case KAFKA.CATEGORY.CREATE_INFRATYPE:
             await this.createInfraType(data, id);
              break;
            case KAFKA.CATEGORY.UPDATE_INFRATYPE:
             await this.updateInfraType(data, id);
              break;
            case KAFKA.CATEGORY.DELETE_INFRATYPE:
             await this.deleteInfraType(data, id);
              break;
            case KAFKA.CATEGORY.CONFIG_PUSH_INFRASTRUCTURE:
              await this.configPushInfrastructure(data, id);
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

  private async configPushInfrastructure(data: any, identityId: string = "unknown") {
    try {

      this.info(
        `configPushInfrastructure: [${identityId}] Data [ ${
          KAFKA.CATEGORY.CONFIG_PUSH_INFRASTRUCTURE
        } ] : ${JSON.stringify(data)}`
      );

      const requiredData = Util._objectWithProperties(data, [
        "infraItemId",
        "macAddress",
        "venueId",
        "infraCategory"
      ]);

      const fetchData = await Promise.all([
        this.infrastructureRepository.findOne({
          where: {
            infraItemId: requiredData.infraItemId,
            macAddress: requiredData.macAddress,
            venueId: requiredData.venueId,
            isActive: true,
          },
        }),
        this.venueRepository.findOne({
          where:{
            venueId: requiredData.venueId,
            isActive: true,
          }
        })
      ])

      if(fetchData[0] && fetchData[1]){

        const differences = await this.configService.compareGatewayConfig(fetchData[0].macAddress, fetchData[0].configuration);

        if (differences && differences.length > 0) {

          this.info(
            `Difference: ${JSON.stringify(differences)}`
          );

          if (requiredData.venueId && requiredData.infraCategory == 1) {

            this.backProcessing.buildInfraConfig(
              [fetchData[0]],
              fetchData[1],
              identityId
            );
          } else if (requiredData.infraCategory == 2) {
            this.backProcessing.buildSwitchConfig(
              [fetchData[0]],
              fetchData[1],
              identityId
            );

          }
        }
      }




    } catch (e) {
      this.error(
        `configPushInfrastructure: [${identityId}] infraItemId:${data.infraItemId} macAddress:${data.macAddress} error[${KAFKA.CATEGORY.CONFIG_PUSH_INFRASTRUCTURE}]: ${e}`
      );
    }
  }

  private async _createInfrastructure(data: any, identityId: string = "unknown") {
    const _infraItemId = data['infraItemId']
    try {
      const infra = data;

      this.info(
        `createInfrastructure: [${identityId}] [infraItemId: ${_infraItemId}] Data [ ${
          KAFKA.CATEGORY.CREATE_INFRASTRUCTURE
        } ] : ${JSON.stringify(data)}`
      );

      const requiredData = Util._objectWithProperties(infra, [
        "infraItemId",
        "infraDisplayName",
        "venueId",
        "macAddress",
        "orgId",
        "infraTypeId",
        "status",
        "infraCategory"
      ]);

      const isShell = requiredData?.macAddress ? false : true;
      const hasMapping = infra?.mapping && typeof infra.mapping === 'object';

      if(!isShell){
        // remove the existing infrastructure with the macAddress if it exists
        const removeInfra = this.infrastructureRepository.updateAll(
          { isActive: false },
          { macAddress: requiredData.macAddress, isActive: true , infraItemId: {nin :[requiredData.infraItemId]} }
        );
        this.info(
          `createInfrastructure: [${identityId}] [infraItemId: ${_infraItemId}] Deleting the existing infra [ ${
            KAFKA.CATEGORY.CREATE_INFRASTRUCTURE
          } ] : ${JSON.stringify(removeInfra)}`
        );
      }

      const category = Util._objectWithProperties(infra, ["infraCategory"]);

      requiredData.status = STATUS_MAPPING[requiredData.status] || requiredData.status;

      let goldenInfrastructureConfiguration: any;

      if (category.infraCategory == 2) {
        goldenInfrastructureConfiguration = JSON.parse(
          JSON.stringify(switchGoldenConfiguration)
        );
      }

      if (category.infraCategory == 1) {
        goldenInfrastructureConfiguration = JSON.parse(
          JSON.stringify(goldenConfiguration)
        );
      }

      let createData = {
        infraItemId: requiredData.infraItemId,
        infraDisplayName: requiredData.infraDisplayName,
        venueId: requiredData.venueId,
        macAddress: requiredData.macAddress,
        orgId: requiredData.orgId,
        infraTypeId: requiredData.infraTypeId,
        configuration: goldenInfrastructureConfiguration,
        status: requiredData.status,
        infraCategory: requiredData.infraCategory,
      };
      this.info(
        `createInfrastructure: [${identityId}] [infraItemId: ${_infraItemId}] Required Data [ ${
          KAFKA.CATEGORY.CREATE_INFRASTRUCTURE
        } ] : ${JSON.stringify(createData)}`
      );

      var response = await this.infrastructureRepository.create(createData);

      this.info(
        `createInfrastructure: [${identityId}] [infraItemId: ${_infraItemId}] Response [ ${
          KAFKA.CATEGORY.CREATE_INFRASTRUCTURE
        } ] : ${JSON.stringify(response)}`
      );

      await this.infraFunction.createRandomPassword(response.infraItemId,1);
      await this.infraFunction.createRandomPassword(response.infraItemId,2);

      // Handle shell infrastructure mapping
      if (isShell && hasMapping) {
        response = await this.backProcessing.processShellInfrastructureMapping(response, infra.mapping, identityId);
      } else {
        await this.backProcessing.inheritDataCreator(requiredData, category.infraCategory, identityId);
      }


      const ven = await this.venueRepository.findOne({
        where: {
          venueId: requiredData.venueId,
          isActive: true,
          orgId: requiredData.orgId,
        },
      });

      if(ven){
        if (requiredData.venueId && category.infraCategory == 1) {
          this.backProcessing.buildInfraConfig(
            [response],
            ven,
            identityId,
            !isShell
          );
        } else if (category.infraCategory == 2) {
          this.backProcessing.buildSwitchConfig(
            [response],
            ven,
            identityId,
            !isShell
          );

        }
      }


    } catch (e) {
      this.error(
        `createInfrastructure: [${identityId}] [infraItemId: ${_infraItemId}] error[${KAFKA.CATEGORY.CREATE_INFRASTRUCTURE}]: ${e}`
      );
    }
  }

  async createInfrastructure(data: any, identityId: string = 'unknown') {
    try {
      data = Array.isArray(data) ? data : [data];
      if (data?.length)
        await PromisePool.withConcurrency(Math.min(10, data.length))
          .for(data)
          .process(async (item: any) => {
            await this._createInfrastructure(item, identityId)
          })
    } catch (e) {
      this.error(`createInfrastructure: [${identityId}] :`, e);
    }
  }

  private async _updateInfrastructure(data: any, identityId: string = "unknown") {
    const _infraItemId = data['infraItemId']
    try {
      const infra = data;
      this.info(
        `updateInfrastructure: [${identityId}] [infraItemId: ${_infraItemId}] Data [ ${KAFKA.CATEGORY.UPDATE_INFRASTRUCTURE} ] : ${JSON.stringify(data)}`
      );

      let updateFields = ["infraItemId", "infraDisplayName", "venueId", "macAddress", "orgId", "enabled", 'status']
      let requiredData = Util._objectWithoutUndefined(Util._objectWithProperties(infra, updateFields), updateFields);

      requiredData.updatedAt = new Date();

      if(requiredData?.status){
        requiredData.status = STATUS_MAPPING[requiredData.status] || requiredData.status;
      }

      const prevData = await this.infrastructureRepository.findOne({
        where: { infraItemId: requiredData.infraItemId, isActive: true },
      });

      if (!prevData) {
        return;
      }

      const infraTypeData = await global.infraTypeCache.get(
        prevData?.infraTypeId
      );

      this.info(
        `updateInfrastructure: [${identityId}] [infraItemId: ${_infraItemId}] Previous Data [ ${
          KAFKA.CATEGORY.UPDATE_INFRASTRUCTURE
        } ] : ${JSON.stringify(prevData)}`
      );

      const response = await this.infrastructureRepository.updateById(
        requiredData.infraItemId,
        requiredData
      );

      const afterData = await this.infrastructureRepository.findOne({
        where: { infraItemId: requiredData.infraItemId, isActive: true },
      });

      this.info(
        `updateInfrastructure: [${identityId}] [infraItemId: ${_infraItemId}] After Data [ ${
          KAFKA.CATEGORY.UPDATE_INFRASTRUCTURE
        } ] : ${JSON.stringify(afterData)}`
      );

      let pushVenueConfig = (prevData?.infraDisplayName !== afterData?.infraDisplayName || (afterData?.enabled !== prevData?.enabled && afterData?.enabled === true)) ? false:true;

      if (prevData?.venueId !== afterData?.venueId || prevData?.infraDisplayName !== afterData?.infraDisplayName || (afterData?.enabled)) {
        const ven = await this.venueRepository.findOne({
          where: {
            venueId: requiredData.venueId,
            isActive: true,
            orgId: requiredData.orgId,
          },
        });

        this.info(
          `updateInfrastructure: [${identityId}] [infraItemId: ${_infraItemId}] Venue Data [ ${
            KAFKA.CATEGORY.UPDATE_INFRASTRUCTURE
          } ] : ${JSON.stringify(ven)}`
        );

        const failedOps = await this.failedOperationRepository.deleteAll({
          infraItemId: requiredData.infraItemId,
        });

        if (infraTypeData.infraCategory == 1 && afterData?.enabled && afterData?.customConfig==false) {
          this.backProcessing.buildInfraConfig(
            [afterData],
            ven,
            identityId,
            pushVenueConfig
          );
        } else if (infraTypeData.infraCategory == 2 && afterData?.enabled && afterData?.customConfig==false) {
          this.backProcessing.buildSwitchConfig(
            [afterData],
            ven,
            identityId,
            pushVenueConfig
          );
        }
      }

      this.info(
        `updateInfrastructure: [${identityId}] [infraItemId: ${_infraItemId}] Response [ ${
          KAFKA.CATEGORY.UPDATE_INFRASTRUCTURE
        } ] : ${JSON.stringify(afterData)}`
      );
    } catch (e) {
      this.error(
        `updateInfrastructure: [${identityId}] [infraItemId: ${_infraItemId}] error[${KAFKA.CATEGORY.UPDATE_INFRASTRUCTURE}]: ${e}`
      );
    }
  }

  async updateInfrastructure(data: any, identityId: string = 'unknown') {
    try {
      data = Array.isArray(data) ? data : [data];
      if (data?.length)
        await PromisePool.withConcurrency(Math.min(10, data.length))
          .for(data)
          .process(async (item: any) => {
            await this._updateInfrastructure(item, identityId)
          })
    } catch (e) {
      this.error(`updateInfrastructure: [${identityId}] :`, e);
    }
  }

  private async _deleteInfrastructure(data: any, identityId: string = "unknown") {
    const _infraItemId = data['infraItemId']
    try {
      this.info(
        `deleteInfrastructure: [${identityId}] [infraItemId: ${_infraItemId}] data[${KAFKA.CATEGORY.DELETE_INFRASTRUCTURE}]: ${JSON.stringify(data)}`
      );
      let requiredData = Util._objectWithProperties(data, ['infraItemId', 'macAddress', 'vwhVenueId', 'vwhOrgId'])


      if ((requiredData?.vwhVenueId != null && requiredData?.vwhVenueId != undefined) && (requiredData?.vwhOrgId != null && requiredData?.vwhOrgId != undefined)) {

        await this.infrastructureRepository.updateById(_infraItemId, {venueId: requiredData?.vwhVenueId, orgId: requiredData?.vwhOrgId});

        this.debug(`deleteInfrastructure: [${identityId}] [infraItem:${_infraItemId}] moved infra to virtual warehouse`);

        const afterData = await this.infrastructureRepository.findOne({
          where: { infraItemId: _infraItemId, isActive: true },
        });

        const ven = await this.venueRepository.findOne({
          where: {
            venueId: requiredData?.vwhVenueId,
            isActive: true,
            orgId: requiredData?.vwhOrgId,
          },
        });

        let apTypes = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);
        let switchTypes = await global.infraTypeCache.getInfraTypes(CATEGORY_SWITCH);

        if (apTypes?.includes(afterData?.infraTypeId)) {
          this.backProcessing.buildInfraConfig(
            [afterData],
            ven,
            identityId
          );
        } else if (switchTypes?.includes(afterData?.infraTypeId)) {
          this.backProcessing.buildSwitchConfig(
            [afterData],
            ven,
            identityId
          );
        }


      } else {

        this.debug(`deleteInfrastructure: [${identityId}][infraItem:${_infraItemId}] soft deleted infra`);

        const response = await this.infrastructureRepository.updateById(
          _infraItemId,
          {isActive: false}
        );

        await Promise.all([
          this.failedOperationRepository.deleteAll({
            infraItemId: _infraItemId,
          }),
          this.inheritRepository.deleteAll({
            infraItemId: _infraItemId,
          }),
          this.infraNetworkRepository.deleteAll({
            infraItemId: _infraItemId,
          }),
          this.infraPasswordRepository.updateAll(
            {isActive: false},
            {infraItemId: _infraItemId}
          ),
        ]);

        this.info(
          `deleteInfrastructure: [${identityId}] [infraItemId: ${_infraItemId}] Response [ ${
            KAFKA.CATEGORY.DELETE_INFRASTRUCTURE
          } ] : ${JSON.stringify(response)}`
        );
      }
    } catch (e) {
      this.error(
        `deleteInfrastructure: [${identityId}] [infraItemId: ${_infraItemId}] error[${KAFKA.CATEGORY.DELETE_INFRASTRUCTURE}]: ${e}`
      );
    }
  }

  async deleteInfrastructure(data: any, identityId: string = 'unknown') {
    try {
      data = Array.isArray(data) ? data : [data];
      if (data?.length)
        await PromisePool.withConcurrency(Math.min(10, data.length))
          .for(data)
          .process(async (item: any) => {
            await this._deleteInfrastructure(item, identityId)
          })
    } catch (e) {
      this.error(`deleteInfrastructure: [${identityId}] :`, e);
    }
  }

  async updateInfrastructureStatus(data: any, identityId: string = "unknown") {
    try {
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
      const infraData: any = await this.infrastructureRepository.findOne({
        where: { infraItemId: requiredData?.infraItemId, isActive: true },
      });

      if (infraData && requiredData.newStatus != infraData.status) {
        this.info(
          `updateInfrastructureStatus: [${identityId}] Infra Service Required Data [ ${
            KAFKA.CATEGORY.UPDATE_STATUS_INFRASTRUCTURE
          } ] : ${JSON.stringify(requiredData)}`
        );
        await this.infrastructureRepository.updateById(
          requiredData.infraItemId,
          { status: requiredData.newStatus, updatedAt: new Date() }
        );
      }
    } catch (e) {
      this.error(
        `updateInfrastructureStatus: [${identityId}] Infra Service Error [ ${KAFKA.CATEGORY.UPDATE_STATUS_INFRASTRUCTURE} ] : ${e}`
      );
    }
  }

  async createInfraType(data: any, identityId: string = "unknown") {
    try {
      let infraTypeData = data;

      let requiredData = Util._objectWithProperties(infraTypeData, [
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
        `createInfraType: [${identityId}] InfraType Data [ ${
          KAFKA.CATEGORY.CREATE_INFRATYPE
        } ] : ${JSON.stringify(requiredData)}`
      );
      const response = await this.infraTypeRepository.create(requiredData);
      this.info(
        `createInfraType: [${identityId}] InfraType Create Response [ ${
          KAFKA.CATEGORY.CREATE_INFRATYPE
        } ] : ${JSON.stringify(response)}`
      );

      var refreshCache = await global.infraTypeCache._add(response.infraTypeId);

      this.profileService.createProfileFromInfraType(requiredData);
    } catch (e) {
      this.error(
        `createInfraType: [${identityId}] Network Service Error [ ${
          KAFKA.CATEGORY.CREATE_INFRATYPE
        } ] : ${JSON.stringify(e)}`
      );
    }
  }

  async deleteInfraType(data: any, identityId: string = "unknown") {
    try {
      let infraTypeData = data;

      this.info(
        `deleteInfraType: [${identityId}] InfraTyp Data [ ${
          KAFKA.CATEGORY.DELETE_INFRATYPE
        } ] : ${JSON.stringify(infraTypeData)}`
      );
      this.profileService.deleteProfileFromInfraType(infraTypeData.infraTypeId);
      const response = await this.infraTypeRepository.deleteById(
        infraTypeData.infraTypeId
      );
      this.info(
        `deleteInfraType: [${identityId}] InfraType Delete Response [ ${
          KAFKA.CATEGORY.DELETE_INFRATYPE
        } ] : ${JSON.stringify(response)}`
      );
    } catch (e) {
      this.error(
        `deleteInfraType: [${identityId}] Network Service Error [ ${
          KAFKA.CATEGORY.DELETE_INFRATYPE
        } ] : ${JSON.stringify(e)}`
      );
    }
  }

  async updateInfraType(data: any, identityId: string = "unknown") {
    try {
      let infraTypeData = data;

      this.info(
        `updateInfraType: [${identityId}] InfraTyp Data [ ${
          KAFKA.CATEGORY.UPDATE_INFRATYPE
        } ] : ${JSON.stringify(infraTypeData)}`
      );

      var requiredData = Util._objectWithProperties(infraTypeData, [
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

      const prevInfraTypeData:any = await this.infraTypeRepository.findOne({
        where: { infraTypeId: infraTypeData.infraTypeId },
      });

      if (!prevInfraTypeData) {
        this.error(
          `updateInfraType: [${identityId}] Network Service Error [ ${KAFKA.CATEGORY.UPDATE_INFRATYPE} ] : No Infra Type Data found for ${infraTypeData.infraTypeId}`
        );
        return;
      }

      var changedInfraType = false;

      if(!(isEqual(requiredData.ports.LAN, prevInfraTypeData.ports.LAN) && isEqual(requiredData.ports.Uplink, prevInfraTypeData.ports.Uplink))){
        changedInfraType = true
      }

      this.info(
        `updateInfraType: [${identityId}] changedInfraType [ ${
          KAFKA.CATEGORY.UPDATE_INFRATYPE
        } ] : ${JSON.stringify(changedInfraType)}`
      );

      if(changedInfraType){
        this.profileService.updateProfileFromInfraType(requiredData);
      }


      const response = await this.infraTypeRepository.updateById(
        infraTypeData.infraTypeId,
        requiredData
      );
      this.info(
        `updateInfraType: [${identityId}] InfraType Update Response [ ${
          KAFKA.CATEGORY.UPDATE_INFRATYPE
        } ] : ${JSON.stringify(response)}`
      );

      await global.infraTypeCache._add(requiredData.infraTypeId);

    } catch (e) {
      this.error(
        `updateInfraType: [${identityId}] Network Service Error [ ${
          KAFKA.CATEGORY.UPDATE_INFRATYPE
        } ] : ${JSON.stringify(e)}`
      );
    }
  }
}
