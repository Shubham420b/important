import { BindingScope, config, inject, injectable } from "@loopback/core";
import { KafkaConsumerOptions, MessageProcessor } from "../types";
import { EachMessagePayload } from "kafkajs";
import { BaseLogger } from "../../../logging";
import { kafka } from "../decorators";
import { extractKafkaPayload } from "../utils";
import {
  AttachedNetworkRepository,
  FailedOperationRepository,
  InfraPasswordRepository,
  InfraTypeRepository,
  InfrastructureRepository,
  OrganizationRepository,
  VenueRepository,
} from "../../../repositories";
import { repository } from "@loopback/repository";
import PromisePool from "@supercharge/promise-pool";
import { Session } from "@loopback/rest";
import { DbDataSource } from "../../../datasources";
import { BackProcessingService } from "../../../services";
import { KafkaBindings } from "../keys";
import { KafkaProducerHandler } from "../services";
import {isEqual} from 'lodash';
import {CATEGORY_AP, STATUS_DEMO, CATEGORY_SWITCH} from '../../../constants';
import {buildActionPayloadKafka} from '../../../services/api-definition.service';

@injectable({ scope: BindingScope.SINGLETON })
@kafka.consumerOption({
  topics: [KAFKA.TOPIC.VENUE_TOPIC],
  config: { groupId: "cloud-venue" },
  fromBeginning: true,
})
export class CloudVenueProcessor
  extends BaseLogger
  implements MessageProcessor
{
  constructor(
    @config() options: KafkaConsumerOptions,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(InfraTypeRepository)
    public InfraTypeRepository: InfraTypeRepository,
    @repository(AttachedNetworkRepository)
    public attachedNetworkRepository: AttachedNetworkRepository,
    @repository(FailedOperationRepository)
    public failedOperationRepository: FailedOperationRepository,
    @repository(InfraPasswordRepository)
    public infraPasswordRepository: InfraPasswordRepository,
    @inject("services.backprocessing-service")
    private backProcessing: BackProcessingService,
  ) {
    super({
      method: "msgproc",
      identifier: options?.config?.groupId || "Kafka",
    });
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
        let { id, category, raw_data, data } = extractKafkaPayload(
          topic,
          messageValue
        );
        this.debug(
          `process: [${id}] travel_time:${
            Date.now() - parseInt(message.timestamp)
          }ms, topic: ${topic}, message: ${messageValue}`
        );

        if (topic == KAFKA.TOPIC.VENUE_TOPIC) {
          switch (category) {
            case KAFKA.CATEGORY.CREATE_VENUE:
              this.createVenue(data, id);
              break;
            case KAFKA.CATEGORY.UPDATE_VENUE:
              this.updateVenue(data, id);
              break;
            case KAFKA.CATEGORY.DELETE_VENUE:
              this.deleteVenue(data, id);
              break;
            default:
          }
        }
      }
    } catch (e) {
      this.error(`process: [topic: ${topic}] Error processing message: `, e);
    }
  }

  private async _createVenue(data: any, identityId: string = "unknown") {
    const _venueId = data['venueId']
    try {
      const venue = data;
      this.info(
        `createVenue: [${identityId}] [venueId: ${_venueId}] data[${KAFKA.CATEGORY.CREATE_VENUE}]: ${JSON.stringify(data)}`
      );
      const requiredData = Util._objectWithProperties(venue, [
        "orgId",
        "venueName",
        "venueId",
        "venueAddress",
        "radiusLocation",
        "parentVenueId",
        "siteId",
        "timeZone"
      ]);
      requiredData.parentVenueId = requiredData.parentVenueId || null



      var createData = JSON.parse(JSON.stringify(requiredData));
      var profiles = await this.backProcessing.getParentProfiles(requiredData.parentVenueId, requiredData.orgId, identityId);
      createData = {...createData, ...profiles}


      const response = await this.venueRepository.create(createData);
      this.info(
        `createVenue: [${identityId}] response[${
          KAFKA.CATEGORY.CREATE_VENUE
        }]: ${JSON.stringify(response)}`
      );

      var childrenArray = [] as any;
      var parentIdArray = [] as any;

      if (data?.parentPath && data.parentPath?.length > 0) {
        await this.venueRepository.execute(`UPDATE "Venue" SET children = array_append(children, ${requiredData.venueId}) where venue_id in (${data?.parentPath.join(',')})`)
        this.debug(`createVenue: [${identityId}] [venueId: ${_venueId}]: updated parent venue children`);
      }

      this.backProcessing.assignParentNetworks(requiredData.venueId, parentIdArray, identityId);


    } catch (e) {
      this.error(
        `createVenue: [${identityId}] [venueId: ${_venueId}] error[${KAFKA.CATEGORY.CREATE_VENUE}]: ${e}`
      );
    }
  }

  async createVenue(data: any, identityId: string = 'unknown') {
    try {
      data = Array.isArray(data) ? data : [data];
      if (data?.length)
        await PromisePool.withConcurrency(Math.min(10, data.length))
          .for(data)
          .process(async (item: any) => {
            await this._createVenue(item, identityId)
          })
    } catch (e) {
      this.error(`createVenue: [${identityId}]:`, e);
    }
  }

  private async _updateVenue(data: any, identityId: string = "unknown") {
    const _venueId = data['venueId']
    try {
      const venue = data;
      this.info(
        `updateVenue: [${identityId}] [venueId: ${_venueId}] data[${KAFKA.CATEGORY.UPDATE_VENUE}]: ${JSON.stringify(data)}`
      );
      let updateFields = ["venueName", "venueAddress", "radiusLocation", "timeZone"]
      let requiredData = Util._objectWithoutUndefined(Util._objectWithProperties(venue, updateFields), updateFields);

      const prevData = await this.venueRepository.findOne({where: {venueId: venue.venueId, isActive: true}});

      requiredData.updatedAt = new Date();

      const id = Util._objectWithProperties(venue, ["venueId"]);

      const response = await this.venueRepository.updateById(
        id.venueId,
        requiredData
      );
      this.info(
        `updateVenue: [${identityId}] [venueId: ${_venueId}] response[${
          KAFKA.CATEGORY.UPDATE_VENUE
        }]: ${JSON.stringify(response)}`
      );

      const afterData = await this.venueRepository.findOne({where: {venueId: venue.venueId, isActive: true}});

      if(!isEqual(prevData?.venueAddress, afterData?.venueAddress)){

        const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);
        const infras = await this.infrastructureRepository.find({where: {venueId: venue.venueId, isActive: true, status: {nin:[STATUS_DEMO]}, enabled:true, infraTypeId: {inq: AP }}});

        this.backProcessing.buildInfraConfig(
          infras,
          afterData,
          identityId,
        );
      }

    } catch (e) {
      this.error(
        `updateVenue: [${identityId}] [venueId: ${_venueId}] error[${KAFKA.CATEGORY.UPDATE_VENUE}]: ${Util.stringifyError(e)}`
      );
    }
  }

  async updateVenue(data: any, identityId: string = 'unknown') {
    try {
      data = Array.isArray(data) ? data : [data];
      if (data?.length)
        await PromisePool.withConcurrency(Math.min(10, data.length))
          .for(data)
          .process(async (item: any) => {
            await this._updateVenue(item, identityId);
          })
    } catch (e) {
      this.error(`updateVenue: [${identityId}] :`, e);
    }
  }

  private async _deleteVenue(data: any, identityId: string = "unknown") {
    const _venueId = data['venueId']
    try {
      const venue = data;
      this.info(
        `deleteVenue: [${identityId}] [venueId: ${_venueId}] Data[${KAFKA.CATEGORY.DELETE_VENUE}]: ${JSON.stringify(data)}`
      );

      let requiredData = Util._objectWithProperties(data, ['venueId', 'parentVenueId', 'parentPath', 'orgId', 'vwhVenueId', 'vwhOrgId'])
      this.info(
        `deleteVenue: [${identityId}] [venueId: ${_venueId}] Required Data[${KAFKA.CATEGORY.DELETE_VENUE}]: ${requiredData}`
      );

      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);
      const SWITCH = await global.infraTypeCache.getInfraTypes(CATEGORY_SWITCH);

      const infraFromVenue = await this.venueRepository.findOne({
        where: { venueId: _venueId, isActive: true },
        include: [
          {
            relation: "manyInfrastructure",
            scope: {
              where: { isActive: true },
            },
          },
        ],
      });

      this.info(
        `deleteVenue: [${identityId}] Venue Data[${
          KAFKA.CATEGORY.DELETE_VENUE
        }]: ${JSON.stringify(infraFromVenue)}`
      );

      var infraList = [];
      if (
        infraFromVenue?.manyInfrastructure &&
        Array.isArray(infraFromVenue?.manyInfrastructure)
      ) {
        infraList = infraFromVenue?.manyInfrastructure.map(
          (infra: any) => infra.infraItemId
        );
      }

      this.info(
        `deleteVenue: [${identityId}] [venueId: ${_venueId}] Infra Data[${
          KAFKA.CATEGORY.DELETE_VENUE
        }] assigned to Venue ${_venueId} are : ${JSON.stringify(infraList)}`
      );

      const failedOps = await this.failedOperationRepository.deleteAll({
        infraItemId: { inq: infraList },
      });

      this.info(
        `deleteVenue: [${identityId}] [venueId: ${_venueId}] Failed Infra data[${
          KAFKA.CATEGORY.DELETE_VENUE
        }] for the Venue ${_venueId}: ${JSON.stringify(failedOps)}`
      );

      if (infraList.length > 0) {

        if ((requiredData?.vwhVenueId != null && requiredData?.vwhVenueId != undefined) && (requiredData?.vwhOrgId != null && requiredData?.vwhOrgId != undefined)) {
          const virtualVenue = await this.venueRepository.findOne({
            where: {
              venueId: requiredData?.vwhVenueId,
              orgId: requiredData?.vwhOrgId,
              isActive: true,
            },
          });

          this.info(
            `deleteVenue: [${identityId}] [venueId: ${_venueId}] Virtual Venue data[${
              KAFKA.CATEGORY.DELETE_VENUE
            }] : ${JSON.stringify(virtualVenue)}`
          );

          let apAttached = await this.infrastructureRepository.find({
            where: {
              venueId: _venueId,
              isActive: true,
              infraTypeId: { inq: AP },
            },
          });

          this.info(
            `deleteVenue: [${identityId}] [venueId: ${_venueId}] Access Point moves [${
              KAFKA.CATEGORY.DELETE_VENUE
            }] to virtual venue ${virtualVenue?.venueId} are : ${JSON.stringify(
              apAttached
            )}`
          );

          let switchAttached = await this.infrastructureRepository.find({
            where: {
              venueId: _venueId,
              isActive: true,
              infraTypeId: { inq: SWITCH },
            },
          });

          this.info(
            `deleteVenue: [${identityId}] [venueId: ${_venueId}] Switch moves [${
              KAFKA.CATEGORY.DELETE_VENUE
            }] to virtual venue ${virtualVenue?.venueId} are : ${JSON.stringify(
              switchAttached
            )}`
          );

          await this.infrastructureRepository.updateAll(
            { venueId: virtualVenue?.venueId , orgId: virtualVenue?.orgId, enabled: true, customConfig: false},
            { venueId: _venueId, isActive: true }
          );

          if (apAttached?.length) {
            this.backProcessing.buildInfraConfig(
              apAttached,
              virtualVenue,
              identityId
            );
          }

          if (switchAttached?.length) {
            this.backProcessing.buildSwitchConfig(
              switchAttached,
              virtualVenue,
              identityId
            );
          }
        }else {
          await this.infrastructureRepository.updateAll({isActive: false}, {venueId: _venueId, isActive: true});
          await this.infraPasswordRepository.updateAll({isActive: false}, {infraItemId: { inq: infraList }});
          this.debug(`deleteVenue: [${identityId}] [venueId:${_venueId}] soft deleted infra`);
        }
      }

      const response = await this.venueRepository.updateById(
        _venueId,
        {isActive: false}
      );

      const attachNet = await this.attachedNetworkRepository.deleteAll({
        venueId: _venueId,
      });
      this.info(
        `deleteVenue: [${identityId}] [venueId: ${_venueId}] Response of deleting networks[${
          KAFKA.CATEGORY.DELETE_VENUE
        }] of Venue ${_venueId} are : ${JSON.stringify(attachNet)}`
      );

      this.info(
        `deleteVenue: [${identityId}] [venueId: ${_venueId}] Response[${
          KAFKA.CATEGORY.DELETE_VENUE
        }] of deleting venue ${_venueId}: ${JSON.stringify(response)}`
      );

      if (requiredData?.parentPath && requiredData?.parentPath?.length > 0) {
        await this.venueRepository.execute(`update "Venue" set children = array_remove(children, ${requiredData.venueId}) where venue_id in (${requiredData?.parentPath.join(',')})`)
        this.debug(`deleteVenue: [${identityId}] [venueId: ${_venueId}]: updated parent venue children`);
      }

    } catch (e) {
      this.error(
        `deleteVenue: [${identityId}] [venueId: ${_venueId}] error[${KAFKA.CATEGORY.DELETE_VENUE}]: ${e}`
      );
    }
  }

  async deleteVenue(data: any, identityId: string = 'unknown') {
    try {
      data = Array.isArray(data) ? data : [data];
      if (data?.length)
        await PromisePool.withConcurrency(1)
          .for(data)
          .process(async (item: any) => {
            await this._deleteVenue(item, identityId)
          })
    } catch (e) {
      this.error(`deleteVenue: [${identityId}]:`, e);
    }
  }
}
