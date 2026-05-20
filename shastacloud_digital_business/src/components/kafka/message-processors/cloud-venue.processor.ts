import {BindingScope, config, inject, injectable} from "@loopback/core";
import {KafkaConsumerOptions, MessageProcessor} from "../types";
import {EachMessagePayload} from "kafkajs";
import {BaseLogger} from "../../../logging";
import {kafka} from "../decorators";
import {extractKafkaPayload} from "../utils";
import {repository} from "@loopback/repository";
import PromisePool from "@supercharge/promise-pool";
import {VenueRepository, TicketRepository} from '../../../repositories';
import {TicketApiService} from '../../../services';


@injectable({scope: BindingScope.SINGLETON})
@kafka.consumerOption({
  topics: [KAFKA.TOPIC.VENUE_TOPIC],
  config: {groupId: 'cloud-venue'},
  fromBeginning: true,
})
export class CloudVenueProcessor extends BaseLogger implements MessageProcessor {
  constructor(
    @config() options: KafkaConsumerOptions,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @repository(TicketRepository)
    private ticketRepository: TicketRepository,
    @inject('services.ticketapi')
    private ticketapi: TicketApiService,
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
            case KAFKA.CATEGORY.HARD_DELETE_VENUE:
              this.hardDeleteVenue(data, id);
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

  private async _createVenue(data: any, identityId: string = "unknown") {
    const _venueId = data['venueId']
    try {
      this.info(`createVenue: [${identityId}] [venueId: ${_venueId}] Kafka Topic Subscribed in Support Service Data [ ${KAFKA.CATEGORY.CREATE_VENUE} ] : ${JSON.stringify(data)}`);
      const venue = data;

      const requiredData = Util._objectWithProperties(venue, [
        "orgId",
        "venueName",
        "venueId",
        "parentVenueId",
        "venueType",
        "siteId"
      ]);
      this.info(`createVenue: [${identityId}] [venueId: ${_venueId}] Support Service Required Data [ ${KAFKA.CATEGORY.CREATE_VENUE} ] : ${JSON.stringify(requiredData)}`);

      const response = await this.venueRepository.create(requiredData);

      if (data?.parentPath && data?.parentPath?.length > 0) {
        const placeholders = data.parentPath.map((_: any, i: number) => `$${i + 2}`).join(',');
        await this.venueRepository.execute(`UPDATE "Venue" SET children = array_append(children, $1) where venue_id in (${placeholders})`, [_venueId, ...data.parentPath])
        this.debug(`createVenue: [${identityId}] [venueId: ${_venueId}]: updated parent venue children`);
      }

      this.debug(`createVenue: [${identityId}] [venueId: ${_venueId}] Support Service Response [ ${KAFKA.CATEGORY.CREATE_VENUE} ] : ${JSON.stringify(response)}`);
    } catch (e) {
      this.error(`createVenue: [${identityId}] [venueId: ${_venueId}] Support Service Error [ ${KAFKA.CATEGORY.CREATE_VENUE} ] : ${JSON.stringify(e)}`);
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
      this.info(`updateVenue: [${identityId}] [venueId: ${_venueId}] Kafka Topic Subscribed in Support Service Data  : ${JSON.stringify(data)}`);
      const venue = data;

      let updateFields = ["venueName"]
      let requiredData = Util._objectWithoutUndefined(Util._objectWithProperties(venue, updateFields), updateFields);
      requiredData.updatedAt = new Date();
      this.info(`updateVenue: [${identityId}] [venueId: ${_venueId}] Required Data : ${JSON.stringify(requiredData)}`);

      const response = await this.venueRepository.updateById(
        _venueId,
        requiredData
      );

      this.debug(`updateVenue: [${identityId}] [venueId: ${_venueId}] Response : ${JSON.stringify(response)}`);

      if (requiredData?.venueName) {
        await this.ticketRepository.execute(`update "Ticket" set venue_name = $1 where venue_id = $2 and is_active = true;`, [requiredData?.venueName, _venueId]);
      }
    } catch (e) {
      this.error(`updateVenue: [${identityId}] [venueId: ${_venueId}] Error : ${JSON.stringify(e)}`);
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
      this.info(`deleteVenue: [${identityId}] [venueId: ${_venueId}] Kafka Topic Subscribed in Infra Service Data : ${JSON.stringify(data)}`);

      let requiredData = Util._objectWithProperties(data, ['venueId', 'parentVenueId', 'parentPath', 'orgId'])
      this.info(`deleteVenue: [${identityId}] [venueId: ${_venueId}] Required Data : ${JSON.stringify(requiredData)}`);

      if (requiredData?.parentPath?.length > 0) {
        const placeholders = requiredData.parentPath.map((_: any, i: number) => `$${i + 2}`).join(',');
        await this.venueRepository.execute(`update "Venue" set children = array_remove(children, $1) where venue_id in (${placeholders})`, [_venueId, ...requiredData.parentPath])
      }

      const response = await this.venueRepository.updateById(
        _venueId,
        {isActive: false}
      );

      this.debug(`deleteVenue: [${identityId}] [venueId: ${_venueId}] soft deleted venue`);
    } catch (e) {
      this.error(`deleteVenue: [${identityId}] [venueId: ${_venueId}] Error : ${JSON.stringify(e)}`);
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

  private async _hardDeleteVenue(data: any, identityId: string = 'unknown') {
    const _venueId = data['venueId']
    try {
      const item = Util._objectWithProperties(data, ['venueId', 'parentVenueId', 'parentPath', 'orgId', 'vwhVenueId', 'vwhOrgId'])
      this.info(`hardDeleteVenue: [${identityId}][${_venueId}] payload : ${JSON.stringify(item)}`);

      if (item?.parentPath?.length) {
        const placeholders = item.parentPath.map((_: any, i: number) => `$${i + 2}`).join(',');
        await this.venueRepository.execute(`update "Venue" set children = array_remove(children, $1) where venue_id in (${placeholders})`, [item.venueId, ...item.parentPath])
        this.debug(`hardDeleteVenue: [${identityId}][${_venueId}] updated parent venue children`);
      }

      const tickets = await this.ticketRepository.find({where: {isActive: true, venueId: _venueId}});
      var ticketArr = [] as any;
      for (let i = 0; i < tickets?.length; i++) {
        ticketArr.push(tickets[i]?.freshworksTicketId);
      }
      if (ticketArr?.length > 0) {
        try {
          await this.ticketapi.deleteMultipleTickets(ticketArr);
        } catch (error) {
          this.error(`hardDeleteVenue: [${identityId}] [venueId: ${_venueId}] Error deleting ticket in freshdesk [${KAFKA.CATEGORY.HARD_DELETE_VENUE}]: ${error}`)
        }
      }

      this.debug(`hardDeleteVenue: [${identityId}][${_venueId}] hard deleting venue`);
      await this.venueRepository.execute(`delete from "Venue" where venue_id = $1 and is_active = true`, [item.venueId])
      this.debug(`hardDeleteVenue: [${identityId}][${_venueId}] hard deleted venue`);
      this.debug(`hardDeleteVenue: [${identityId}][${_venueId}] done`);
    } catch (e) {
      this.error(`hardDeleteVenue: [${identityId}][${_venueId}]:`, e);
    }
  }

  async hardDeleteVenue(data: any, identityId: string = 'unknown') {
    try {
      data = Array.isArray(data) ? data : [data];
      if (data?.length)
        await PromisePool.withConcurrency(1)
          .for(data)
          .process(async (item: any) => {
            await this._hardDeleteVenue(item, identityId)
          })
    } catch (e) {
      this.error(`deleteVenue: [${identityId}]:`, e);
    }
  }

}
