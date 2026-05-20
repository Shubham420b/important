import {BindingScope, config, inject, injectable} from "@loopback/core";
import {KafkaConsumerOptions, MessageProcessor} from "../types";
import {EachMessagePayload} from "kafkajs";
import {BaseLogger} from "../../../logging";
import {kafka} from "../decorators";
import {extractKafkaPayload} from "../utils";
import {repository} from "@loopback/repository";
import PromisePool from "@supercharge/promise-pool";
import {HierarchySession, TicketApiService} from '../../../services';
import {IdentityRepository, OrganizationRepository, TicketRepository, VenueRepository} from '../../../repositories';
import {SessionBindings, SessionManager} from '../../session';


@injectable({scope: BindingScope.SINGLETON})
@kafka.consumerOption({
  topics: [KAFKA.TOPIC.ORG_TOPIC],
  config: {groupId: 'cloud-organization'},
  fromBeginning: true,
})
export class CloudOrganizationProcessor extends BaseLogger implements MessageProcessor {
  constructor(
    @config() options: KafkaConsumerOptions,
    @repository(OrganizationRepository)
    private organizationRepository: OrganizationRepository,
    @repository(IdentityRepository)
    private identityRepository: IdentityRepository,
    @repository(TicketRepository)
    private ticketRepository: TicketRepository,
    @repository(VenueRepository)
    private venueRepository: VenueRepository,
    @inject('services.ticketapi')
    private ticketapi: TicketApiService,
    @inject('services.hierarchy')
    private hierarchySession: HierarchySession,
    @inject(SessionBindings.SESSION_MANAGER)
    private session: SessionManager,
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

        if (topic == KAFKA.TOPIC.ORG_TOPIC) {
          switch (category) {
            case KAFKA.CATEGORY.CREATE_ORG:
              this.createOrg(data, id);
              break;
            case KAFKA.CATEGORY.UPDATE_ORG:
              this.updateOrg(data, id);
              break;
            case KAFKA.CATEGORY.DELETE_ORG:
              this.deleteOrg(data, id);
              break;
            case KAFKA.CATEGORY.HARD_DELETE_ORG:
              this.hardDeleteOrg(data, id);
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

  private async _createOrg(data: any, identityId: string = 'unknown') {
    const _orgId = data['orgId']
    try {
      const org = data
      this.info(`createOrg: [${identityId}] [orgId: ${_orgId}] data[${KAFKA.CATEGORY.CREATE_ORG}]: ${JSON.stringify(data)}`)
      const requiredData = Util._objectWithProperties(org, ['orgId', 'orgDisplayName', 'parentOrgId', 'orgTypeId', 'topMspId'])
      const response = await this.organizationRepository.create(requiredData);
      if (data?.parentPath && data.parentPath?.length > 0 && requiredData.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
        const placeholders = data.parentPath.map((_: any, i: number) => `$${i + 2}`).join(',');
        await this.organizationRepository.execute(`UPDATE "Organization" SET children = array_append(children, $1) where org_id in (${placeholders})`, [_orgId, ...data.parentPath])
      }

      this.debug(`createOrg: [${identityId}][orgId: ${_orgId}] created org`);
    } catch (e) {
      this.error(`createOrg [${identityId}] [orgId: ${_orgId}] error[${KAFKA.CATEGORY.CREATE_ORG}]: ${e}`)
    }
  }

  async createOrg(data: any, identityId: string = 'unknown') {
    try {
      data = Array.isArray(data) ? data : [data];
      if (data?.length)
        await PromisePool.withConcurrency(1)
          .for(data)
          .process(async (item: any) => {
            await this._createOrg(item, identityId)
          })
    } catch (e) {
      this.error(`createOrg: [${identityId}]:`, e);
    }
  }

  private async _updateOrg(data: any, identityId: string = 'unknown') {
    const _orgId = data['orgId']
    try {
      const org = data
      this.info(`updateOrg [${identityId}] [orgId: ${_orgId}] data[${KAFKA.CATEGORY.UPDATE_ORG}]: ${JSON.stringify(data)}`)
      let requiredData = Util._objectWithoutUndefined(Util._objectWithProperties(org, ['orgDisplayName']), ['orgDisplayName'])

      if (requiredData?.orgDisplayName != undefined) {
        const response = await this.organizationRepository.updateById(_orgId, requiredData)
        this.debug(`updateOrg [${identityId}] [orgId: ${_orgId}] response[${KAFKA.CATEGORY.UPDATE_ORG}]: ${JSON.stringify(response)}`)
      }
    } catch (e) {
      this.error(`updateOrg [${identityId}] [orgId: ${_orgId}] error[${KAFKA.CATEGORY.UPDATE_ORG}]: ${e}`)
    }
  }

  async updateOrg(data: any, identityId: string = 'unknown') {
    try {
      data = Array.isArray(data) ? data : [data];
      if (data?.length)
        await PromisePool.withConcurrency(Math.min(10, data.length))
          .for(data)
          .process(async (item: any) => {
            await this._updateOrg(item, identityId)
          })
    } catch (e) {
      this.error(`updateOrg: [${identityId}] :`, e);
    }
  }

  private async _deleteOrg(data: any, identityId: string = 'unknown') {
    const _orgId = data['orgId']
    try {
      const org = data
      this.info(`deleteOrg: [${identityId}] [orgId: ${_orgId}] data[${KAFKA.CATEGORY.DELETE_ORG}]: ${JSON.stringify(data)}`)
      let requiredData = Util._objectWithProperties(data, ['orgId', 'parentOrgId', 'parentPath', 'orgTypeId'])

      const response = await this.organizationRepository.updateById(_orgId, {isActive: false});
      this.debug(`deleteOrg: [${identityId}] [orgId: ${_orgId}] response[${KAFKA.CATEGORY.DELETE_ORG}]: soft deleted org`)

      const venueDel = await this.venueRepository.updateAll({isActive: false}, {orgId: _orgId});
      this.debug(`deleteOrg: [${identityId}] [orgId: ${_orgId}] response[${KAFKA.CATEGORY.DELETE_ORG}]: soft deleted venues of org`)

      const tickets = await this.ticketRepository.find({where: {isActive: true, orgId: _orgId}});
      var ticketArr = [] as any;
      for (let i = 0; i < tickets?.length; i++) {
        ticketArr.push(tickets[i]?.freshworksTicketId);
      }
      if (ticketArr?.length > 0) {
        try {
          await this.ticketapi.deleteMultipleTickets(ticketArr);
        } catch (error) {
          this.error(`deleteOrg: [${identityId}] [orgId: ${_orgId}] Error deleting ticket in freshdesk [${KAFKA.CATEGORY.HARD_DELETE_ORG}]: ${error}`)
        }
      }
      await this.ticketRepository.updateAll({isActive: false}, {orgId: _orgId});
      this.debug(`deleteOrg: [${identityId}] [orgId: ${_orgId}] response[${KAFKA.CATEGORY.DELETE_ORG}]: soft deleted tickets of org`)

      const identityRes = await this.ticketRepository.execute(`with list as( select idn.identity_id
        from "Identity" idn
        join "IdentityRolewithOrg" iro on(
            idn.identity_id = iro.identity_id and idn.is_active = true and iro.org_id = $1
        )
        group by iro.org_id, idn.identity_id),
        res  as (select idn.identity_id,  min(coalesce(iro.org_id, 0)) as action
        from list idn
        left join "IdentityRolewithOrg" iro on(
            idn.identity_id = iro.identity_id and iro.org_id != $2
        )
        group by idn.identity_id)
        select identity_id from res where action = 0`, [_orgId, _orgId])
      await this.identityRepository.execute(`Delete from "IdentityRolewithOrg" where org_id = $1`, [requiredData.orgId]);

      var identityArr = [] as any;
      for (let i = 0; i < identityRes?.length; i++) {
        identityArr.push(identityRes[i]?.identity_id)
      }

      if (identityArr?.length > 0) {
        const idPlaceholders = identityArr.map((_: any, i: number) => `$${i + 1}`).join(',');
        await this.ticketRepository.execute(`update "Identity" set is_active = false where identity_id in (${idPlaceholders})`, identityArr)
      }

      if (requiredData.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID && requiredData?.parentPath?.length > 0) {
        const placeholders = requiredData.parentPath.map((_: any, i: number) => `$${i + 2}`).join(',');
        await this.organizationRepository.execute(`update "Organization" set children = array_remove(children, $1) where org_id in (${placeholders})`, [_orgId, ...requiredData.parentPath])
      }

      this.session.delByOrg(_orgId);
      this.hierarchySession.del(_orgId);
    } catch (e) {
      this.error(`deleteOrg: [${identityId}] [orgId: ${_orgId}] error[${KAFKA.CATEGORY.DELETE_ORG}]: ${e}`)
    }
  }

  async deleteOrg(data: any, identityId: string = 'unknown') {
    try {
      data = Array.isArray(data) ? data : [data];
      if (data?.length)
        await PromisePool.withConcurrency(1)
          .for(data)
          .process(async (item: any) => {
            await this._deleteOrg(item, identityId)
          })
    } catch (e) {
      this.error(`deleteOrg: [${identityId}]:`, e);
    }
  }

  private async _hardDeleteOrg(data: any, identityId: string = 'unknown') {
    const _orgId = data['orgId']
    try {
      const org = data
      this.info(`hardDeleteOrg: [${identityId}] [orgId: ${_orgId}] data[${KAFKA.CATEGORY.HARD_DELETE_ORG}]: ${JSON.stringify(data)}`)
      const requiredData = Util._objectWithProperties(data, ['orgId', 'parentOrgId', 'parentPath', 'orgTypeId'])
      this.info(`hardDeleteOrg: [${identityId}] [orgId: ${_orgId}] required data : ${JSON.stringify(requiredData)}`);

      const tickets = await this.ticketRepository.find({where: {isActive: true, orgId: _orgId}});
      var ticketArr = [] as any;
      for (let i = 0; i < tickets?.length; i++) {
        ticketArr.push(tickets[i]?.freshworksTicketId);
      }
      if (ticketArr?.length > 0) {
        try {
          await this.ticketapi.deleteMultipleTickets(ticketArr);
        } catch (error) {
          this.error(`hardDeleteOrg: [${identityId}] [orgId: ${_orgId}] Error deleting ticket in freshdesk [${KAFKA.CATEGORY.HARD_DELETE_ORG}]: ${error}`)
        }
      }

      //await this.identityRepository.deleteAll({orgId: id.orgId});

      const identityRes = await this.ticketRepository.execute(`with list as( select idn.identity_id
        from "Identity" idn
        join "IdentityRolewithOrg" iro on(
            idn.identity_id = iro.identity_id and idn.is_active = true and iro.org_id = $1
        )
        group by iro.org_id, idn.identity_id),
        res  as (select idn.identity_id,  min(coalesce(iro.org_id, 0)) as action
        from list idn
        left join "IdentityRolewithOrg" iro on(
            idn.identity_id = iro.identity_id and iro.org_id != $2
        )
        group by idn.identity_id)
        select identity_id from res where action = 0`, [_orgId, _orgId])

      await this.identityRepository.execute(`Delete from "IdentityRolewithOrg" where org_id = $1`, [_orgId]);

      var identityArr = [] as any;
      for (let i = 0; i < identityRes?.length; i++) {
        identityArr.push(identityRes[i]?.identity_id)
      }

      if (identityArr?.length > 0) {
        const idPlaceholders = identityArr.map((_: any, i: number) => `$${i + 1}`).join(',');
        await this.ticketRepository.execute(`delete from "Identity" where identity_id in (${idPlaceholders})`, identityArr)
      }

      if (requiredData.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID && requiredData?.parentPath?.length > 0) {
        const placeholders = requiredData.parentPath.map((_: any, i: number) => `$${i + 2}`).join(',');
        await this.organizationRepository.execute(`update "Organization" set children = array_remove(children, $1) where org_id in (${placeholders})`, [_orgId, ...requiredData.parentPath])
        this.debug(`hardDeleteOrg: [${identityId}] [orgId: ${_orgId}] updated parent org children`);
      }

      const response = await this.organizationRepository.deleteById(_orgId);
      this.info(`hardDeleteOrg: [${identityId}] [orgId: ${_orgId}] response[${KAFKA.CATEGORY.HARD_DELETE_ORG}]: deleted org`)

      this.session.delByOrg(_orgId);
      this.hierarchySession.del(_orgId);
    } catch (e) {
      this.error(`hardDeleteOrg: [${identityId}] [orgId: ${_orgId}] error[${KAFKA.CATEGORY.HARD_DELETE_ORG}]: ${e}`)
    }
  }

  async hardDeleteOrg(data: any, identityId: string = 'unknown') {
    try {
      data = Array.isArray(data) ? data : [data];
      if (data?.length)
        await PromisePool.withConcurrency(1)
          .for(data)
          .process(async (item: any) => {
            await this._hardDeleteOrg(item, identityId)
          })
    } catch (e) {
      this.error(`hardDeleteOrg: [${identityId}]:`, e);
    }
  }

}
