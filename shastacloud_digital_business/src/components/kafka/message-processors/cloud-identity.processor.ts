import {BindingScope, config, inject, injectable} from "@loopback/core";
import {KafkaConsumerOptions, MessageProcessor} from "../types";
import {EachMessagePayload} from "kafkajs";
import {BaseLogger} from "../../../logging";
import {kafka} from "../decorators";
import {extractKafkaPayload} from "../utils";
import {repository} from "@loopback/repository";
import PromisePool from "@supercharge/promise-pool";
import {IdentityRepository, OrganizationRepository, TicketRepository} from '../../../repositories';
import {TicketApiService} from '../../../services';
import {CacheBindings, OrgCache} from '../../cache';
import {Ticket} from '../../../models';


@injectable({scope: BindingScope.SINGLETON})
@kafka.consumerOption({
  topics: [KAFKA.TOPIC.IDENTITY_TOPIC],
  config: {groupId: 'cloud-identity'},
  fromBeginning: true,
})
export class CloudIdentityProcessor extends BaseLogger implements MessageProcessor {
  constructor(
    @config() options: KafkaConsumerOptions,
    @repository(IdentityRepository)
    private identityRepository: IdentityRepository,
    @repository(TicketRepository)
    private ticketRepository: TicketRepository,
    @repository(OrganizationRepository)
    private organizationRepository: OrganizationRepository,
    @inject('services.ticketapi')
    private ticketapi: TicketApiService,
    @inject(CacheBindings.ORG_CACHE)
    private orgCache: OrgCache,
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

        if (topic == KAFKA.TOPIC.IDENTITY_TOPIC) {
          switch (category) {
            case KAFKA.CATEGORY.CREATE_IDENTITY:
              this.createIdentity(data, id);
              break;
            case KAFKA.CATEGORY.UPDATE_IDENTITY:
              this.updateIdentity(data, id);
              break;
            case KAFKA.CATEGORY.DELETE_IDENTITY:
              this.deleteIdentity(data, id);
              break;
            case KAFKA.CATEGORY.ADD_ON_IDENTITY:
              this.addOnIdentity(data, id);
              break;
            case KAFKA.CATEGORY.DEL_ON_IDENTITY:
              this.delOnIdentity(data, id);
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

  private async _createIdentity(data: any, identityId: string = 'unknown') {
    try {
      const identity = data
      this.info(`createIdentity: [${identityId}] data[${KAFKA.CATEGORY.CREATE_IDENTITY}]: ${JSON.stringify(data)}`)
      var requiredData = Util._objectWithProperties(identity, ['identityId', 'name', 'phone', 'email', 'orgId']);
      const response = await this.identityRepository.create(requiredData);

      this.info(`createIdentity: [${identityId}] response[${KAFKA.CATEGORY.CREATE_IDENTITY}]: ${JSON.stringify(response)}`);
      await this.identityRepository.execute(`Insert into "IdentityRolewithOrg" (org_id, identity_id) values($1, $2)`, [requiredData.orgId, requiredData.identityId]);
    } catch (e) {
      this.error(`createIdentity: [${identityId}] error[${KAFKA.CATEGORY.CREATE_IDENTITY}]: ${e}`)
    }
  }

  async createIdentity(data: any, identityId: string = 'unknown') {
    try {
      data = Array.isArray(data) ? data : [data];
      if (data?.length)
        await PromisePool.withConcurrency(Math.min(10, data.length))
          .for(data)
          .process(async (item: any) => {
            await this._createIdentity(item, identityId)
          })
    } catch (e) {
      this.error(`createIdentity: [${identityId}]:`, e);
    }
  }

  private async _updateIdentity(data: any, identityId: string = 'unknown') {
    try {
      const identity = data
      this.info(`updateIdentity: [${identityId}] data[${KAFKA.CATEGORY.UPDATE_IDENTITY}]: ${JSON.stringify(data)}`)
      const requiredData = Util._objectWithProperties(identity, ['identityId', 'name', 'phone', 'email']);
      const response = await this.identityRepository.updateById(requiredData.identityId, requiredData);
      this.info(`updateIdentity: [${identityId}] response[${KAFKA.CATEGORY.UPDATE_IDENTITY}]: ${JSON.stringify(response)}`);

      if (requiredData.name || requiredData.email) {
        const identityRes = await this.identityRepository.findById(requiredData.identityId);
        if (identityRes?.freshworksUserId != null) {
          var body = {} as any;
          if (requiredData.name) {body["name"] = requiredData.name};
          if (requiredData.email) {body["email"] = requiredData.email};
          const updateContactRes = await this.ticketapi.updateContact(body, identityRes?.freshworksUserId);
          if (updateContactRes?.error) {
            this.error(`updateIdentity: [${identityId}] response[${KAFKA.CATEGORY.UPDATE_IDENTITY}]: Error updating contact info on Freshdesk: ${JSON.stringify(updateContactRes?.error)}`);
          }
        }

        // Keep local Ticket rows in sync with the new Identity name/email for this user's
        // active tickets. The FD contact update above propagates to Freshdesk-side tickets
        // (FD dereferences ticket requester via requester_id), so no per-ticket FD call needed.
        const ticketUpdate: Partial<Ticket> = {};
        if (requiredData.name) ticketUpdate.requesterName = requiredData.name;
        if (requiredData.email) ticketUpdate.requesterEmail = requiredData.email;
        try {
          const result = await this.ticketRepository.updateAll(
            ticketUpdate,
            {identityId: requiredData.identityId, isActive: true},
          );
          this.info(`updateIdentity: [${identityId}] synced requester info on ${result.count} active tickets`);
        } catch (e) {
          this.error(`updateIdentity: [${identityId}] error syncing requester info on local tickets: ${Util.stringifyError(e)}`);
        }
      }
    } catch (e) {
      this.error(`updateIdentity: [${identityId}] error[${KAFKA.CATEGORY.UPDATE_IDENTITY}]: ${e}`)
    }
  }

  async updateIdentity(data: any, identityId: string = 'unknown') {
    try {
      data = Array.isArray(data) ? data : [data];
      if (data?.length)
        await PromisePool.withConcurrency(Math.min(10, data.length))
          .for(data)
          .process(async (item: any) => {
            await this._updateIdentity(item, identityId)
          })
    } catch (e) {
      this.error(`updateIdentity: [${identityId}]:`, e);
    }
  }

  private async _deleteIdentity(data: any, identityId: string = 'unknown') {
    try {
      const identity = data;
      this.info(`deleteIdentity: [${identityId}] data[${KAFKA.CATEGORY.DELETE_IDENTITY}]: ${JSON.stringify(data)}`);
      const requiredData = Util._objectWithProperties(identity, ['identityId']);

      const response = await this.identityRepository.updateById(requiredData.identityId, {isActive: false});

      this.info(`deleteIdentity: [${identityId}] response[${KAFKA.CATEGORY.DELETE_IDENTITY}]: ${JSON.stringify(response)}`)
      await this.identityRepository.execute(`Delete from "IdentityRolewithOrg" where identity_id = $1`, [requiredData.identityId]);

      // Reassign any active tickets that belong to this user before the FD contact is torn
      // down below - deleting the FD contact also deletes its associated tickets.
      await this._reassignDeletedUserTickets(requiredData.identityId);

      const identityRes = await this.identityRepository.findById(requiredData.identityId);
      if (identityRes?.freshworksUserId != null) {
        let contactRes = await this.ticketapi.getContact(identityRes?.freshworksUserId);
        if (contactRes?.data && contactRes?.data?.tags?.length > 0) {
          let tags = contactRes?.data?.tags;
          tags = tags.filter((item: string) => item !== process.env.NODE_ENV);
          if (tags?.length == 0) {
            await this.ticketapi.deleteContact(identityRes?.freshworksUserId);
          } else {
            let updateContactRes = await this.ticketapi.updateContact({"tags": tags}, identityRes?.freshworksUserId);
            if (updateContactRes?.error) {
              this.error(`deleteIdentity: [${identityId}] ${identityRes?.freshworksUserId} Error updating contact: ${JSON.stringify(updateContactRes?.error)}`);
            }
          }
        } else if (contactRes?.data?.tags?.length == 0) {
          await this.ticketapi.deleteContact(identityRes?.freshworksUserId);
        } else {
          this.error(`deleteIdentity: [${identityId}] ${identityRes?.freshworksUserId} Contact not found in freshdesk: ${JSON.stringify(contactRes?.error)}`)
        }
      }
    } catch (e) {
      this.error(`deleteIdentity: [${identityId}] error[${KAFKA.CATEGORY.DELETE_IDENTITY}]: ${e}`)
    }
  }

  async deleteIdentity(data: any, identityId: string = 'unknown') {
    try {
      data = Array.isArray(data) ? data : [data];
      if (data?.length)
        await PromisePool.withConcurrency(1)
          .for(data)
          .process(async (item: any) => {
            await this._deleteIdentity(item, identityId)
          })
    } catch (e) {
      this.error(`deleteIdentity: [${identityId}]:`, e);
    }
  }

  // Reassigns a deleted user's active tickets to an active Identity in the user's top MSP org.
  // Invoked from _deleteIdentity before the FD contact is torn down, because deleting an FD
  // contact cascade-deletes its tickets. If no eligible Identity is resolvable (no topMspId,
  // no active Identity under the top MSP org, or FD contact creation failure), tickets are
  // left untouched.
  private async _reassignDeletedUserTickets(identityId: string): Promise<void> {
    try {
      const deletedIdentity = await this.identityRepository.findById(identityId);
      const orgId = deletedIdentity?.orgId;
      if (!orgId) {
        this.error(`reassignDeletedUserTickets: [${identityId}] no orgId on identity; skipping`);
        return;
      }

      let topMspId: number | undefined;
      try {
        const orgCacheItem = await this.orgCache.get(orgId);
        topMspId = orgCacheItem?.topMspId;
      } catch (e) {
        this.error(`reassignDeletedUserTickets: [${identityId}] error resolving topMspId for orgId=${orgId}: ${Util.stringifyError(e)}`);
      }
      if (!topMspId) {
        this.error(`reassignDeletedUserTickets: [${identityId}] topMspId unresolvable for orgId=${orgId}; skipping`);
        return;
      }

      // Scope reassignment to tickets whose orgId is under the current top-MSP hierarchy.
      // Tickets in other hierarchies (if the user had add-on sessions) are intentionally left
      // for those hierarchies' own admins.
      const orgsInHierarchy = await this.organizationRepository.find({
        where: {or: [{orgId: topMspId}, {topMspId}]},
        fields: {orgId: true},
      });
      const orgIds = orgsInHierarchy
        .map(o => o.orgId)
        .filter((id): id is number => typeof id === 'number');
      if (!orgIds.length) {
        this.info(`reassignDeletedUserTickets: [${identityId}] no orgs found under topMspId=${topMspId}; skipping`);
        return;
      }

      const tickets = await this.ticketRepository.find({
        where: {identityId, isActive: true, orgId: {inq: orgIds}},
      });
      if (!tickets.length) {
        this.info(`reassignDeletedUserTickets: [${identityId}] no active tickets under topMspId=${topMspId}; skipping`);
        return;
      }

      // Pick any active Identity whose orgId is the top MSP org. The org-service identity-by-role
      // API requires JWT and is not callable from this Kafka context (no request token), so we
      // rely on the locally synced Identity table. Exclude the deleted user in case they are
      // themselves recorded under that orgId.
      const newIdentity = await this.identityRepository.findOne({
        where: {orgId: topMspId, isActive: true, identityId: {neq: identityId}},
      });
      if (!newIdentity) {
        this.info(`reassignDeletedUserTickets: [${identityId}] no eligible active Identity under orgId=${topMspId}; leaving ${tickets.length} tickets as-is`);
        return;
      }

      let fdUserId = newIdentity.freshworksUserId;
      if (fdUserId == null) {
        const created = await this.ticketapi.createContact({
          name: newIdentity.name,
          email: newIdentity.email,
          tags: [process.env.NODE_ENV],
        });
        if (created?.error || !created?.data?.id) {
          this.error(`reassignDeletedUserTickets: [${identityId}] failed to create FD contact for oldest MSP-Admin identityId=${newIdentity.identityId}; leaving ${tickets.length} tickets as-is: ${Util.stringifyError(created?.error)}`);
          return;
        }
        fdUserId = created.data.id;
        await this.identityRepository.updateById(newIdentity.identityId!, {freshworksUserId: fdUserId});
        this.info(`reassignDeletedUserTickets: [${identityId}] created FD contact ${fdUserId} for identityId=${newIdentity.identityId}`);
      }

      this.info(`reassignDeletedUserTickets: [${identityId}] reassigning ${tickets.length} tickets to identityId=${newIdentity.identityId} (email=${newIdentity.email}, fdUserId=${fdUserId})`);

      await PromisePool.withConcurrency(Math.min(5, tickets.length))
        .for(tickets)
        .process(async (ticket: Ticket) => {
          try {
            if (!ticket.freshworksTicketId) {
              this.error(`reassignDeletedUserTickets: [${identityId}] ticketId=${ticket.ticketId} missing freshworksTicketId; skipping`);
              return;
            }
            const fdRes = await this.ticketapi.updateTicket(
              {requester_id: fdUserId, email: newIdentity.email, name: newIdentity.name},
              ticket.freshworksTicketId,
            );
            if (fdRes?.error) {
              this.error(`reassignDeletedUserTickets: [${identityId}] FD update failed for ticketId=${ticket.ticketId} freshworksTicketId=${ticket.freshworksTicketId}: ${Util.stringifyError(fdRes.error)}`);
              return;
            }
            await this.ticketRepository.updateById(ticket.ticketId!, {
              identityId: newIdentity.identityId,
              requesterEmail: newIdentity.email,
              requesterName: newIdentity.name,
            });
            this.info(`reassignDeletedUserTickets: [${identityId}] reassigned ticketId=${ticket.ticketId} to identityId=${newIdentity.identityId}`);
          } catch (e) {
            this.error(`reassignDeletedUserTickets: [${identityId}] error reassigning ticketId=${ticket.ticketId}: ${Util.stringifyError(e)}`);
          }
        });
    } catch (e) {
      this.error(`reassignDeletedUserTickets: [${identityId}] unexpected error: ${Util.stringifyError(e)}`);
    }
  }

  async addOnIdentity(data: any, identityId: string = "unknown") {
    try {
      const requiredData = Util._objectWithProperties(data, ["identityId", "orgId", "name"]);
      await this.identityRepository.execute(`Insert into "IdentityRolewithOrg" (org_id, identity_id) values($1, $2)`, [requiredData.orgId, requiredData.identityId]);
      if (requiredData.name) {
        await this.identityRepository.updateById(requiredData.identityId, {name: requiredData.name});
      }
    } catch (e) {
      this.error(`addOnIdentity: [${identityId}] error[${KAFKA.CATEGORY.ADD_ON_SESSION}]: ${e}`);
    }
  }

  async delOnIdentity(data: any, identityId: string = "unknown") {
    try {
      const requiredData = Util._objectWithProperties(data, ["identityId", "orgId", "defaultOrgId"]);
      await this.identityRepository.execute(`Delete from "IdentityRolewithOrg" where org_id = $1 and identity_id = $2`, [requiredData.orgId, requiredData.identityId]);
      if (requiredData.defaultOrgId) {
        await this.identityRepository.updateById(requiredData.identityId, {orgId: requiredData.defaultOrgId});
      }
    } catch (e) {
      this.error(`delOnIdentity: [${identityId}] error[${KAFKA.CATEGORY.DEL_ON_SESSION}]: ${e}`);
    }
  }
}
