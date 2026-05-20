import {authenticate, AuthenticationBindings} from '@loopback/authentication';
import {inject} from '@loopback/core';
import {
  repository
} from '@loopback/repository';
import {
  param,
  patch,
  put,
  Request,
  requestBody,
  response,
  RestBindings,
} from '@loopback/rest';
import {defaultSubCategoryMap, impactMapping, severityMapping, subCategoryMap} from '../constants';
import {DbDataSource} from '../datasources/db.datasource';
import {BaseLogger} from '../logging';
import {ticketIdPathProperty} from '../models';
import {OrganizationRepository, TicketRepository} from '../repositories';
import {KafkaBindings, KafkaProducerHandler} from '../components/kafka';
import {CacheBindings, StatusCache} from '../components/cache';

export class WebhookController extends BaseLogger {
  constructor(
    @repository(TicketRepository)
    public ticketRepository: TicketRepository,
    @repository(OrganizationRepository)
    public organizationRepository: OrganizationRepository,
    @inject(RestBindings.Http.REQUEST)
    protected req: Request,
    @inject(KafkaBindings.PRODUCER_HANDLER)
    private producer: KafkaProducerHandler,
    @inject("datasources.db")
    private DataSource: DbDataSource,
    @inject(AuthenticationBindings.CURRENT_USER, {optional: true}) private currentUser: IdentityContext,
    @inject(CacheBindings.STATUS_CACHE)
    private statusCache: StatusCache,
  ) {
    currentUser = currentUser || {}
    super({method: currentUser.method, identifier: currentUser?.identityId || 'Webhook', url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
  }

  @authenticate({strategy: 'custom-auth', options: {scopes: ['webhook']}})
  @put('/ticket/{id}/webhooks/deleteTicket', {
    responses: {
      '204': {
        description: 'Freshdesk webhook response',
      },
      '500': {
        description: 'Internal Server Error',
      },
    },
    summary: "Webhook to soft delete ticket from Freshdesk",
    description: `Handles Freshdesk webhook for ticket deletion by soft deleting the ticket in local DB.

**Purpose:**
- Respond to Freshdesk ticket deletion webhook
- Soft delete ticket in local database by setting \`isActive = false\`
- Maintain data integrity between Freshdesk and local DB

**Key Validations:**
- Logs warning if ticket not found (does not throw error)
- Silently continues if ticket doesn't exist in local DB

**Auto-populated Fields:**
- \`isActive\`: Set to \`false\` for soft delete

**Required Fields:**
- Path parameter \`id\`: Freshdesk ticket ID

**Path Parameters:**
- \`id\` (number, minimum: 1): Freshdesk ticket ID from webhook

**Response:**
Returns 204 No Content after updating ticket status.

**Behavior:**
- Finds ticket by \`freshworksTicketId\`
- If ticket not found: logs error but does not throw exception
- Updates all matching tickets: sets \`isActive = false\`
- Does not permanently delete, preserves ticket record
- Webhook-specific endpoint with custom authentication

**Error Responses:**
- \`500\`: Database update failures, internal errors`,
  })
  async deleteTicket(@param(ticketIdPathProperty) id: number): Promise<any> {
    try {
      this.info(`deleteTicketWebhook: Ticket id in Freshdesk: ${id}`);
      const ticket = await this.ticketRepository.findOne({where: {freshworksTicketId: id, isActive: true}});
      if (!ticket) {
        this.error(`deleteTicketWebhook: Ticket with freshdesk id ${id} not found in db`);
      }
      return this.ticketRepository.updateAll(
        {isActive: false},
        {freshworksTicketId: id, isActive: true},
      );
    } catch (e) {
      this.error(`deleteTicketWebhook: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @authenticate({strategy: 'custom-auth', options: {scopes: ['webhook']}})
  @put('/ticket/{id}/webhooks/unread', {
    responses: {
      '204': {
        description: 'Freshdesk webhook response',
      },
      '404': {
        description: 'Ticket not found',
      },
      '500': {
        description: 'Internal Server Error',
      },
    },
    summary: "Webhook to mark ticket unread and send notifications",
    description: `Handles Freshdesk webhook for new conversation by marking ticket unread, incrementing comment count, and sending Kafka notifications.

**Purpose:**
- Respond to Freshdesk conversation creation webhook
- Mark ticket as unread in local DB
- Increment comment count for UI badge
- Send Kafka notifications for support reply
- Send alert notification for open Bug tickets

**Key Validations:**
- Ticket must exist in local DB with \`isActive = true\`
- Throws error if ticket not found

**Auto-populated Fields:**
- \`read\`: Set to \`false\` to mark unread
- \`commentCount\`: Incremented by 1
- \`updatedAt\`: Set to current timestamp
- Kafka message with unread count for organization
- Alert notification for Bug tickets (if not Closed)

**Required Fields:**
- Path parameter \`id\`: Freshdesk ticket ID

**Path Parameters:**
- \`id\` (number, minimum: 1): Freshdesk ticket ID from webhook

**Response:**
Returns 204 No Content after updating ticket and sending notifications.

**Behavior:**
- Finds ticket by \`freshworksTicketId\`
- Updates ticket: \`read = false\`, \`commentCount + 1\`, \`updatedAt = now\`
- Calculates unread ticket count for organization
- Sends Kafka message to \`SEND_EVENT\` topic with \`SUPPORT_REPLY\` category and unread count
- Constructs event payload with entity info (infra/venue/org), impact, timestamps
- If ticket type is Bug and status is not Closed:
  - Sends Kafka message to \`CLOUD_EVENT_QUEUE_TOPIC\` with \`ALERT\` category
  - Includes entity type (0=org, 1=venue, 2=infra), entity ID/name, impact mapping
- Removes \`venue_id\` from payload if entity type is org

**Error Responses:**
- \`404\`: Ticket not found in local DB
- \`500\`: Database errors, Kafka failures, cache lookup failures`,
  })
  async updateRead(@param(ticketIdPathProperty) id: number): Promise<any> {
    try {
      this.info(`updateReadWebhook: Ticket id in Freshdesk: ${id}`);
      const ticket: any = await this.ticketRepository.findOne({where: {freshworksTicketId: id, isActive: true}});
      if (!ticket) {
        this.error(`updateReadWebhook: Ticket not found`);
        Util.throwCustomError(
          404,
          ErrorMessage.TICKET_NOT_FOUND,
          ErrorCode.TICKET_NOT_FOUND
        )
      }

      await this.ticketRepository.updateAll(
        {read: false, commentCount: ticket.commentCount + 1, updatedAt: new Date().toISOString().replace('T', ' ').replace('Z', '+00')},
        {freshworksTicketId: id, isActive: true},
      );

      const res = await this.DataSource.execute(`select count(*) from public."Ticket" where org_id = $1 and is_active = true and read = false`, [ticket?.orgId])
      const identId: any = ticket?.identityId;
      this.producer.send(
        KAFKA.TOPIC.SEND_EVENT,
        identId,
        [{
          value: JSON.stringify({
            id: identId,
            message: {
              category: KAFKA.CATEGORY.SUPPORT_REPLY,
              data: {
                id: identId,
                message: {
                  category: "SUPPORT_REPLY",
                  data: {
                    freshdeskTicketId: id,
                    orgId: ticket?.orgId,
                    count: res[0]?.count
                  },
                },
              },
            },
          })
        }]
      );

      // var createDate = moment(ticket.createdAt);
      // var timeFormat = createDate.format("DD MMM hh:mm A")
      var eventData = {} as any;
      var entity_id = null;
      var entity_type = null;
      var entity_name = null;
      var venue_id;
      if (ticket?.infraId != 0) {
        entity_type = 2;
        entity_id = ticket?.infraId;
        entity_name = ticket?.infraName;
      } else if (ticket?.venueId != 0) {
        entity_type = 1;
        entity_id = ticket?.venueId;
        entity_name = ticket?.venueName;
      } else {
        entity_type = 0;
        entity_id = ticket?.orgId;
        entity_name = ticket?.orgName;
      }
      let createdTime = Math.floor(ticket?.createdAt / 1000);
      venue_id = ticket?.venueId;

      let orgRes = await this.organizationRepository.findById(ticket?.orgId);

      eventData = {
        "system": {},
        "payload": {
          "payload": {},
          "entity_type": entity_type,
          "entity_id": entity_id,
          "entity_name": entity_name,
          "impact": impactMapping[ticket.severity],
          "description": ticket?.subject,
          "timestamp": Math.floor(Date.now() / 1000),
          "alert_type": "N1",
          "org_id": ticket?.orgId,
          "org_type_id": orgRes?.orgTypeId,
          "alert_id": id,
          "venue_id": venue_id,
          "display_name": ticket?.subject
        }
      }

      if (eventData?.payload?.entity_type == 0) {
        delete eventData?.payload?.venue_id;
      }

      const closedStatusId = await this.statusCache.getIdByName('Closed');
      if (ticket?.type === 'Bug' && ticket?.status != closedStatusId) {
        this.producer.send(
          KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC,
          identId,
          [{
            value: JSON.stringify({
              id: identId,
              message: {
                category: KAFKA.CATEGORY.ALERT,
                data: eventData
              }
            })
          }]
        );
      }
    } catch (e) {
      this.error(`updateReadWebhook: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }


  // patch api for webhooks
  @authenticate({strategy: 'custom-auth', options: {scopes: ['webhook']}})
  @patch('/ticket/{id}/webhooks', {
    responses: {
      '204': {
        description: 'Freshdesk webhook response',
      },
      '500': {
        description: 'Internal Server Error',
      },
    },
    summary: "Webhook to sync ticket updates from Freshdesk",
    description: `Handles Freshdesk webhook for ticket updates by syncing status, severity, type, category, and other fields to local DB with Kafka notifications.

**Purpose:**
- Respond to Freshdesk ticket update webhook
- Sync ticket changes from Freshdesk to local database
- Send Kafka alert notifications for status changes
- Handle type changes between Bug and New Feature with category mapping
- Send alert acknowledgment on ticket closure

**Key Validations:**
- Logs error if status cannot be mapped from Freshdesk
- Logs error if severity is invalid
- "Waiting on Customer" status mapped to "Awaiting Customer"

**Auto-populated Fields:**
- \`status\`: Mapped from Freshdesk status name to local status ID via \`StatusCache\`
- \`severity\`: Mapped from Freshdesk severity string via \`severityMapping\`
- \`category\`: Auto-adjusted based on type changes
- \`subCategory\`: Auto-adjusted based on category changes with fallback to \`defaultSubCategoryMap\`
- \`updatedAt\`: Set to current timestamp
- Kafka notifications sent based on status changes

**Required Fields:**
- Path parameter \`id\`: Freshdesk ticket ID
- Request body \`freshdesk_webhook\`: Webhook payload from Freshdesk

**Path Parameters:**
- \`id\` (number, minimum: 1): Freshdesk ticket ID from webhook

**Response:**
Returns 204 No Content after updating ticket and sending notifications.

**Behavior:**
- Extracts webhook payload: ticket_status, ticket_id, ticket_cf_severity, ticket_ticket_type, ticket_cf_categorynew, ticket_cf_subcategory, ticket_cf_committed_release
- Maps status name to ID: "Waiting on Customer" → "Awaiting Customer", others direct lookup
- Maps severity string to number via \`severityMapping\`
- Finds ticket by \`freshworksTicketId\`

**Status Change to Awaiting Customer:**
- Constructs event payload with entity info (infra/venue/org), impact, timestamps
- If ticket type is Bug: sends Kafka message to \`CLOUD_EVENT_QUEUE_TOPIC\` with \`ALERT\` category

**Status Change to Closed:**
- Constructs alert acknowledgment payload
- Sends Kafka message to \`CLOUD_EVENT_QUEUE_TOPIC\` with \`ALERT_ACK\` category
- Triggers acknowledgment of all actionable notifications

**Type Change Handling:**
- **Bug → New Feature**: Sets \`category = 'Roadmap'\`, preserves \`subCategory\` if valid or uses default
- **New Feature → Bug**: Reverses from Roadmap to original category based on \`subCategoryMap\` lookup
- **Bug (no type change)**: Updates category/subCategory if changed, validates against \`subCategoryMap\`
- **New Feature (no type change)**: Keeps \`category = 'Roadmap'\`, updates \`subCategory\`
- **Special case**: If Bug category is Roadmap, forces type to New Feature

**Database Update:**
- Updates ticket: status, severity, type, category, subCategory, committedRelease, updatedAt
- Uses existing values as fallback if webhook value is null/undefined

**Error Responses:**
- \`500\`: Database errors, Kafka failures, status/severity mapping errors, cache lookup failures`,
  })
  async updateTicket(
    @param(ticketIdPathProperty) id: number,
    @requestBody() webhookPayload: any
  ):
    Promise<any> {
    try {
      this.info(`updateTicketWebhook: Ticket id in Freshdesk: ${id}  Payload in Freshdesk: ${JSON.stringify(webhookPayload)}`);

      // extract relevant data from payload
      let body: any = webhookPayload.freshdesk_webhook;
      let status = body.ticket_status;
      let freshworksTicketId = body.ticket_id;
      let severity = body.ticket_cf_severity;
      let type = body.ticket_ticket_type;
      let category = body.ticket_cf_categorynew;
      let subCategory = body.ticket_cf_subcategory;
      let committedRelease = body.ticket_cf_committed_release;
      let mappedStatus: number | undefined;
      if (status === 'Waiting on Customer') {
        mappedStatus = await this.statusCache.getIdByName('Awaiting Customer', true);
      } else {
        mappedStatus = await this.statusCache.getIdByName(status, true);
      }

      if (mappedStatus === undefined) {
        this.error(`updateTicketWebhook: Invalid or unmapped status from Freshdesk: ${status}`);
      }

      // Validate severity
      const mappedSeverity = severityMapping[severity] ?? null;
      if (mappedSeverity === null) {
        this.error(`updateTicketWebhook: Invalid severity from Freshdesk: ${severity}`);
      }

      const ticket: any = await this.ticketRepository.findOne({where: {freshworksTicketId: freshworksTicketId, isActive: true}});
      let newCategory = ticket.category;
      let newSubCategory = ticket.subCategory;

      // Prevent New Feature-only statuses (Planning, Review, Committed, Released, ...) from
      // being applied to Bug tickets and vice versa when FD sends them via webhook.
      if (mappedStatus !== undefined) {
        const effectiveType = type || ticket?.type;
        const allowedStatuses = await this.statusCache.getStatusesByType(effectiveType);
        const allowedIds = allowedStatuses.map(s => s.statusId);
        if (!allowedIds.includes(mappedStatus)) {
          this.error(`updateTicketWebhook: Status '${status}' (id=${mappedStatus}) not allowed for type '${effectiveType}'; skipping status update`);
          mappedStatus = undefined;
        }
      }

      const awaitingCustomerId = await this.statusCache.getIdByName('Awaiting Customer');
      const closedId = await this.statusCache.getIdByName('Closed');
      if (mappedStatus === awaitingCustomerId && ticket) {
        var eventData = {} as any;
        var entity_id = null;
        var entity_type = null;
        var entity_name = null;
        var venue_id;
        if (ticket?.infraId != 0) {
          entity_type = 2;
          entity_id = ticket?.infraId;
          entity_name = ticket?.infraName;
        } else if (ticket?.venueId != 0) {
          entity_type = 1;
          entity_id = ticket?.venueId;
          entity_name = ticket?.venueName;
        } else {
          entity_type = 0;
          entity_id = ticket?.orgId;
          entity_name = ticket?.orgName;
        }
        let createdTime = Math.floor(ticket?.createdAt / 1000);
        venue_id = ticket?.venueId;

        let orgRes = await this.organizationRepository.findById(ticket?.orgId);

        eventData = {
          "system": {},
          "payload": {
            "payload": {},
            "entity_type": entity_type,
            "entity_id": entity_id,
            "entity_name": entity_name,
            "impact": mappedSeverity !== null ? impactMapping[mappedSeverity] : impactMapping[ticket.severity],
            "description": ticket?.subject,
            "timestamp": Math.floor(Date.now() / 1000),
            "alert_type": "N1",
            "org_id": ticket?.orgId,
            "org_type_id": orgRes?.orgTypeId,
            "alert_id": freshworksTicketId,
            "venue_id": venue_id,
            "display_name": ticket?.subject
          }
        }

        this.info(`updateTicketWebhook: event Payload: ${JSON.stringify(eventData)}`);

        if (eventData?.payload?.entity_type == 0) {
          delete eventData?.payload?.venue_id;
        }

        if (type === 'Bug') {
          this.producer.send(
            KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC,
            ticket?.identityId,
            [{
              value: JSON.stringify({
                id: ticket?.identityId,
                message: {
                  category: KAFKA.CATEGORY.ALERT,
                  data: eventData
                }
              })
            }]
          );
        }
      }

      //ack all actionable notifications on ticket close
      if (mappedStatus === closedId) {
        var entity_id = null;
        var entity_type = null;
        if (ticket?.infraId != 0) {
          entity_type = 2;
          entity_id = ticket?.infraId;
        } else if (ticket?.venueId != 0) {
          entity_type = 1;
          entity_id = ticket?.venueId;
        } else {
          entity_type = 0;
          entity_id = ticket?.orgId;
        }

        var payload = {} as any;
        payload = {
          system: {},
          payload: {
            payload: {},
            timestamp: Math.floor(Date.now() / 1000),
            alert_type: 'N1',
            org_id: ticket?.orgId,
            alert_id: ticket?.freshworksTicketId,
            entity_type: entity_type,
            entity_id: entity_id
          },
        };

        this.producer.send(
          KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC,
          ticket?.identityId,
          [{
            value: JSON.stringify({
              id: ticket?.identityId,
              message: {
                category: KAFKA.CATEGORY.ALERT_ACK,
                data: payload
              }
            })
          }]
        );

        this.info(`updateTicketWebhook: Freshdesk ticket id: ${ticket?.freshworksTicketId
          } Kafka payload sent for
      alert ack : ${JSON.stringify(payload)}`);
      }

      // Handle type changes between Bug and New Feature
      if (ticket.type !== type) {
        if (type === 'New Feature') {
          // Change to Roadmap category with existing subCategory or default
          newCategory = 'Roadmap';
          newSubCategory = subCategoryMap[category].includes(subCategory) ? subCategory : defaultSubCategoryMap[category];
        } else if (type === 'Bug') {
          // Reverse from Roadmap to the original category based on the subCategoryMap
          for (const [category, subCategories] of Object.entries(subCategoryMap) as any) {
            if (subCategories.includes(ticket.subCategory)) {
              newCategory = category;
              break;
            }
          }
        }
      } else {
        if (type === 'New Feature') {
          newCategory = 'Roadmap';
          newSubCategory = subCategory;
        } else if (type === 'Bug') {

          if (category !== 'Roadmap') {
            newCategory = category.includes('Network', 'Business', 'Deployment') ? category : ticket.category;

            //newSubCategory = (category !== newCategory) ? defaultSubCategoryMap[category] : subCategory;
            // newSubCategory = (category !== ticket.category) ? defaultSubCategoryMap[category] : (subCategoryMap[category].includes(subCategory) ? subCategory: ticket.subCategory);
            newSubCategory = subCategoryMap[newCategory].includes(subCategory) ? subCategory : defaultSubCategoryMap[newCategory];
          } else {
            type = 'New Feature';
            newCategory = category.includes('Roadmap') ? category : 'Roadmap';
            newSubCategory = subCategoryMap[category].includes(subCategory) ? subCategory : defaultSubCategoryMap[category];
          }

        }
      }


      // Update the Ticket table
      const updateResult = await this.ticketRepository.updateById(ticket.ticketId, {
        status: mappedStatus ?? ticket.status,
        severity: mappedSeverity ?? ticket.severity,
        type: type ?? ticket.type,
        category: newCategory ?? ticket.category,
        subCategory: newSubCategory ?? ticket.subCategory,
        committedRelease: committedRelease ?? ticket.committedRelease,
        updatedAt: new Date().toISOString().replace('T', ' ').replace('Z', '+00'),
      });



      this.info(`updateTicketWebhook: Ticket ${freshworksTicketId} updated successfully`);

    } catch (e) {
      this.error(`updateTicketWebhook: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }
}
