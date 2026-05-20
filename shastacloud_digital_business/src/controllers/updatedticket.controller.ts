/* eslint-disable */

import {authenticate, AuthenticationBindings} from '@loopback/authentication';
import {inject} from '@loopback/core';
import {repository} from '@loopback/repository';
import {
  del,
  get,
  param,
  post,
  put,
  Request,
  requestBody,
  response,
  Response,
  RestBindings,
  SchemaObject,
  tags
} from '@loopback/rest';
import _ from 'lodash';
import {
  searchBySeverity,
  severityMapping1,
  severitytoPriorityMapping,
  orgTypeMapping,
} from '../constants';
import {DbDataSource} from '../datasources';
import {BaseLogger} from '../logging';
import {CacheBindings, OrgCache, StatusCache} from '../components/cache';
import {
  forwardProperty,
  limitProperty,
  offsetProperty,
  orderkeyProperty,
  orderProperty,
  orgIdPathProperty,
  replyCreateProperty,
  replyProperty,
  searchProperty,
  Ticket,
  ticketColumnProperty,
  ticketIdPathProperty,
  ticketProperty,
  watcherArrayProperty,
} from '../models';
import {
  IdentityRepository,
  OrganizationRepository,
  TicketRepository,
  VenueRepository,
} from '../repositories';
import {StatusRepository} from '../repositories/status.repository';
import {
  OrgUtility,
  TicketApiService,
} from '../services';
import {KafkaBindings, KafkaProducerHandler} from '../components/kafka';
import {AWSBindings, S3ClientHandler} from '../components/aws';
import {APIClient, APIClientBindings, CGWBindings, EntityBindings, EntityHandler} from '../components';
import multer from 'multer';

const uploadMemory = multer({
  storage: multer.memoryStorage(),
  limits: {fileSize: 500 * 1024 * 1024}, // 500MB
});

export class TicketController extends BaseLogger {
  constructor(
    @repository(TicketRepository)
    public ticketRepository: TicketRepository,
    @repository(IdentityRepository)
    public identityRepository: IdentityRepository,
    @repository(OrganizationRepository)
    public organizationRepository: OrganizationRepository,
    @repository(StatusRepository)
    public statusRepository: StatusRepository,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @inject(RestBindings.Http.REQUEST)
    protected req: Request,
    @inject(AWSBindings.S3_HANDLER)
    protected s3Client: S3ClientHandler,
    @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
    @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
    @inject('services.ticketapi') private ticketapi: TicketApiService,
    @inject('services.org-service') private orgutil: OrgUtility,
    @inject(RestBindings.Http.RESPONSE) protected response: Response,
    @inject('datasources.db') private DataSource: DbDataSource,
    @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
    @inject(AWSBindings.S3_HANDLER) protected s3ClientHandler: S3ClientHandler,
    @inject(KafkaBindings.PRODUCER_HANDLER)
    private producer: KafkaProducerHandler,
    @inject(AuthenticationBindings.CURRENT_USER, {optional: true})
    private currentUser: IdentityContext,
    @inject(CacheBindings.STATUS_CACHE)
    private statusCache: StatusCache,
    @inject(CacheBindings.ORG_CACHE)
    private orgCache: OrgCache,
  ) {
    currentUser = currentUser || {};
    super(
      {
        method: currentUser.method,
        identifier: `${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`,
        url: currentUser.url,
        os: currentUser.os,
        browser: currentUser.browser,
      });
  }


  @post('/ticket', {
    responses: {
      '200': {
        description: 'Ticket model instance',
        content: {
          'application/json': {
            schema: {
              title: 'CreateTicketResponse',
              type: 'object',
              properties: Util._objectWithProperties(ticketProperty, [
                'orgId',
                'subject',
                'description',
                'status',
                'severity',
                'type',
                'source',
                'tags',
                'attachments',
                'resolutionDate',
                'identityId',
                'requesterName',
                'ticketId',
                'requesterEmail',
                'requesterName',
                'ccEmails',
              ]) as SchemaObject,
            },
          },
        },
      },
      '400': {
        description: 'Bad Request - Missing required fields or invalid data',
      },
      '403': {
        description: 'Forbidden - Invalid organization or unauthorized access',
      },
      '500': {
        description: 'Internal Server Error - Freshdesk API failure',
      },
    },
    summary: "Create a new support ticket",
    description: `Creates a new support ticket in Freshdesk with optional ASB collection, log links, and Kafka notifications.

**Purpose:**
- Create Bug or New Feature tickets in Freshdesk
- Auto-create Freshdesk contacts for requesters
- Generate log URL links for org/venue/infrastructure
- Trigger ASB collection for infrastructure tickets
- Send Kafka notifications for Bug tickets
- Support attachments and embedded images

**Key Validations:**
- Request body must not be empty
- \`orgId\` must be valid and accessible via \`verifyParent()\`
- \`identityId\` must be provided
- \`requesterEmail\` must be provided
- \`status\` must be user-settable for ticket \`type\` (validated via \`StatusCache\`)
- \`ccEmails\` validated against MSP-Admin list; invalid emails silently dropped
- Embedded images in \`description\` are uploaded to S3 with URL replacement

**Auto-populated Fields:**
- \`priority\`: Mapped from \`severity\` using \`severitytoPriorityMapping\`
- \`gatewayurl\`, \`environment\`, \`web_env\`: Set from environment variables
- \`freshworksTicketId\`: Assigned by Freshdesk after creation
- \`createdAt\`, \`updatedAt\`, \`resolutionDate\`: Set from Freshdesk response
- \`read\`: Set to \`true\`
- \`tags\`: Array with \`NODE_ENV\` value
- \`cf_account343401\`: Top MSP org name if resolvable
- Freshdesk contact created if \`freshworksUserId\` is null
- Private notes with log URLs and \`reportError\` details

**Required Fields:**
- \`orgId\`: Organization ID
- \`subject\`: Ticket title
- \`description\`: Ticket description (HTML supported)
- \`status\`: Ticket status ID
- \`severity\`: Severity level (1-4)
- \`category\`: Ticket category
- \`type\`: Bug or New Feature
- \`subCategory\`: Ticket sub-category
- \`identityId\`: User identity ID
- \`requesterEmail\`: Requester email address
- \`requesterName\`: Requester name

**Response:**
Returns created ticket with \`ticketId\`, \`freshworksTicketId\`, \`orgId\`, \`subject\`, \`description\`, \`status\`, \`severity\`, \`type\`, \`attachments\`, etc. Excludes \`isActive\`, \`createdAt\`, \`updatedAt\`, \`commentCount\`.

**Behavior:**
- Creates/reuses Freshdesk contact for requester
- Generates log URLs for infra/venue/org with private notes
- Converts embedded image tags to S3 URLs via \`uploadImage()\`
- Validates \`ccEmails\` against MSP-Admin list from org service
- Creates ticket with attachments (multipart) or JSON payload
- Maps custom fields to \`cf_*\` format for Freshdesk
- Triggers ASB collection via \`entityHandler.getASB_URL()\` with firmware-aware strategy
- Sends Kafka message to \`CLOUD_EVENT_QUEUE_TOPIC\` for Bug tickets

**Error Responses:**
- \`400\`: Missing required fields, invalid status for ticket type
- \`403\`: No access to specified organization
- \`500\`: Freshdesk API errors, S3 upload failures, ASB errors, Kafka failures`,
  })
  @authenticate({
    strategy: 'auth0-jwt',
    options: {scopes: [PERMISSION.TICKET.MANAGE]},
  })
  @tags("APIs")
  async create(
    @requestBody({
      content: {
        'application/json': {
          schema: {
            title: 'CreateTicketRequest',
            type: 'object',
            additionalProperties: false,
            required: [
              'orgId',
              'subject',
              'description',
              'status',
              'severity',
              'category',
              'type',
              'subCategory',
              'identityId',
            ],
            properties: Util._objectWithProperties(ticketProperty, [
              'orgId',
              'subject',
              'description',
              'status',
              'severity',
              'type',
              'source',
              'tags',
              'attachments',
              'identityId',
              'requesterEmail',
              'requesterName',
              'category',
              'subCategory',
              'ticketReference',
              'orgName',
              'venueId',
              'venueName',
              'deviceId',
              'deviceName',
              'networkId',
              'networkName',
              'infraId',
              'infraName',
              'macAddress',
              'reportError',
              'ccEmails',
            ]) as SchemaObject,
          },
        },
      },
    })
    ticket: Omit<Ticket, 'ticketId'>,
  ): Promise<Ticket | undefined | void> {
    try {
      this.info(
        `createTicket: Request body for ticket: ${JSON.stringify(ticket)}`,
      );

      if (!ticket) {
        this.error(`createTicket: Error: No body sent by user`);
        Util.throwCustomError(
          400,
          ErrorMessage.BODY_NOT_SENT,
          ErrorCode.BODY_NOT_SENT,
        );
      }

      if (!ticket.orgId) {
        this.error(`createTicket: Error: orgId missing in request body`);
        Util.throwCustomError(
          400,
          ErrorMessage.TICKET_REQUIRE_ORGANIZATION,
          ErrorCode.TICKET_REQUIRE_ORGANIZATION,
        );
      }

      await this.orgutil.verifyParent(ticket.orgId);
      // this.info(`createTicket: ValidateOrg result: ${validateOrg}`)
      // if (!validateOrg) {
      //   this.error(`createTicket: Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
      //   Util.throwCustomError(
      //     403,
      //     ErrorMessage.INVALID_ORGANIZATION,
      //     ErrorCode.INVALID_ORGANIZATION,
      //   );
      // }

      if (!ticket.identityId) {
        this.error(`createTicket: Error: identityId missing in request body`);
        Util.throwCustomError(
          400,
          ErrorMessage.TICKET_REQUIRE_USER,
          ErrorCode.TICKET_REQUIRE_USER,
        );
      }

      if (!ticket.requesterEmail) {
        this.error(
          `createTicket: Error: requesterEmail missing in request body`,
        );
        Util.throwCustomError(
          400,
          ErrorMessage.TICKET_REQUIRE_EMAIL,
          ErrorCode.TICKET_REQUIRE_EMAIL,
        );
      }

      // Validate status is user-settable for the given ticket type
      if (ticket.status) {
        const allowedStatuses = await this.statusCache.getStatusesByType(ticket.type, true);
        const allowedIds = allowedStatuses.map(s => s.statusId);
        if (!allowedIds.includes(ticket.status)) {
          this.error(`createTicket: Error: Invalid status ${ticket.status} for type ${ticket.type}`);
          Util.throwCustomError(
            400,
            ErrorMessage.INVALID_STATUS,
            ErrorCode.INVALID_STATUS,
          );
        }
      }

      var now: any = new Date().toISOString();
      var yesterday: any = new Date(Date.now() - 86400 * 1000).toISOString();

      let isURLFetch: boolean = false;
      let configData: any = {};
      let macAddress = ticket.macAddress;

      if (ticket.infraId) {
        this.info(`createTicket: Infrastructure id: ${ticket.infraId}`);

        const infraUrl =
          this.ticketapi.getLogURL(
            process.env.NODE_ENV,
            'infra',
            yesterday,
            now,
            ticket.infraId,
          ) || '';
        let syslogs = null as any;
        if (ticket.macAddress) {
          syslogs =
            this.ticketapi.getLogURL(
              process.env.NODE_ENV,
              'syslogs',
              yesterday,
              now,
              ticket.macAddress,
            ) || '';
        }
        var notebody: any = `<a href = ${infraUrl}>Check logs using this link</a><br>${syslogs ? `<a href = ${syslogs}>Check sys logs using the link</a><br>` : ''}`;
        this.info(`createTicket: Logs data : ${JSON.stringify(notebody)}`);
      } else if (ticket.venueId) {
        const venueUrl =
          this.ticketapi.getLogURL(
            process.env.NODE_ENV,
            'venue',
            yesterday,
            now,
            ticket.venueId,
          ) || '';
        var notebody: any = `<a href = ${venueUrl}>Check logs using this link</a>`;
      } else {
        const orgUrl =
          this.ticketapi.getLogURL(
            process.env.NODE_ENV,
            'org',
            yesterday,
            now,
            ticket.orgId,
          ) || '';
        var notebody: any = `<a href = ${orgUrl}>Check logs using this link</a>`;
      }
      var noteData: any = {body: notebody, incoming: true, private: true};

      delete ticket.macAddress;
      ticket.priority = severitytoPriorityMapping[ticket.severity];
      ticket.gatewayurl = process.env.API_GATEWAY_URL;
      ticket.environment = process.env.ENVIRONMENT;
      ticket.web_env = process.env.WEB_ENV;

      if (ticket.description.includes('img')) {
        let input = ticket.description;
        let rex = /<img\s+[^>]*src="([^"]*)"[^>]*>/g;
        let imgs = input.match(rex);

        for (let i = 0; i < imgs.length; i++) {
          var src = this.ticketapi.extractSrcAttribute(imgs[i]);
          var url = await this.ticketapi.uploadImage(src);
          input = input.replace(src, `${url}`);
        }
        ticket.description = input;
      }

      // create contact before ticket creation if it doesn't exists
      const identRes = await this.identityRepository.findOne({
        where: {identityId: ticket.identityId, isActive: true},
      });
      if (identRes != null) {
        ticket.requesterName = identRes.name;
        if (identRes?.freshworksUserId == null) {

          const query = `?email=${identRes?.email}`;
          const existingUser = await this.ticketapi.listContactsByEmail(query);
          if (existingUser?.error) {
            this.info(
              `createTicket: Error: Contact could not be fetched from Freshdesk for user: ${ticket.identityId}: ${JSON.stringify(
                existingUser?.error,
              )}`,
            );
          }

          if (existingUser?.data?.length) {
            let userId = existingUser?.data[0]?.id;
            await this.identityRepository.updateById(ticket?.identityId, {freshworksUserId: userId});

            // get tags value for contact and update it adding the current env
            let contactRes = await this.ticketapi.getContact(userId);
            if (contactRes?.error) {
              this.error(`createTicket: identityId: ${ticket?.identityId} Error fetching contact: ${JSON.stringify(contactRes?.error)}`)
            }
            if (contactRes?.data) {
              let contactTags = contactRes?.data?.tags as any;
              contactTags.push(process.env.NODE_ENV)
              let updateContactRes = await this.ticketapi.updateContact({"tags": contactTags}, userId);
              if (updateContactRes?.error) {
                this.error(`createTicket: identityId: ${ticket?.identityId} Error updating tags for contact: ${JSON.stringify(updateContactRes?.error)}`)
              }
            }
          } else {
            let contactTags = [] as any;
            contactTags.push(process.env.NODE_ENV);
            const newcontactRes = await this.ticketapi.createContact({
              name: identRes?.name,
              email: identRes?.email,
              tags: contactTags
            });
            if (newcontactRes?.error) {
              this.info(
                `createTicket: Error: Contact could not be created in Freshdesk for user: ${ticket.identityId}: ${JSON.stringify(
                  newcontactRes?.error,
                )}`,
              );
            } else if (newcontactRes?.data) {
              let newUserId = newcontactRes?.data?.id;
              await this.identityRepository.updateById(ticket?.identityId, {freshworksUserId: newUserId});
            }
          }
        }
      }

      // Resolve top MSP org once for Freshdesk cf_account343401 and cc_emails validation.
      let topMspId: number | undefined;
      let topMspOrgName: string | undefined;
      try {
        const orgCacheItem = await this.orgCache.get(ticket.orgId);
        if (orgCacheItem?.topMspId) {
          topMspId = orgCacheItem.topMspId;
          const topMspOrg = await this.orgCache.get(topMspId);
          topMspOrgName = topMspOrg?.orgDisplayName;
        }
      } catch (e) {
        this.error(`createTicket: Error resolving top MSP org name: ${Util.stringifyError(e)}`);
      }

      // Validate ccEmails (watchers) against active Identities resident in the top MSP org.
      // FD cc_emails cannot be updated post-creation (see SW-6486), so this is the only chance to set them.
      // Emails are matched exactly (case-sensitive). Any email that fails the check is silently dropped.
      // If topMspId is unresolvable or the local lookup fails, all watchers are dropped.
      if (ticket.ccEmails?.length) {
        const requested = ticket.ccEmails;
        this.info(`createTicket: ccEmails requested: ${JSON.stringify(requested)}`);
        if (!topMspId) {
          this.error(`createTicket: ccEmails - topMspId unresolvable for orgId=${ticket.orgId}; dropping all watchers`);
          ticket.ccEmails = [];
        } else {
          try {
            const topMspIdentities = await this.identityRepository.find({
              where: {orgId: topMspId, isActive: true},
              fields: {email: true},
            });
            const allowedSet = new Set(
              topMspIdentities.map(i => i.email).filter((e): e is string => typeof e === 'string' && e.length > 0),
            );
            this.info(`createTicket: ccEmails - found ${allowedSet.size} active identities under topMspId=${topMspId}`);
            const filtered = requested.filter((e: string) => typeof e === 'string' && allowedSet.has(e));
            const dropped = requested.filter((e: any) => typeof e !== 'string' || !allowedSet.has(e));
            if (dropped.length) {
              this.info(`createTicket: ccEmails - dropped non-eligible watchers: ${JSON.stringify(dropped)}`);
            }
            ticket.ccEmails = filtered;
            this.info(`createTicket: ccEmails - final validated watchers: ${JSON.stringify(filtered)}`);
          } catch (e) {
            this.error(`createTicket: ccEmails - error looking up identities for topMspId=${topMspId}; dropping all watchers: ${Util.stringifyError(e)}`);
            ticket.ccEmails = [];
          }
        }
      }

      var res = {} as any;

      if (ticket?.attachments?.length > 0) {
        const formdata = JSON.parse(JSON.stringify(ticket));
        formdata.email = ticket.requesterEmail;
        formdata.name = ticket.requesterName;
        formdata.categoryNew = ticket.category;
        delete formdata.category;
        delete formdata.requesterName;
        delete formdata.requesterEmail;
        delete formdata.identityId;
        // delete formdata.subCategory;
        // delete formdata.ticketReference;
        if (ticket.reportError) delete formdata.reportError;
        formdata.severity = severityMapping1[ticket.severity];
        if (topMspOrgName) formdata.account343401 = topMspOrgName;
        const data = await this.ticketapi.attachmentForm(formdata);
        this.info(`createTicket: Ticket formdata: ${JSON.stringify(data)}`);
        res = await this.ticketapi.createTicketWithAttachment(data);
        this.ticketapi.deleteFiles(ticket.attachments);
        if (res.error) {
          this.error(
            `createTicket: Error creating ticket in Freshdesk: ${Util.stringifyError(
              res.error,
            )}`,
          );
          Util.throwFreshdeskError(res);
        } else {
          this.info(
            `createTicket: Ticket created in Freshdesk: ${JSON.stringify(
              res.data,
            )}`,
          );
        }

      } else {
        var tags = [] as any;
        tags.push(process.env.NODE_ENV);
        ticket.tags = tags;
        const data = JSON.parse(JSON.stringify(ticket));
        data.email = ticket.requesterEmail;
        data.name = ticket.requesterName;
        data.type = ticket.type;
        data.categoryNew = ticket.category;
        delete data.category;
        delete data.identityId;
        delete data.requesterName;
        delete data.requesterEmail;
        if (data?.attachments?.length === 0) delete data.attachments;
        if (ticket.reportError) delete data.reportError;
        data.severity = severityMapping1[ticket.severity];
        var newObj: any = {};
        const excludedFields = [
          'email',
          'name',
          'subject',
          'description',
          'status',
          'priority',
          'type',
          'source',
          'tags',
          'attachments',
          'identityId',
          'ccEmails',
          // 'ticketReference',
          // 'subCategory',
        ];
        var customFields = Util._objectWithoutProperties(data, excludedFields);
        for (let key in customFields) {
          var key1 = key;
          const i = 'cf_' + key1.toLowerCase();
          newObj[i] = customFields[key];
          delete data[key];
        }
        data.custom_fields = newObj;
        if (topMspOrgName) data.custom_fields.cf_account343401 = topMspOrgName;
        if (data.ccEmails) {
          data.cc_emails = data.ccEmails;
          delete data.ccEmails;
        }
        this.info(
          `createTicket: Request body for ticket: ${JSON.stringify(data)}`,
        );

        res = await this.ticketapi.createTicket(data);
        if (res.error) {
          this.error(
            `createTicket: Error creating ticket in Freshdesk: ${Util.stringifyError(
              res.error,
            )}`,
          );
          Util.throwFreshdeskError(res);
        } else {
          this.info(
            `createTicket: Ticket created in Freshdesk: ${JSON.stringify(
              res.data,
            )}`,
          );
        }
      }

      const noteRes = await this.ticketapi.createNote(noteData, res.data.id);
      if (noteRes.error) {
        this.error(
          `createTicket: Error creating private note in Freshdesk: ${Util.stringifyError(
            noteRes.error,
          )}`,
        );
        Util.throwFreshdeskError(noteRes);
      } else {
        this.info(
          `createTicket: Private note created in Freshdesk: ${JSON.stringify(
            noteRes.data,
          )}`,
        );
      }

      if (ticket.reportError) {
        let errorBody = `Error Details: ${JSON.stringify(
          ticket.reportError,
        )}`;
        let errorNote: any = {body: errorBody, incoming: true, private: true};
        let noteRes = await this.ticketapi.createNote(errorNote, res.data.id);
        if (noteRes.error) {
          this.error(
            `createTicket: Error creating private note in Freshdesk: ${Util.stringifyError(
              noteRes.error,
            )}`,
          );
          Util.throwFreshdeskError(noteRes);
        } else {
          this.info(
            `createTicket: Private note created in Freshdesk: ${JSON.stringify(
              noteRes.data,
            )}`,
          );
        }
      }

      delete ticket.priority;
      delete ticket.gatewayurl;
      delete ticket.env;
      delete ticket.environment;
      delete ticket.web_env;
      if (ticket.reportError) delete ticket.reportError;
      ticket.freshworksTicketId = res.data.id;
      ticket.createdAt = res.data.created_at;
      ticket.updatedAt = res.data.updated_at;
      ticket.resolutionDate = res.data.due_by;
      ticket.attachments = res.data.attachments;
      ticket.read = true;
      var tags = [] as any;
      tags.push(process.env.NODE_ENV);
      ticket.tags = tags;

      if (ticket.venueId) {
        const org = await this.organizationRepository.findOne({
          where: {
            orgId: ticket.orgId,
            isActive: true
          }
        })
        ticket.orgName = org?.orgDisplayName;
      }
      const newticket1 = await this.ticketRepository.create(ticket);

      if (macAddress) {
        this.info(
          `createTicket: Infrastructure mac address: ${macAddress}`,
        );

        let options = {};

        let asbPayload = {macAddress: macAddress, orgId: ticket.orgId} as any;
        if (this.CGW_ENABLED) {
          const siteVenue = await this.venueRepository.findOne({where: {isActive: true, venueId: ticket.venueId}});

          asbPayload['siteId'] = siteVenue?.siteId || 0;

          const callbackMetadata = {
            macAddress,
            identId: newticket1.identityId,
            infraItemId: ticket.infraId,
            ticketId: newticket1.freshworksTicketId,
            venueId: ticket.venueId,
            orgId: ticket.orgId
          };

          let checkFwVersion: any = await this.apiClient.interMicroServiceCall({method: 'GET', url: process.env.FIRMWARE_URL + `/firmware/upgrade/details?infraId=${ticket.infraId}`})
          this.info(`getASB: Firmware version response: ${JSON.stringify(checkFwVersion)}`);
          let fwRes = checkFwVersion?.data || {};
          let infraCategory = fwRes?.infraCategory || 1;
          let putSupportedFw = process.env.CGW_ASB_PUT_AP_VERSION || 'none';
          let isCelesticaSwitch = false;
          if (infraCategory == 2) {
            putSupportedFw = process.env.CGW_ASB_PUT_SWITCH_VERSION || 'none';
            isCelesticaSwitch = await this.ticketapi.isCelesticaSwitch(fwRes?.infraTypeId);
          }

          if (isCelesticaSwitch || (putSupportedFw != 'none' && Object.keys(fwRes).length && fwRes?.firmwareVersion >= putSupportedFw)) {
            this.info(`getASB: Firmware version ${fwRes?.firmwareVersion} supports ASB PUT upload.`);

            const bucket: any = process.env.UPLOAD_BUCKET;
            const timestamp = Date.now();
            const key = `upload/${macAddress}-${timestamp}.tar`;

            let putUrl = await this.s3ClientHandler.getPresignedUrl(bucket,
              key,
              'putObject',
              {customUrl: true},
            );

            putUrl = this.ticketapi.replaceWithFastly(putUrl);

            asbPayload['uri'] = putUrl;
            asbPayload['usePut'] = true;
            options = {
              callback: (response: any) => {
                this.ticketapi.checkCgwResponse(response, {...callbackMetadata, bucket, key, attachToTicket: true});
              }
            };
          } else {
            asbPayload['uri'] = `https://${process.env.API_GATEWAY_URL}/ticket/asb/upload/uuid?ticketId=${newticket1.freshworksTicketId}&macAddress=${macAddress}`;
            asbPayload['usePut'] = false;
            options = {
              callback: (response: any) => {
                if (!response.success) {
                  this.ticketapi.checkCgwResponse(response, callbackMetadata);
                }
              }
            };
          }
          asbPayload['cmdHistory'] = {
            identId: newticket1.identityId,
            infraItemId: ticket.infraId,
            venueId: ticket.venueId,
            orgId: ticket.orgId
          };
        }

        const apConfig: any = await this.entityHandler.getASB_URL(asbPayload, options);
        if (apConfig.error) {
          if (this.CGW_ENABLED) {
            this.error(`createTicket: apConfig Error: ${JSON.stringify(apConfig.error)}`);
          } else {
            this.error(`createTicket: apConfig Error: ${JSON.stringify(Util.getTipGTWError(apConfig.error),)}`);
          }
        } else {
          if (!this.CGW_ENABLED) {
            isURLFetch = true;
            configData = apConfig.data;
          }
        }

        if (isURLFetch) {
          this.ticketapi.onWaiting(
            configData.downLoadURL,
            configData.token,
            configData.serialNumber,
            newticket1.freshworksTicketId || 0,
          );
        }
      }
      var payloadData = {} as any;
      const statusName = await this.statusCache.getNameById(newticket1.status);
      payloadData = {
        "system": {},
        "payload": {
          "payload": {
            "severity": severityMapping1[newticket1.severity].toLowerCase(),
            "ticket_id": newticket1.freshworksTicketId,
            "ticket_reference": newticket1.ticketReference,
            "display_name": ticket?.subject,
            "created_at": Math.floor(Date.now() / 1000),
            "updated_at": Math.floor(Date.now() / 1000),
            "status": statusName || newticket1.status
          },
          "org_id": ticket?.orgId,
          "venue_id": (ticket.venueId === 0) ? null : ticket.venueId,
          "infra_id": (ticket.infraId === 0) ? null : ticket.infraId,
          "timestamp": Math.floor(Date.now() / 1000)
        }
      }

      this.info(`Ticket created webhook payload: ${JSON.stringify(payloadData)}`);

      if (ticket?.type === 'Bug') {
        this.producer.send(
          KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC,
          ticket?.identityId,
          [{
            value: JSON.stringify({
              id: ticket?.identityId,
              message: {
                category: "ticket",
                data: payloadData
              }
            })
          }]
        );
      }
      return Util._objectWithoutProperties(newticket1, [
        'isActive',
        'createdAt',
        'updatedAt',
        'commentCount'
      ]);
    } catch (e) {
      this.error(`createTicket: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get('/ticket/organization/{orgid}', {
    responses: {
      '200': {
        description: 'Array of Ticket model instances',
        content: {
          'application/json': {
            schema: {
              title: 'GetTicketResponse',
              type: 'array',
              items: {
                type: 'object',
                properties: Util._objectWithProperties(ticketProperty, [
                  'orgId',
                  'subject',
                  'description',
                  'status',
                  'severity',
                  'type',
                  'source',
                  'tags',
                  'attachments',
                  'resolutionDate',
                  'identityId',
                  'requesterName',
                  'ticketId',
                  'isActive',
                  'createdAt',
                  'updatedAt',
                  'freshworksTicketId',
                  'committedRelease'
                ]) as SchemaObject,
              },
            },
          },
        },
      },
      '400': {
        description: 'Bad Request - Missing organization ID',
      },
      '403': {
        description: 'Forbidden - No access to organization',
      },
      '404': {
        description: 'Organization not found',
      },
      '500': {
        description: 'Internal Server Error',
      },
    },
    summary: "List tickets for organization with filtering",
    description: `Retrieves paginated tickets for an organization and its children with advanced filtering, search, sorting, and column selection.

**Purpose:**
- Fetch tickets for org and child organizations
- Support venue-based filtering with hierarchy
- Enable flexible search across ticket fields
- Provide custom column selection
- Filter by status, severity, category, type
- Return aggregate counts (Active, Awaiting, Critical, All)

**Key Validations:**
- \`orgid\` must be provided
- User must have access via \`verifyParent()\`
- Organization must exist and be active
- Comma-separated params converted to arrays for SQL IN clauses
- Search term trimmed and lowercased
- \`filter\` enum: Active, Awaiting customer, Critical, All

**Auto-populated Fields:**
- \`offset\`: Defaults to \`offsetProperty.schema.default\`
- \`limit\`: Defaults to \`limitProperty.schema.default\`
- \`orderkey\`: Defaults to \`'ticket.ticket_id'\`
- \`order\`: Defaults to \`'DESC'\`
- \`columns\`: Defaults to \`ticketColumnProperty.schema.default\`
- \`filter\`: Defaults to \`'All'\`
- Status names mapped from IDs via \`StatusCache\`
- Child org IDs included from \`orgRes.children\`
- Venue children included if \`venueId\` provided
- \`counts\` only populated when \`offset === 0\`

**Required Fields:**
- Path parameter \`orgid\`: Organization ID

**Query/Path Parameters:**
- \`orgid\` (path, required): Organization ID
- \`status\` (query): Comma-separated status IDs/names
- \`open\` (query, boolean, default: true): Exclude closed tickets
- \`severity\`, \`requesterName\`, \`category\`, \`subCategory\` (query): Comma-separated filters
- \`offset\`, \`limit\` (query): Pagination
- \`columns\` (query): Comma-separated column names (Ticket, Status, Severity, Title, Organization, Venue, Updated, Reportedby, Category, Sub-Category, Ticket reference, Committed Release)
- \`search\` (query): Search term
- \`order\`, \`orderkey\` (query): Sorting
- \`filter\` (query, enum, default: All): Active/Awaiting customer/Critical/All
- \`ticketid\`, \`infraId\`, \`networkId\`, \`venueId\` (query): ID filters
- \`view\` (query, enum): Network/Business/Deployment
- \`type\` (query, enum): Bug/New Feature

**Response:**
Returns object with \`tickets\` array and \`counts\` object (only when \`offset === 0\`). Counts include \`active\`, \`awaitingCustomer\`, \`critical\`, \`all\`. Tickets include selected columns plus \`ticketId\`, \`freshworksTicketId\`, \`read\`.

**Behavior:**
- Validates org access and existence
- Builds dynamic SQL with WHERE clauses
- Includes child orgs from \`orgRes.children\`
- For \`venueId\`: includes venue children
- Maps status IDs to names via \`StatusCache\`
- Joins status table when needed for sorting/search
- \`Reportedby\` column auto-includes \`requesterEmail\`
- Executes parallel queries: main tickets + counts
- Count query only when \`offset === 0\`
- Uses recursive CTE for org hierarchy

**Error Responses:**
- \`400\`: Missing \`orgid\`
- \`403\`: No access to organization
- \`404\`: Organization not found
- \`500\`: Database errors, cache failures`,
  })
  @authenticate({
    strategy: 'auth0-jwt',
    options: {scopes: [PERMISSION.TICKET.VIEW]},
  })
  @tags("APIs")
  async find(
    @param({
      name: 'status',
      in: 'query',
      description: 'status of tickets',
      schema: {type: 'string'},
    })
    status: string,
    @param({
      name: 'open',
      in: 'query',
      description: 'Open and Resolved tickets',
      schema: {type: 'boolean', default: true},
    })
    open: boolean,
    @param({
      name: 'severity',
      in: 'query',
      description: 'severity',
      schema: {type: 'string'},
    })
    severity: string,
    @param({
      name: 'requesterName',
      in: 'query',
      description: 'requesterName',
      schema: {type: 'string'},
    })
    requesterName: string,
    @param(offsetProperty) offset: number,
    @param(limitProperty) limit: number,
    @param(ticketColumnProperty) columns: string,
    @param(searchProperty) search: string,
    @param(orgIdPathProperty) orgid: number,
    @param(orderProperty) order: string,
    @param(orderkeyProperty) orderkey: string,
    @param({
      name: 'filter',
      in: 'query',
      description: 'Filter type',
      schema: {
        type: 'string',
        enum: ['Active', 'Awaiting customer', 'Critical', 'All'],
        default: 'All',
      },
    })
    filter: string,
    @param({
      name: 'ticketid',
      in: 'query',
      description: 'ticketid',
      required: false,
      schema: {type: 'integer'},
    })
    ticketid: number,
    @param({
      name: 'infraId',
      in: 'query',
      description: 'infraId',
      required: false,
      schema: {type: 'integer'},
    })
    infraId: number,
    @param({
      name: 'networkId',
      in: 'query',
      description: 'networkId',
      required: false,
      schema: {type: 'integer'},
    })
    networkId: number,
    @param({
      name: 'venueId',
      in: 'query',
      description: 'venueId',
      schema: {type: 'number', minimum: 1},
    })
    venueId: number,
    @param({
      name: 'category',
      in: 'query',
      description: 'category',
      schema: {type: 'string'},
    })
    category: string,
    @param({
      name: 'subCategory',
      in: 'query',
      description: 'sub category',
      schema: {type: 'string'},
    })
    subCategory: string,
    @param({
      name: 'view',
      in: 'query',
      description: 'view type',
      schema: {type: 'string', enum: ['Network', 'Business', 'Deployment']},
    })
    view: string,
    @param({
      name: 'type',
      in: 'query',
      description: 'Type of tickets to filter',
      schema: {type: 'string', enum: ['Bug', 'New Feature']},
    })
    type: string,
  ): Promise<Ticket[] | undefined> {
    try {
      offset = offset ? offset : offsetProperty.schema.default;
      limit = limit ? limit : limitProperty.schema.default;
      orderkey = orderkey ? orderkey : 'ticket.ticket_id';
      order = order ? order : 'DESC';
      search = search ? search.trim().toLowerCase() : search;
      columns = columns ? columns : ticketColumnProperty.schema.default;
      if (!orgid) {
        this.error(`getOrgTickets: orgid missing from request body`);
        Util.throwCustomError(
          400,
          ErrorMessage.TICKET_REQUIRE_ORGANIZATION,
          ErrorCode.TICKET_REQUIRE_ORGANIZATION,
        );
      }

      const validateOrg = await this.orgutil.verifyParent(orgid);
      this.info(`getOrgTickets: ValidateOrg result: ${validateOrg}`);
      if (!validateOrg) {
        this.error(
          `getOrgTickets: Error: ${ErrorMessage.INVALID_ORGANIZATION}`,
        );
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION,
        );
      }

      const orgRes: any = await this.organizationRepository.findOne({
        where: {orgId: orgid, isActive: true},
      });
      if (!orgRes) {
        this.error(
          `getOrgTickets: Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`,
        );
        Util.throwCustomError(
          404,
          ErrorMessage.ORGANIZATION_NOT_FOUND,
          ErrorCode.ORGANIZATION_NOT_FOUND,
        );
      }

      const statusArray: any = this.ticketapi.toArray(status, true);
      const severityArray: any = this.ticketapi.toArray(severity, true);
      const requesterArray: any = this.ticketapi.toArray(requesterName, false);
      const categoryArray: any = this.ticketapi.toArray(category, false);
      const subCategoryArray: any = this.ticketapi.toArray(subCategory, false);

      // Construct filter query
      const closedId = await this.statusCache.getIdByName('Closed');
      const awaitingCustomerId = await this.statusCache.getIdByName('Awaiting Customer');
      let filterQuery = '';
      filter = filter || 'All'; // Default to 'All' if filter is not provided
      switch (filter) {
        case 'Active':
          filterQuery = `and status != ${closedId} `;
          break;
        case 'Awaiting customer':
          filterQuery = `and status = ${awaitingCustomerId} `;
          break;
        case 'Critical':
          filterQuery = `and severity = 3 `;
          break;
        case 'All':
          filterQuery = '';
          break;
        default:
          throw new Error('Invalid filter type provided.');
      }

      let openQuery = '';
      if (open) {
        filterQuery += `and status not in(${closedId})`;
      }

      let statusQuery = '';
      if (status) {
        statusQuery = statusArray.length
          ? ` and status in(${statusArray.join()})`
          : '';
      }

      let severityQuery = '';
      if (severity) {
        severityQuery = severityArray.length
          ? `and severity in(${severityArray.join()})`
          : '';
      }

      let categoryQuery = '';
      if (category) {
        categoryQuery = categoryArray.length
          ? `and category in(${categoryArray.join()})`
          : '';
      }

      let subCategoryQuery = '';
      if (subCategory) {
        subCategoryQuery = subCategoryArray.length
          ? `and sub_category in(${subCategoryArray.join()})`
          : '';
      }

      let requesterQuery = '';
      if (requesterName) {
        requesterQuery = requesterArray.length
          ? `and requester_name in(${requesterArray.join()})`
          : '';
      }

      let searchQuery = '';
      if (search) {
        searchQuery = this.ticketapi.buildSearchQuery(search, columns);
      }

      let viewQuery = '';
      if (view) {
        if (view == 'Deployment') {
          viewQuery = ` and category = 'Deployment'`;
        }
      }

      let innerQueryStatus = '';
      let handleNull = '';
      let secondarySort = '';

      if (orderkey == 'status') {
        orderkey = 'status.name';
        secondarySort = `, ticket.freshworks_ticket_id ${order}`;
      }
      if (orderkey == 'requesterName') {
        orderkey = `requester_name ${order}, freshworks_ticket_id`;
        // innerQueryStatus =
        // 'inner join public."status" as status on status.status_id = ticket.status';
      }
      if (orderkey == 'createdAt') {
        orderkey = 'created_at';
      }
      if (orderkey == 'updatedAt') {
        orderkey = 'updated_at';
      }
      if (orderkey == 'subCategory') {
        orderkey = `sub_category ${order}, freshworks_ticket_id`;
      }
      if (orderkey == 'ticketReference') {
        orderkey = 'ticket_reference';
        handleNull = order ? 'NULLS LAST' : '';
      }
      if (orderkey == 'orgName') {
        orderkey = `org_name ${order}, freshworks_ticket_id `;
        // innerQueryStatus =
        //   'inner join public."status" as status on status.status_id = ticket.status';
      }
      if (orderkey == 'venueName') {
        orderkey = `venue_name ${order}, freshworks_ticket_id`;
      }
      if (orderkey == 'committedRelease' || orderkey == 'Committed Release') {
        orderkey = `committed_release ${order}, freshworks_ticket_id`;
      }

      if (orderkey == 'severity' || orderkey == 'category') {
        secondarySort = `,freshworks_ticket_id ${order}`;
      }





      let typeQuery = '';
      let typeSelectClause = '';
      if (type) {
        typeQuery = `and ticket.type = '${type}'`;
        typeSelectClause = `ticket.type,`;
      }
      let ticketQuery = '';
      if (ticketid) {
        ticketQuery = `and ticket.freshworks_ticket_id = ${ticketid}`;
      }
      let infraQuery = '';
      if (infraId) {
        infraQuery = `and ticket.infra_id = ${infraId}`;
      }
      let networkQuery = '';
      if (networkId) {
        networkQuery = `and ticket.network_id = ${networkId}`;
      }

      if (searchQuery || orderkey == 'status.name' || columns?.includes('Status')) {
        innerQueryStatus =
          'inner join public."status" as status on status.status_id = ticket.status';
      }

      var whereQuery = `ticket.org_id = ${orgid}`;
      var venueNameQuery = ``;
      if (venueId) {
        whereQuery = `ticket.venue_id = ${venueId}`;
        venueNameQuery = `ticket.venue_id as "venueId", ticket.venue_name as "venueName",`;
        const venueRes: any = await this.venueRepository.findOne({
          where: {isActive: true, venueId: venueId},
        });
        //if (venueRes?.venueType == 1) {
        var venueArray = [] as any;
        if (venueRes?.children?.length > 0) {
          venueArray = venueRes?.children;
        }
        venueArray.push(venueId);
        whereQuery = `ticket.venue_id in (${venueArray.join(',')})`;
        //}
      } else {
        venueNameQuery = `coalesce(ticket.venue_name, '') as "venueName",`;

        const childOrgIds = orgRes.children ? orgRes.children : [];
        let allOrgIds = [orgid, ...childOrgIds];
        let orgIdsInClause = allOrgIds.join(',');

        whereQuery = `ticket.org_id in (${orgIdsInClause})`;

      }

      const allowedColumnsMap: any = {
        Ticket: 'ticket.ticket_id as "ticketId"',
        Status: 'status, status.name as "statusName"',
        Severity: 'severity',
        Title: 'ticket.subject',
        Description: 'ticket.description',
        Organization: 'coalesce(ticket.org_name, \'\') as "orgName"',
        Venue: venueId
          ? 'ticket.venue_id as "venueId", ticket.venue_name as "venueName"'
          : 'coalesce(ticket.venue_name, \'\') as "venueName"',
        Updated: 'ticket.updated_at as "updatedAt"',
        //Comment: 'ticket.comment',
        Reportedby: 'ticket.requester_name as "requesterName"',
        ReportedByEmail: 'ticket.requester_email as "requesterEmail"',
        Category: 'ticket.category',
        'Sub-Category': 'ticket.sub_category as "subCategory"',
        'Ticket reference':
          'coalesce(ticket.ticket_reference, \'\') as "ticketReference"',
        'Committed Release': 'ticket.committed_release as "committedRelease"',
      };


      const selectedColumns = columns
        ? columns
          .split(',')
          .map(col => {
            if (col.trim() === 'Reportedby') {
              return [
                allowedColumnsMap[col.trim()], // Include "Reportedby"
                allowedColumnsMap['ReportedByEmail'], // Automatically include "RequesterEmail"
              ];
            }
            return allowedColumnsMap[col.trim()]; // Default mapping
          })
          .flat() // Flatten the array if "Reportedby" added multiple entries
          .filter(field => field) // Remove undefined fields
        : Object.values(allowedColumnsMap);

      const selectClause = selectedColumns.join(', ');
      const includeComment = columns
        ?.split(',')
        .map(col => col.trim())
        .includes('Comment');

      const commentCount = includeComment ? `ticket.comment_count as "commentCount",` : '';

      // main query
      const queryString = `select
      ticket.ticket_id as "ticketId",
      ticket.freshworks_ticket_id as "freshworksTicketId",
      ticket.read,
      ${commentCount}
      ${typeSelectClause}
			${selectClause}
			from public."Ticket" ticket
			${innerQueryStatus}
			where ${whereQuery} and ticket.is_active = true
			${filterQuery} ${statusQuery} ${severityQuery} ${categoryQuery} ${subCategoryQuery} ${requesterQuery} ${searchQuery} ${ticketQuery} ${infraQuery} ${networkQuery} ${viewQuery} ${typeQuery}
			order by ${orderkey}  ${order} ${secondarySort} ${handleNull} LIMIT ${limit} OFFSET ${offset};`;

      // filter count query
      const countQuery = `
      with
      ticketdata as(
      select
     (case when status != ${closedId} then true else false end) as active,
     (case when status = ${awaitingCustomerId} then true else false end) as awaiting_customer,
     (case when (severity = 3) then true else false end) as critical
   from "Ticket" ticket
   ${innerQueryStatus}
   where ticket.is_active = true ${typeQuery}
     and ${whereQuery}
     ${categoryQuery}
     ${viewQuery}
     ${searchQuery}
   group by ticket.ticket_id
 )
 select
   count(case when active is true then 1 end)::integer as "Active",
   count(case when awaiting_customer is true then 1 end)::integer as "AwaitingCustomer",
   count(case when critical is true then 1 end)::integer as "Critical",
   count(*)::integer as "All"
 from ticketdata
      `;



      let countsPromise;

      // Decide whether to execute `countQuery` based on `offset`
      if (offset === 0) {
        countsPromise = this.DataSource.execute(countQuery);
      } else {
        countsPromise = Promise.resolve([]);
      }

      const [res, counts] = await Promise.all([
        this.DataSource.execute(queryString),
        countsPromise,
      ]);

      const response: any = {
        tickets: res,
        counts: offset === 0 && counts.length > 0
          ? {
            active: counts[0].Active || 0,
            awaitingCustomer: counts[0].AwaitingCustomer || 0,
            critical: counts[0]?.Critical || 0,
            all: counts[0]?.All || 0,
          }
          : {}, // Empty counts when offset !== 0
      };

      return response;
      //   const [res, counts] = await Promise.all(
      //     [
      //       this.DataSource.execute(queryString),
      //       this.DataSource.execute(countQuery),
      //     ]
      //   )
      //   var response = {} as any;
      //   response['tickets'] = res.length > 0 ? res : [];

      //   const countRes = {
      //       active:  counts[0].Active || 0,
      //       awaitingfeedback: counts[0].AwaitingFeedback || 0,
      //       critical: counts[0]?.Critical || 0,
      //       all: counts[0]?.All || 0,
      //   }
      //  response['counts'] = offset === 0 ? countRes : {};
      //  return response;
    } catch (e) {
      this.error(`getOrgTickets: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }


  @get('/ticket/{id}/comment', {
    responses: {
      '200': {
        description: 'get conversations',
        content: {
          'application/json': {
            schema: {
              title: 'GetConversationsResponse',
              type: 'object',
            },
          },
        },
      },
      '404': {
        description: 'Ticket not found',
      },
      '500': {
        description: 'Internal Server Error - Freshdesk API failure',
      },
    },
    summary: "Get latest public comment for a ticket",
    description: `Fetches the most recent public conversation from Freshdesk and updates local comment count.

**Purpose:**
- Retrieve the latest public (non-private) conversation for a ticket
- Update local \`comment_count\` to 0 if no public comments exist

**Key Validations:**
- \`id\` must be a valid Freshdesk ticket ID
- Ticket must exist in Freshdesk
- Filters private conversations to return only public entries

**Required Fields:**
- Path parameter \`id\`: Freshdesk ticket ID

**Path Parameters:**
- \`id\` (number, minimum: 1): Freshdesk ticket ID

**Response:**
Returns latest public conversation object with fields like \`id\`, \`body\`, \`user_id\`, \`created_at\`, etc. Returns empty object if no public conversations exist.

**Behavior:**
- Calls \`ticketapi.getLatestConversations(id)\` to fetch conversations from Freshdesk
- Filters out private conversations
- If public conversations exist, returns the latest one
- Updates local DB: sets \`comment_count = 0\` if no public conversations
- Returns empty object if no conversations found

**Error Responses:**
- \`404\`: Ticket not found in Freshdesk
- \`500\`: Freshdesk API errors, database update failures`,
  })
  @authenticate({
    strategy: 'auth0-jwt',
    options: {scopes: [PERMISSION.TICKET.VIEW]},
  })
  @tags("APIs")
  async getLastComment(
    @param({
      name: 'id',
      in: 'path',
      required: true,
      description: 'Ticket id',
      schema: {type: 'number', minimum: 1},
    })
    id: number
  ): Promise<any> {
    try {
      const response: any = await this.ticketapi.getLatestConversations(
        id,
      );
      if (response.error) {
        this.error(
          `getConversationById:  Error in get conversation by ticket id: ${Util.stringifyError(
            response.error,
          )}`,
        );
        Util.throwFreshdeskError(response)
      }
      const conversations: any = response?.data; // Assuming Freshdesk returns an array of conversations
      if (conversations && conversations.length > 0) {

        const publicConversations: any[] = conversations.filter(
          (conversation: any) => conversation.private !== true,
        );

        if (publicConversations.length > 0) {
          const lastConversation: any = publicConversations[publicConversations.length - 1];       // return lastConversation

          const userId: any = lastConversation.user_id;
          const user: any = await this.identityRepository.findOne({
            where: {freshworksUserId: userId, isActive: true},
          });

          if (!user) {
            var res = await this.ticketapi.getContact(userId);
            if (!res.error) {
              var name = res?.data?.name;
            } else {
              res = await this.ticketapi.getAgent(userId);
              var name = res?.data?.contact?.name;
            }
          }

          // Add `name` and `identity_id` to the comment object
          return {
            ...lastConversation,
            name: !user ? name : user?.name,
            identity_id: !user ? "" : user?.identityId,
          };

        }
        this.debug(`No public conversation found for freshdesk id: ${id}`);
        await this.DataSource.execute(`update "Ticket" set comment_count = 0 where freshworks_ticket_id = $1`, [id]);
        return {}

      }
      this.debug(`No Conversation Found for freshdesk id: ${id}`);
      await this.DataSource.execute(`update "Ticket" set comment_count = 0 where freshworks_ticket_id = $1`, [id]);
      return {}; // No conversations
    } catch (e) {
      this.error(`getConversations: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get('/ticket/{id}', {
    responses: {
      '200': {
        description: 'Ticket model instance',
        content: {
          'application/json': {
            schema: {
              title: 'GetTicketResponse',
              type: 'object',
              properties: {
                ...Util._objectWithProperties(ticketProperty, [
                  'orgId',
                  'subject',
                  'description',
                  'status',
                  'priority',
                  'severity',
                  'type',
                  'source',
                  'attachments',
                  'identityId',
                  'requesterName',
                  'ticketId',
                  'createdAt',
                  'updatedAt',
                ]),
                watchers: watcherArrayProperty,
              } as SchemaObject,
            },
          },
        },
      },
      '403': {
        description: 'Forbidden - No access to organization',
      },
      '404': {
        description: 'Ticket not found',
      },
      '500': {
        description: 'Internal Server Error',
      },
    },
    summary: "Get ticket details by ID",
    description: `Retrieves full ticket details from local DB and Freshdesk, marks as read, sends Kafka notification, and enriches watchers.

**Purpose:**
- Fetch complete ticket details by Freshdesk ticket ID
- Mark ticket as read in local DB
- Send Kafka notification with updated unread count
- Enrich \`ccEmails\` into \`watchers\` array with names
- Get latest attachments from Freshdesk

**Key Validations:**
- Ticket must exist in local DB with \`isActive = true\`
- User must have access to ticket's organization via \`verifyParent()\`
- \`freshworksTicketId\` must exist in Freshdesk

**Auto-populated Fields:**
- \`read\`: Set to \`true\` after retrieval
- \`freshworks_userId\`: Added from Identity table
- \`attachments\`: Fetched from Freshdesk (latest version)
- \`watchers\`: Array of objects with \`email\` and \`name\` enriched from \`ccEmails\` + Identity table
- Kafka message sent to \`SEND_EVENT\` topic with category \`SUPPORT_REPLY\`

**Required Fields:**
- Path parameter \`id\`: Freshdesk ticket ID

**Path Parameters:**
- \`id\` (number, minimum: 1): Freshdesk ticket ID

**Response:**
Returns ticket with all fields from local DB plus \`freshworks_userId\`, \`attachments\` (from Freshdesk), and \`watchers\` array. Excludes \`isActive\`, \`githubId\`, \`tags\`, \`resolutionDate\`, \`ccEmails\`.

**Behavior:**
- Finds ticket in local DB by \`freshworksTicketId\`
- Validates org access via \`orgutil.verifyParent()\`
- Updates \`read = true\` in local DB
- Calculates unread count for org
- Sends Kafka message to \`SEND_EVENT\` topic with \`SUPPORT_REPLY\` category
- Fetches latest ticket data from Freshdesk (attachments)
- Enriches \`ccEmails\` into \`watchers\` array by joining Identity table for names
- If no name found, uses empty string for watcher name

**Error Responses:**
- \`403\`: No access to ticket organization
- \`404\`: Ticket not found in local DB
- \`500\`: Freshdesk API errors, Kafka failures, database errors`,
  })
  @authenticate({
    strategy: 'auth0-jwt',
    options: {scopes: [PERMISSION.TICKET.VIEW]},
  })
  @tags("APIs")
  async findById(
    @param(ticketIdPathProperty) id: number,
  ): Promise<Ticket | undefined> {
    try {
      const res1 = await this.ticketRepository.findOne({
        where: {freshworksTicketId: id, isActive: true},
      });
      if (!res1) {
        this.error(`getTicketById: Error: ${ErrorMessage.TICKET_NOT_FOUND}`);
        Util.throwCustomError(
          404,
          ErrorMessage.TICKET_NOT_FOUND,
          ErrorCode.TICKET_NOT_FOUND,
        );
      }
      this.info(
        `getTicketById: Freshdesk ticket id: ${JSON.stringify(
          res1?.freshworksTicketId,
        )}`,
      );

      const validateOrg = await this.orgutil.verifyParent(
        res1?.orgId ? res1?.orgId : -1,
      );
      this.info(`getTicketById: ValidateOrg result: ${validateOrg}`);
      if (!validateOrg) {
        this.error(
          `getTicketById: Error: ${ErrorMessage.INVALID_ORGANIZATION}`,
        );
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION,
        );
      }

      await this.ticketRepository.updateById(res1?.ticketId, {read: true});
      this.info(`getTicketById: Ticket read updated`);

      const countRes = await this.DataSource.execute(
        `select count(*) from public."Ticket" where org_id = $1 and is_active = true and read = false`, [res1?.orgId],
      );
      const identId: any = res1?.identityId;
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
                    orgId: res1?.orgId,
                    count: countRes[0]?.count
                  },
                },
              },
            },
          })
        }]
      );

      const res = await this.ticketapi.getTicketById(id, null);
      if (res.error) {
        this.error(
          `getTicketById:  Error in get ticket by id: ${Util.stringifyError(
            res.error,
          )}`,
        );
        Util.throwFreshdeskError(res);
      } else {
        this.info(
          `getTicketById:  Ticket in Freshdesk: ${JSON.stringify(res.data)}`,
        );
      }

      const newRes = Util._objectWithoutProperties(res1, [
        'isActive',
        'githubId',
        'tags',
        'resolutionDate',
        'ccEmails',
      ]);

      const identityId1 = res1?.identityId;
      const identRes = await this.identityRepository.findOne({
        where: {identityId: identityId1, isActive: true},
      });
      const freshworks_user_id = identRes?.freshworksUserId;
      newRes.freshworks_userId = freshworks_user_id;
      newRes.attachments = res?.data?.attachments;

      // Enrich stored cc_emails into a watchers array with each user's name from the local Identity table.
      if (res1?.ccEmails?.length) {
        const watcherIdentities = await this.identityRepository.find({
          where: {email: {inq: res1.ccEmails}, isActive: true},
        });
        const emailToName = new Map<string, string>(
          watcherIdentities.map(i => [i.email, i.name]),
        );
        newRes.watchers = res1.ccEmails.map(e => ({email: e, name: emailToName.get(e) ?? ''}));
      } else {
        newRes.watchers = [];
      }

      this.info(`getTicketById: newRes: ${JSON.stringify(newRes)}`);
      return newRes;
    } catch (e) {
      this.error(`getTicketById:  Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @post('/ticket/{id}/forward', {
    responses: {
      '200': {
        description: 'Ticket forward success',
        content: {
          'application/json': {
            schema: {
              title: 'ForwardTicketResponse',
              type: 'object',
              properties: Util._objectWithProperties(forwardProperty, [
                'body',
                'body_text',
                'id',
                'incoming',
                'private',
                'userId',
                'support_email',
                'source',
                'category',
                'ticket_id',
                'to_emails',
                'from_email',
                'cc_emails',
                'bcc_emails',
                'created_at',
                'updated_at',
                'attachments',
                'deleted',
                'has_quoted_text',
              ]) as SchemaObject,
            },
          },
        },
      },
      '403': {
        description: 'Forbidden - No access to organization',
      },
      '404': {
        description: 'Ticket not found',
      },
      '500': {
        description: 'Internal Server Error - Freshdesk API failure',
      },
    },
    summary: "Forward ticket to external emails",
    description: `Forwards a ticket notification with link to specified email addresses via Freshdesk.

**Purpose:**
- Share ticket with external users via email
- Send formatted notification with ticket link
- Create Freshdesk conversation record of forward action

**Key Validations:**
- Ticket must exist in local DB with \`isActive = true\`
- User must have access to ticket's organization via \`verifyParent()\`
- \`to_emails\` must be provided in request body

**Auto-populated Fields:**
- \`body\`: HTML formatted message with ticket link and requester name
- Message format: "Please take a look at ticket #ticketId raised by requesterName"

**Required Fields:**
- Path parameter \`id\`: Local ticket ID
- Request body \`to_emails\`: Array of email addresses

**Path Parameters:**
- \`id\` (number, minimum: 1): Local ticket ID (not Freshdesk ID)

**Response:**
Returns Freshdesk conversation object with \`body\`, \`id\`, \`to_emails\`, \`created_at\`, \`updated_at\`, \`attachments\`, etc. Excludes \`incoming\`, \`cloud_files\`, \`last_edited_at\`, \`last_edited_user_id\`, \`email_failure_count\`, \`outgoing_failures\`.

**Behavior:**
- Finds ticket by local \`ticketId\` (not \`freshworksTicketId\`)
- Validates org access via \`orgutil.verifyParent()\`
- Constructs HTML body with Freshdesk ticket link
- Calls \`ticketapi.forwardTicket()\` to create forward conversation in Freshdesk
- Links to \`CONSTANT.FRESHDESK_ROUTE.TICKET\` + Freshdesk ID

**Error Responses:**
- \`403\`: No access to ticket organization
- \`404\`: Ticket not found
- \`500\`: Freshdesk API errors`,
  })
  @authenticate({
    strategy: 'auth0-jwt',
    options: {scopes: [PERMISSION.TICKET.MANAGE]},
  })
  @tags("APIs")
  async forward(
    @param(ticketIdPathProperty) id: number,
    @requestBody({
      content: {
        'application/json': {
          schema: {
            title: 'ForwardTicketRequest',
            type: 'object',
            additionalProperties: false,
            required: ['to_emails'],
            properties: Util._objectWithProperties(forwardProperty, [
              'to_emails',
            ]) as SchemaObject,
          },
        },
      },
    })
    email: Omit<Ticket, 'ticketId'>,
  ): Promise<any> {
    try {
      const res2 = await this.ticketRepository.findOne({
        where: {ticketId: id, isActive: true},
      });
      if (!res2) {
        this.error(`forwardTicket: Error: ${ErrorMessage.TICKET_NOT_FOUND}`);
        Util.throwCustomError(
          404,
          ErrorMessage.TICKET_NOT_FOUND,
          ErrorCode.TICKET_NOT_FOUND,
        );
      }

      this.info(
        `forwardTicket: Freshdesk ticket id: ${JSON.stringify(
          res2?.freshworksTicketId,
        )}`,
      );

      const validateOrg = await this.orgutil.verifyParent(
        res2?.orgId ? res2?.orgId : -1,
      );
      this.info(`forwardTicket: ValidateOrg result: ${validateOrg}`);
      if (!validateOrg) {
        this.error(
          `forwardTicket: Error: ${ErrorMessage.INVALID_ORGANIZATION}`,
        );
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION,
        );
      }

      const ticketId = res2?.freshworksTicketId;
      const name = res2?.requesterName;
      const bodystring = `<div style=\"font-family:-apple-system, BlinkMacSystemFont, Segoe UI, Roboto, Helvetica Neue, Arial, sans-serif; font-size:14px;\"><p>Please take a look at ticket <a href=\"${CONSTANT.FRESHDESK_ROUTE.TICKET}/${ticketId}\">#${ticketId}</a> raised by ${name}</p></div>`;
      const data = {body: bodystring, to_emails: email.to_emails};
      const res = await this.ticketapi.forwardTicket(data, ticketId);
      if (res.error) {
        this.error(
          `forwardTicket: Error in forward ticket: ${Util.stringifyError(
            res.error,
          )}`,
        );
        Util.throwFreshdeskError(res.error.response);
      } else {
        this.info(
          `forwardTicket: Ticket forwarded: ${JSON.stringify(res.data)}`,
        );
      }
      return Util._objectWithoutProperties(res.data, [
        'incoming',
        'cloud_files',
        'last_edited_at',
        'last_edited_user_id',
        'email_failure_count',
        'outgoing_failures',
      ]);
    } catch (e) {
      this.error(`forwardTicket: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @post('/ticket/{id}/reply', {
    responses: {
      '200': {
        description: 'Ticket reply success',
        content: {
          'application/json': {
            schema: {
              title: 'CreateReplyResponse',
              type: 'object',
              properties: Util._objectWithProperties(replyProperty, [
                'body',
                'body_text',
                'id',
                'user_id',
                'from_email',
                'cc_emails',
                'bcc_emails',
                'ticket_id',
                'replied_to',
                'attachments',
                'created_at',
                'updated_at',
              ]) as SchemaObject,
            },
          },
        },
      },
      '403': {
        description: 'Forbidden - No access to organization',
      },
      '404': {
        description: 'Ticket not found',
      },
      '500': {
        description: 'Internal Server Error - Freshdesk API failure',
      },
    },
    summary: "Reply to a ticket with optional attachments",
    description: `Creates a public reply (note) on a Freshdesk ticket with support for attachments and embedded images.

**Purpose:**
- Add public conversation to a ticket
- Support file attachments via multipart upload
- Upload embedded images to S3 with URL replacement
- Auto-create Freshdesk contact if missing
- Update local ticket \`updatedAt\` and \`commentCount\`

**Key Validations:**
- Ticket must exist with \`freshworksTicketId\` matching \`id\` and \`isActive = true\`
- User must have access to ticket's organization via \`verifyParent()\`
- \`body\` must be provided in request
- \`identityId\` must be provided to identify the replier

**Auto-populated Fields:**
- \`incoming\`: Set to \`true\`
- \`private\`: Set to \`false\` (public reply)
- \`user_id\`: Resolved from Identity table's \`freshworksUserId\`
- \`updatedAt\`: Updated to current timestamp in local DB
- \`commentCount\`: Incremented by 1 in local DB
- Embedded images in \`body\` uploaded to S3 with URL replacement
- Freshdesk contact created if \`freshworksUserId\` is null

**Required Fields:**
- Path parameter \`id\`: Freshdesk ticket ID
- Request body \`body\`: Reply message (HTML supported)
- Request body \`identityId\`: Identity ID of replier

**Path Parameters:**
- \`id\` (number, minimum: 1): Freshdesk ticket ID

**Response:**
Returns Freshdesk note object with \`id\`, \`body\`, \`user_id\`, \`ticket_id\`, \`attachments\`, \`created_at\`, \`updated_at\`, etc.

**Behavior:**
- Finds ticket by \`freshworksTicketId\`
- Validates org access via \`orgutil.verifyParent()\`
- Resolves \`freshworksUserId\` from Identity table; creates Freshdesk contact if null
- Extracts embedded image sources from \`body\` using regex
- Uploads images to S3 via \`ticketapi.uploadImage()\` and replaces URLs
- If \`attachments\` provided: creates multipart formdata and calls \`createNoteWithAttachment()\`
- If no attachments: creates JSON note via \`createNote()\`
- Updates local ticket: \`updatedAt\` and \`commentCount\`
- Deletes temporary attachment files via \`deleteFiles()\`

**Error Responses:**
- \`403\`: No access to ticket organization
- \`404\`: Ticket not found
- \`500\`: Freshdesk API errors, S3 upload failures, attachment processing errors`,
  })
  @authenticate({
    strategy: 'auth0-jwt',
    options: {scopes: [PERMISSION.TICKET.MANAGE]},
  })
  @tags("APIs")
  async createReply(
    @param(ticketIdPathProperty) id: number,
    @requestBody({
      content: {
        'application/json': {
          schema: {
            title: 'CreateReplyRequest',
            type: 'object',
            required: ['body'],
            properties: Util._objectWithProperties(replyCreateProperty, [
              'body',
              'attachments',
              'identityId',
            ]) as SchemaObject,
          },
        },
      },
    })
    reply: Omit<Ticket, 'ticketId'>,
  ): Promise<any> {
    try {
      const res1: any = await this.ticketRepository.findOne({
        where: {freshworksTicketId: id, isActive: true},
      });
      if (!res1) {
        this.error(`replyTicket: Error: ${ErrorMessage.TICKET_NOT_FOUND}`);
        Util.throwCustomError(
          404,
          ErrorMessage.TICKET_NOT_FOUND,
          ErrorCode.TICKET_NOT_FOUND,
        );
      }
      this.info(
        `replyTicket: Freshdesk ticket id: ${JSON.stringify(
          res1?.freshworksTicketId,
        )}]`,
      );
      //delete reply.identityId;

      const validateOrg = await this.orgutil.verifyParent(
        res1?.orgId ? res1?.orgId : -1,
      );
      this.info(`replyTicket: ValidateOrg result: ${validateOrg}`);
      if (!validateOrg) {
        this.error(`replyTicket: Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION,
        );
      }

      const ticketId = res1?.freshworksTicketId;
      const identityId1 = reply.identityId;
      const identRes = await this.identityRepository.findOne({
        where: {identityId: identityId1, isActive: true},
      });

      var userId = identRes?.freshworksUserId;
      if (userId == null) {
        let contactTags = [] as any;
        contactTags.push(process.env.NODE_ENV);
        const contactRes = await this.ticketapi.createContact({
          name: identRes?.name,
          email: identRes?.email,
          tags: contactTags
        });
        if (contactRes?.error) {
          this.info(
            `replyTicket: Error: Contact could not be created in Freshdesk for user: ${identityId1}: ${JSON.stringify(
              contactRes?.error,
            )}`,
          );
          const query = `?email=${identRes?.email}`
          const existingUser = await this.ticketapi.listContactsByEmail(query);
          if (existingUser?.error) {
            this.info(
              `replyTicket: Error: Contact could not be fetched from Freshdesk for user: ${identityId1}: ${JSON.stringify(
                existingUser?.error,
              )}`,
            );
          }
          userId = existingUser?.data[0]?.id;
          await this.identityRepository.updateById(identityId1, {
            freshworksUserId: userId,
          });

          let contactData = await this.ticketapi.getContact(userId);
          if (contactData?.data) {
            let contactTags = contactData?.data?.tags || [] as any;
            contactTags.push(process.env.NODE_ENV)
            let updateContactRes = await this.ticketapi.updateContact({"tags": contactTags}, userId);
            if (updateContactRes?.error) {
              this.error(`replyTicket: ticketId: ${ticketId} Error updating tags for contact: ${JSON.stringify(updateContactRes?.error)}`)
            }
          }
        } else if (contactRes?.data && contactRes?.data?.id) {
          userId = contactRes?.data?.id;
          await this.identityRepository.updateById(identityId1, {
            freshworksUserId: contactRes?.data?.id,
          });
        }
      }

      // if (reply?.body?.includes('img')) {
      //   let input = reply?.body;
      //   let rex = /<img\s+[^>]*src="([^"]*)"[^>]*>/g;
      //   let imgs = input.match(rex);

      //   for (let i = 0; i < imgs.length; i++) {
      //     var removeFirst = imgs[i]?.split(/<img\s+[^>]*src=/)[1]
      //     var start = removeFirst?.split("alt=")[0]
      //     var start1 = start?.substring(1, start.length - 1)
      //     var url = await this.ticketapi.uploadImage(start1);
      //     input = input.replace(start, `"` + `${url}` + `" `);
      //   }
      //   reply.body = input;
      // }

      if (reply?.body?.includes('img')) {
        let input = reply?.body;
        let rex = /<img\s+[^>]*src="([^"]*)"[^>]*>/g;
        let imgs = input.match(rex);

        for (let i = 0; i < imgs.length; i++) {
          var src = this.ticketapi.extractSrcAttribute(imgs[i]);
          var url = await this.ticketapi.uploadImage(src);
          input = input.replace(src, `${url}`);
        }
        reply.body = input;
      }

      if (reply.attachments) {
        reply['incoming'] = 'true';
        reply['private'] = 'false';
        if (userId != null || userId != undefined) {
          reply['user_id'] = userId;
        }
        const formdata = JSON.parse(JSON.stringify(reply));
        const data = await this.ticketapi.attachmentForm(formdata);
        this.info(
          `replyTicket: Create reply formdata: ${JSON.stringify(data)}`,
        );

        const res = await this.ticketapi.createNoteWithAttachment(
          data,
          ticketId,
        );
        this.ticketapi.deleteFiles(reply.attachments);
        if (res.error) {
          this.error(
            `replyTicket: Error in reply ticket: ${Util.stringifyError(
              res.error,
            )}`,
          );
          Util.throwFreshdeskError(res);
        } else {
          this.info(`replyTicket: Reply sent: ${JSON.stringify(res.data)}`);
        }
        await this.ticketRepository.updateById(res1?.ticketId, {
          updatedAt: new Date().toISOString(),
          commentCount: res1?.commentCount + 1
        });
        return res.data;
      } else {
        const notebody = {
          body: reply.body,
          incoming: true,
          private: false,
          user_id: userId,
        };
        const res = await this.ticketapi.createNote(notebody, ticketId);
        if (res.error) {
          this.error(
            `replyTicket: Error in reply ticket: ${Util.stringifyError(
              res.error,
            )}`,
          );
          Util.throwFreshdeskError(res);
        } else {
          this.info(`replyTicket: Reply sent: ${JSON.stringify(res.data)}`);
        }
        await this.ticketRepository.updateById(res1?.ticketId, {
          updatedAt: new Date().toISOString(),
          commentCount: res1?.commentCount + 1
        });
        return res.data;
      }
    } catch (e) {
      this.error(`replyTicket: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @put('/ticket/{id}', {
    responses: {
      '204': {
        description: 'Ticket PUT success',
        content: {
          'application/json': {
            schema: {
              title: 'UpdateTicketResponse',
              type: 'object',
              properties: Util._objectWithProperties(ticketProperty, [
                'orgId',
                'subject',
                'description',
                'status',
                'priority',
                'severity',
                'type',
                'source',
                'tags',
                'attachments',
                'resolutionDate',
                'identityId',
                'requesterName',
                'requesterEmail',
                'ticketId',
              ]) as SchemaObject,
            },
          },
        },
      },
      '400': {
        description: 'Bad Request - Empty body, invalid status, or requester email validation failure',
      },
      '403': {
        description: 'Forbidden - No access to organization',
      },
      '404': {
        description: 'Ticket not found',
      },
      '500': {
        description: 'Internal Server Error',
      },
    },
    summary: "Update ticket details in Freshdesk and local DB",
    description: `Updates ticket fields in Freshdesk and local database with validation for status, requester changes, and custom fields mapping.

**Purpose:**
- Update ticket subject, description, status, severity, custom fields
- Change requester email with MSP-Admin validation
- Add/update attachments with multipart upload
- Send Kafka webhook notifications for Bug tickets
- Sync updates between local DB and Freshdesk

**Key Validations:**
- Request body must not be empty
- Ticket must exist with \`isActive = true\`
- User must have access to ticket's organization via \`verifyParent()\`
- \`status\` must be user-settable for ticket \`type\` (validated via \`StatusCache\`)
- \`requesterEmail\` changes validated against MSP-Admin list; must match exactly
- New requester identity must exist in local DB
- Freshdesk contact created for new requester if missing

**Auto-populated Fields:**
- \`updatedAt\`: Set to current timestamp
- \`orgName\`: Resolved from Organization table if \`orgId\` updated
- \`type\`: Preserved from existing ticket if not provided
- \`severity\`: Mapped to Freshdesk format via \`severityMapping1\`
- \`user_id\` (Freshdesk): Set from new requester's \`freshworksUserId\`
- Custom fields mapped to \`cf_*\` format for Freshdesk
- Kafka webhook payload includes \`ticket_id\`, \`severity\`, \`status\` name, timestamps

**Required Fields:**
- Path parameter \`id\`: Local ticket ID (not Freshdesk ID)

**Path Parameters:**
- \`id\` (number, minimum: 1): Local ticket ID

**Response:**
Returns updated ticket with all fields from local DB. Excludes \`isActive\`, \`createdAt\`, \`updatedAt\`, \`freshworksTicketId\`.

**Behavior:**
- Finds ticket by local \`ticketId\`
- Validates org access via \`orgutil.verifyParent()\`
- If \`requesterEmail\` changed: validates against MSP-Admin list from org service
- Creates Freshdesk contact for new requester if needed
- If \`attachments\`: converts to multipart formdata and calls \`updateTicketWithAttachment()\`
- If no attachments: maps custom fields to \`cf_*\` format and calls \`updateTicket()\`
- Updates local DB with new values
- If status changed to Closed for Bug tickets: sends Kafka message to move notifications to historical
- Sends Kafka webhook to \`CLOUD_EVENT_QUEUE_TOPIC\` for Bug tickets
- Uses \`StatusCache\` to resolve status names for webhooks

**Error Responses:**
- \`400\`: Empty body, invalid status for ticket type, requester email not MSP-Admin or identity missing
- \`403\`: No access to ticket organization
- \`404\`: Ticket not found
- \`500\`: Freshdesk API errors, org service failures, Kafka failures, database errors`,
  })
  @authenticate({
    strategy: 'auth0-jwt',
    options: {scopes: [PERMISSION.TICKET.MANAGE]},
  })
  @tags("APIs")
  async replaceById(
    @param(ticketIdPathProperty) id: number,
    @requestBody({
      description: 'Update ticket details',
      content: {
        'application/json': {
          schema: {
            title: 'TicketUpdateRequest',
            type: 'object',
            properties: Util._objectWithProperties(ticketProperty, [
              'orgId',
              'subject',
              'description',
              'status',
              'severity',
              'type',
              'source',
              'tags',
              'attachments',
              'resolutionDate',
              'identityId',
              'infraId',
              'venueId',
              'networkId',
              'deviceId',
              'orgName',
              'infraName',
              'venueName',
              'networkName',
              'deviceName',
              'ticketReference',
              'requesterEmail',
            ]) as SchemaObject,
          },
        },
      },
    })
    ticket: any,
  ): Promise<any | void> {
    try {
      this.info(
        `updateTicket: Request Body for update ticket: ${JSON.stringify(
          ticket,
        )}`,
      );
      if (!ticket) {
        this.error(`updateTicket: Error: Request body not sent`);
        Util.throwCustomError(
          400,
          ErrorMessage.BODY_NOT_SENT,
          ErrorCode.BODY_NOT_SENT,
        );
      }

      if (Object.keys(ticket).length == 0) {
        this.error(`updateTicket: Error: Request body is empty`);
        Util.throwCustomError(
          400,
          ErrorMessage.EMPTY_BODY,
          ErrorCode.EMPTY_BODY,
        );
      }

      const res2: any = await this.ticketRepository.findOne({
        where: {ticketId: id, isActive: true},
      });
      if (!res2) {
        this.error(`updateTicket: Error: ${ErrorMessage.TICKET_NOT_FOUND}`);
        Util.throwCustomError(
          404,
          ErrorMessage.TICKET_NOT_FOUND,
          ErrorCode.TICKET_NOT_FOUND,
        );
      }
      this.info(
        `updateTicket: Freshdesk ticket id: ${res2?.freshworksTicketId}`,
      );

      const validateOrg = await this.orgutil.verifyParent(
        res2?.orgId ? res2?.orgId : -1,
      );
      this.info(`updateTicket: ValidateOrg result: ${validateOrg}`);
      if (!validateOrg) {
        this.error(`updateTicket: Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION,
        );
      }

      // Validate status is user-settable for the given ticket type
      if (ticket.status) {
        const ticketType = ticket.type || res2?.type;
        const allowedStatuses = await this.statusCache.getStatusesByType(ticketType, true);
        const allowedIds = allowedStatuses.map((s: any) => s.statusId);
        if (!allowedIds.includes(ticket.status)) {
          this.error(`updateTicket: Error: Invalid status ${ticket.status} for type ${ticketType}`);
          Util.throwCustomError(
            400,
            ErrorMessage.INVALID_STATUS,
            ErrorCode.INVALID_STATUS,
          );
        }
      }

      // Validate requesterEmail change: must match an active Identity resident in the
      // ticket's top MSP org. Exact case-sensitive email match. Reject if topMspId is
      // unresolvable or no such Identity exists. On valid change, ensure the Identity has
      // a Freshdesk contact (create one if missing) and hand newRequesterFdId to the FD
      // payload branches below.
      let newRequesterFdId: number | undefined;
      if (ticket.requesterEmail && ticket.requesterEmail === res2?.requesterEmail) {
        this.info(`updateTicket: requesterEmail unchanged (${ticket.requesterEmail}); skipping requester validation`);
        delete ticket.requesterEmail;
      }
      if (ticket.requesterEmail) {
        this.info(`updateTicket: requesterEmail change requested: ${ticket.requesterEmail}`);
        let topMspId: number | undefined;
        try {
          const orgCacheItem = await this.orgCache.get(res2?.orgId);
          topMspId = orgCacheItem?.topMspId;
        } catch (e) {
          this.error(`updateTicket: Error resolving topMspId for orgId=${res2?.orgId}: ${Util.stringifyError(e)}`);
        }
        if (!topMspId) {
          this.error(`updateTicket: topMspId unresolvable for orgId=${res2?.orgId}; rejecting requester change`);
          Util.throwCustomError(400, ErrorMessage.INVALID_REQUESTER, ErrorCode.INVALID_REQUESTER);
        }
        const newIdentity = await this.identityRepository.findOne({
          where: {email: ticket.requesterEmail, orgId: topMspId, isActive: true},
        });
        if (!newIdentity) {
          this.error(`updateTicket: no active Identity for email ${ticket.requesterEmail} under topMspId=${topMspId}`);
          Util.throwCustomError(400, ErrorMessage.INVALID_REQUESTER, ErrorCode.INVALID_REQUESTER);
        }

        // Ensure Freshdesk contact exists for the new requester; create it if our Identity row doesn't have freshworksUserId yet.
        let fdUserId = newIdentity!.freshworksUserId;
        if (fdUserId == null) {
          const contactTags: any[] = [process.env.NODE_ENV];
          const created = await this.ticketapi.createContact({
            name: newIdentity!.name,
            email: newIdentity!.email,
            tags: contactTags,
          });
          if (created?.error || !created?.data?.id) {
            this.error(`updateTicket: failed to create FD contact for new requester identityId=${newIdentity!.identityId}: ${Util.stringifyError(created?.error)}`);
            Util.throwFreshdeskError(created);
          }
          fdUserId = created.data.id;
          await this.identityRepository.updateById(newIdentity!.identityId, {freshworksUserId: fdUserId});
          this.info(`updateTicket: created FD contact ${fdUserId} for identityId=${newIdentity!.identityId}`);
        }
        newRequesterFdId = fdUserId;
        ticket.requesterName = newIdentity!.name;
        ticket.identityId = newIdentity!.identityId;
        this.info(`updateTicket: requester change validated - identityId=${newIdentity!.identityId}, name=${newIdentity!.name}, fdUserId=${fdUserId}`);
      }

      if (ticket.attachments) {
        const formdata = JSON.parse(JSON.stringify(ticket));
        if (formdata.severity) {
          formdata.severity = severityMapping1[ticket.severity];
          formdata.priority = severitytoPriorityMapping[ticket.severity];
        }
        if (newRequesterFdId) {
          formdata.email = formdata.requesterEmail;
          formdata.name = formdata.requesterName;
          formdata.requester_id = newRequesterFdId;
          delete formdata.requesterEmail;
          delete formdata.requesterName;
        }
        const data = await this.ticketapi.attachmentForm(formdata);
        this.info(
          `updateTicket: Request body data for update ticket: ${JSON.stringify(
            data,
          )}`,
        );

        const res = await this.ticketapi.updateTicketWithAttachment(
          data,
          res2?.freshworksTicketId,
        );
        this.ticketapi.deleteFiles(ticket.attachments);
        if (res.error) {
          this.error(
            `updateTicket: Error in update ticket: ${Util.stringifyError(
              res.error,
            )}`,
          );
          Util.throwFreshdeskError(res);
        } else {
          this.info(
            `updateTicket: Ticket updated in Freshdesk: ${JSON.stringify(
              res.data,
            )}`,
          );
        }

        ticket.attachments = res.data.attachments;
        if (!ticket.type) {
          ticket.type = res2.type;
        }
        ticket.updatedAt = new Date().toISOString();
        if (ticket.orgId) {
          const org = await this.organizationRepository.findOne({
            where: {
              orgId: ticket.orgId,
              isActive: true
            }
          })
          ticket.orgName = org?.orgDisplayName;
        }
        await this.ticketRepository.updateById(id, ticket);
        const res1 = await this.ticketRepository.findById(id);

        var payloadData = {} as any;
        const statusName1 = await this.statusCache.getNameById(res1.status);
        payloadData = {
          "system": {},
          "payload": {
            "payload": {
              "severity": severityMapping1[res1.severity].toLowerCase(),
              "ticket_id": res1.freshworksTicketId,
              "ticket_reference": res1.ticketReference,
              "display_name": res1?.subject,
              "created_at": Math.floor(new Date(res1.createdAt).getTime() / 1000),
              "updated_at": Math.floor(Date.now() / 1000),
              "status": statusName1 || res1.status
            },
            "org_id": res1?.orgId,
            "venue_id": (res1.venueId === 0) ? null : res1.venueId,
            "infra_id": (res1.infraId === 0) ? null : res1.infraId,
            "timestamp": Math.floor(Date.now() / 1000)
          }
        }

        this.info(`Ticket updated webhook payload: ${JSON.stringify(payloadData)}`);


        if (res1?.type === 'Bug') {
          this.producer.send(
            KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC,
            ticket?.identityId || res1.identityId,
            [{
              value: JSON.stringify({
                id: ticket?.identityId || res1.identityId,
                message: {
                  category: "ticket",
                  data: payloadData
                }
              })
            }]
          );
        }

        return Util._objectWithoutProperties(res1, [
          'isActive',
          'createdAt',
          'updatedAt',
          'freshworksTicketId',
        ]);
      } else {
        this.info(
          `updateTicket: Request body for update ticket: ${JSON.stringify(
            ticket,
          )}`,
        );
        const data = JSON.parse(JSON.stringify(ticket));
        if (data.severity) {
          data.severity = severityMapping1[ticket.severity];
          data.priority = severitytoPriorityMapping[ticket.severity];
        }
        if (newRequesterFdId) {
          data.email = data.requesterEmail;
          data.name = data.requesterName;
          data.requester_id = newRequesterFdId;
          delete data.requesterEmail;
          delete data.requesterName;
        }
        delete data.identityId;
        var newObj: any = {};
        const excludedFields = [
          'email',
          'name',
          'requester_id',
          'subject',
          'description',
          'status',
          'priority',
          'type',
          'source',
          'tags',
          'attachments',
          'identityId',
        ];
        var customFields = Util._objectWithoutProperties(data, excludedFields);
        for (let key in customFields) {
          var key1 = key;
          const i = 'cf_' + key1.toLowerCase();
          newObj[i] = customFields[key];
          delete data[key];
        }
        data.custom_fields = newObj;
        this.info(
          `updateTicket: Request body for ticket: ${JSON.stringify(data)}`,
        );
        const res = await this.ticketapi.updateTicket(
          data,
          res2?.freshworksTicketId,
        );
        if (res.error) {
          this.error(
            `updateTicket: Error in update ticket: ${Util.stringifyError(
              res.error,
            )}`,
          );
          Util.throwFreshdeskError(res);
        } else {
          this.info(
            `updateTicket: Ticket updated in Freshdesk: ${JSON.stringify(
              res.data,
            )}`,
          );
        }
      }
      if (!ticket.type) {
        ticket.type = res2.type;
      }
      ticket.updatedAt = new Date().toISOString();
      if (ticket.orgId) {
        const org = await this.organizationRepository.findOne({
          where: {
            orgId: ticket.orgId,
            isActive: true
          }
        })
        ticket.orgName = org?.orgDisplayName;
      }
      await this.ticketRepository.updateById(id, ticket);

      // kafka message to move notifications to historical when the user closes the ticket
      const closedStatusId = await this.statusCache.getIdByName('Closed');
      if (ticket?.status && res2?.type === 'Bug') {
        if (ticket.status == closedStatusId) {
          var entity_id = null;
          var entity_type = null;
          if (res2?.infraId != 0) {
            entity_type = 2;
            entity_id = res2?.infraId;
          } else if (res2?.venueId != 0) {
            entity_type = 1;
            entity_id = res2?.venueId;
          } else {
            entity_type = 0;
            entity_id = res2?.orgId;
          }

          var payload = {} as any;
          payload = {
            system: {},
            payload: {
              payload: {},
              timestamp: Math.floor(Date.now() / 1000),
              alert_type: 'N1',
              org_id: res2?.orgId,
              alert_id: res2?.freshworksTicketId,
              entity_type: entity_type,
              entity_id: entity_id
            },
          };

          this.producer.send(
            KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC,
            res2?.identityId,
            [{
              value: JSON.stringify({
                id: res2?.identityId,
                message: {
                  category: KAFKA.CATEGORY.ALERT_ACK,
                  data: payload
                }
              })
            }]
          );

          this.info(`updateTicket: Freshdesk ticket id: ${res2?.freshworksTicketId
            } Kafka payload sent for
          alert ack : ${JSON.stringify(payload)}`);
        }
      }

      const res1 = await this.ticketRepository.findById(id);
      var payloadData = {} as any;
      const statusName2 = await this.statusCache.getNameById(res1.status);
      payloadData = {
        "system": {},
        "payload": {
          "payload": {
            "severity": severityMapping1[res1.severity].toLowerCase(),
            "ticket_id": res1.freshworksTicketId,
            "ticket_reference": res1.ticketReference,
            "display_name": res1?.subject,
            "created_at": Math.floor(new Date(res1.createdAt).getTime() / 1000),
            "updated_at": Math.floor(Date.now() / 1000),
            "status": statusName2 || res1.status
          },
          "org_id": res1?.orgId,
          "venue_id": (res1.venueId === 0) ? null : res1.venueId,
          "infra_id": (res1.infraId === 0) ? null : res1.infraId,
          "timestamp": Math.floor(Date.now() / 1000)
        }
      }

      this.info(`Ticket updated webhook payload: ${JSON.stringify(payloadData)}`);


      if (res1?.type === 'Bug') {
        this.producer.send(
          KAFKA.TOPIC.CLOUD_EVENT_QUEUE_TOPIC,
          ticket?.identityId || res1.identityId,
          [{
            value: JSON.stringify({
              id: ticket?.identityId || res1.identityId,
              message: {
                category: "ticket",
                data: payloadData
              }
            })
          }]
        );
      }
      return Util._objectWithoutProperties(res1, [
        'isActive',
        'createdAt',
        'updatedAt',
        'freshworksTicketId',
      ]);
    } catch (e) {
      this.error(`updateTicket: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @del('/ticket/{id}/attachment/{attachment_id}', {
    responses: {
      '204': {
        description: 'Attachment DELETE success',
      },
      '403': {
        description: 'Forbidden - No access to organization',
      },
      '404': {
        description: 'Ticket not found',
      },
      '500': {
        description: 'Internal Server Error - Freshdesk API failure',
      },
    },
    summary: "Delete ticket attachment from Freshdesk",
    description: `Deletes an attachment from Freshdesk and updates local ticket attachments array.

**Purpose:**
- Remove attachment from Freshdesk ticket
- Update local DB to remove attachment reference
- Validate user access before deletion

**Key Validations:**
- Ticket must exist in local DB
- User must have access to ticket's organization via \`verifyParent()\`
- Attachment must exist in Freshdesk

**Auto-populated Fields:**
- \`attachments\`: Local array filtered to remove deleted attachment by \`id\` match

**Required Fields:**
- Path parameter \`id\`: Local ticket ID
- Path parameter \`attachment_id\`: Freshdesk attachment ID

**Path Parameters:**
- \`id\` (number, minimum: 1): Local ticket ID
- \`attachment_id\` (string): Freshdesk attachment ID

**Response:**
Returns 204 No Content on success.

**Behavior:**
- Finds ticket by local \`ticketId\`
- Calls \`ticketapi.deleteAttachment(attachment_id)\` to delete from Freshdesk
- Validates org access via \`orgutil.verifyParent()\`
- Filters local \`attachments\` array to remove matching attachment
- Removes null entries from filtered array
- Updates local ticket with new attachments array

**Error Responses:**
- \`403\`: No access to ticket organization
- \`404\`: Ticket not found
- \`500\`: Freshdesk API errors, database update failures`,
  })
  @tags("APIs")
  @authenticate({strategy: 'auth0-jwt', options: {scopes: [PERMISSION.TICKET.MANAGE]}})
  async deleteAttachment(
    @param(ticketIdPathProperty) id: number,
    @param.path.string('attachment_id') attachment_id: string,
  ): Promise<void> {
    try {

      const res1 = await this.ticketRepository.findOne({where: {ticketId: id}});
      if (!res1) {
        this.error(`deleteAttachment: Error: ${ErrorMessage.TICKET_NOT_FOUND}`);
        Util.throwCustomError(
          404,
          ErrorMessage.TICKET_NOT_FOUND,
          ErrorCode.TICKET_NOT_FOUND,
        );
      }

      const res = await this.ticketapi.deleteAttachment(attachment_id);
      if (res.error) {
        this.error(`deleteAttachment: Error in delete attachment: ${Util.stringifyError(res.error)}`);
        Util.throwFreshdeskError(res);
      } else {
        this.info(`deleteAttachment: Attachment deleted in Freshdesk: ${JSON.stringify(res.data)}`);
      }

      const validateOrg = await this.orgutil.verifyParent(res1?.orgId ? res1?.orgId : -1);
      this.info(`deleteAttachment: ValidateOrg result: ${validateOrg}`);
      if (!validateOrg) {
        this.error(`deleteAttachment: Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION,
        );
      }

      var attachmentArray: any = res1?.attachments;
      for (let i = 0; i < attachmentArray.length; i++) {
        if (attachmentArray[i].id == attachment_id) {
          const index = i;
          delete attachmentArray[index];
        }
      }
      var filteredArray = attachmentArray.filter(function (ele: any) {
        return ele != null;
      });
      await this.ticketRepository.updateById(id, {attachments: filteredArray});
    } catch (e) {
      this.error(`deleteAttachment: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  // @get('/ticket/uploadAttachment')
  // @authenticate({strategy: 'auth0-jwt', options: {scopes: [PERMISSION.TICKET.MANAGE, PERMISSION.TICKET.VIEW]}})
  // @response(200, {
  //   description: 'Get presigned url for putObject',
  //   content: {
  //     'application/json': {
  //       schema: {
  //         type: 'string',
  //       },
  //     },
  //   },
  // })
  // async putObject(
  //   @param({
  //     name: 'orgid',
  //     in: 'query',
  //     description: 'orgid',
  //     required: true,
  //     schema: {type: 'number'},
  //   })
  //   orgid: number,
  //   @param({
  //     name: 'filename',
  //     in: 'query',
  //     description: 'filename',
  //     required: true,
  //     schema: {type: 'string', maxLength: 200},
  //   })
  //   filename: string,
  //   @param({
  //     name: 'purpose',
  //     in: 'query',
  //     description: 'Type of the Purpose to signedurl',
  //     required: true,
  //     schema: {type: 'string', maxLength: 10, enum: ['get', 'put']},
  //   })
  //   purpose: string,
  //   @param({
  //     name: 'extenstion',
  //     in: 'query',
  //     description: 'Type of file',
  //     required: true,
  //     schema: {type: 'string'},
  //   })
  //   extension: string,
  // ): Promise<any> {
  //   try {
  //     this.info(`uploadAttachment:  purpose in params: ${purpose}`);
  //     if (purpose != 'get' && purpose != 'put') {
  //       this.error(`uploadAttachment:  invalid Purpose found`);
  //       Util.throwCustomError(
  //         400,
  //         ErrorMessage.INVALID_PURPOSE,
  //         ErrorCode.INVALID_PURPOSE,
  //       );
  //     }

  //     const validateOrg = await this.orgutil.verifyParent(orgid);
  //     this.info(`uploadAttachment: ValidateOrg result: ${validateOrg}`);
  //     if (!validateOrg) {
  //       this.error(`uploadAttachment: Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
  //       Util.throwCustomError(
  //         403,
  //         ErrorMessage.INVALID_ORGANIZATION,
  //         ErrorCode.INVALID_ORGANIZATION,
  //       );
  //     }
  //     var timestamp = new Date().getTime();
  //     var params = {
  //       Bucket: process.env.BUCKET,
  //       Key: `${process.env.TICKET_FOLDER}/${filename}-${timestamp}.${extension}`,
  //       Expires: 300,
  //     };
  //     this.info(`uploadAttachment: params: ${params}`);

  //     var url = await s3.getSignedUrl(
  //       purpose == 'put' ? 'putObject' : 'getObject',
  //       params,
  //     );
  //     this.info(`uploadAttachment: url: ${url}`);

  //     var i = 0;
  //     while (!url.includes('X-Amz-Signature') && i < 5) {
  //       this.info(`uploadAttachment: retrying url: ${url}`);
  //       url = await s3.getSignedUrl(
  //         purpose == 'put' ? 'putObject' : 'getObject',
  //         params,
  //       );
  //       this.info(`uploadAttachment: url after retrying: ${url}`);
  //       i++;
  //     }

  //     this.info(`uploadAttachment: Returning the url for file: ${url}`);
  //     return url;
  //   } catch (e) {
  //     this.error(`uploadAttachment: Error: ${Util.stringifyError(e)}`);
  //     Util.throwInternalError(e);
  //   }
  // }

  @del('/ticket/attachment', {
    responses: {
      '204': {
        description: 'Attachment removed from the bucket',
      },
      '403': {
        description: 'Forbidden - No access to organization',
      },
      '500': {
        description: 'Internal Server Error',
      },
    },
    summary: "Remove S3 attachment file from bucket",
    description: `Deletes an attachment file from S3 bucket used for ticket attachments.

**Purpose:**
- Remove uploaded attachment file from S3 storage
- Clean up temporary or unwanted attachment files

**Key Validations:**
- User must have access to organization via \`verifyParent()\`
- \`orgid\`, \`filename\`, and \`extension\` must be provided

**Required Fields:**
- Query parameter \`orgid\`: Organization ID
- Query parameter \`filename\`: File name (max 200 chars)
- Query parameter \`extension\`: File extension

**Query/Path Parameters:**
- \`orgid\` (number, required): Organization ID for access validation
- \`filename\` (string, required, max 200 chars): Name of file to delete
- \`extension\` (string, required): File extension type

**Response:**
Returns 204 No Content on successful deletion.

**Behavior:**
- Validates org access via \`orgutil.verifyParent()\`
- Constructs S3 key: \`TICKET_FOLDER/filename.extension\`
- Calls \`s3Client.deleteObject()\` to remove file from bucket
- No validation if file exists before deletion

**Error Responses:**
- \`403\`: No access to organization
- \`500\`: S3 deletion errors, internal failures`,
  })
  @authenticate({
    strategy: 'auth0-jwt',
    options: {scopes: [PERMISSION.TICKET.MANAGE]},
  })
  @tags("APIs")
  async removeAttachment(
    @param({
      name: 'orgid',
      in: 'query',
      description: 'orgid',
      required: true,
      schema: {type: 'number'},
    })
    orgid: number,
    @param({
      name: 'filename',
      in: 'query',
      description: 'filename',
      required: true,
      schema: {type: 'string', maxLength: 200},
    })
    filename: string,
    @param({
      name: 'extenstion',
      in: 'query',
      description: 'Type of file',
      required: true,
      schema: {type: 'string'},
    })
    extension: string,
  ): Promise<any> {
    try {
      const validateOrg = await this.orgutil.verifyParent(orgid);
      this.info(`removeAttachment: ValidateOrg result: ${validateOrg}`);
      if (!validateOrg) {
        this.error(
          `removeAttachment: Error: ${ErrorMessage.INVALID_ORGANIZATION}`,
        );
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION,
        );
      }

      var params = {
        Bucket: process.env.BUCKET,
        Key: `${process.env.TICKET_FOLDER}/${filename}.${extension}`,
      };
      this.info(`removeAttachment: params: ${params}`);

      this.s3Client.deleteObject(params);
    } catch (e) {
      this.error(`removeAttachment: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  // @get('/ticket/search/{query}')
  // @authenticate({strategy: 'auth0-jwt', options: {scopes: [PERMISSION.TICKET.VIEW]}})
  // @response(200, {
  //   description: 'search ticket success',
  //   content: {
  //     'application/json': {
  //       schema: {
  //         title: 'SearchTicketResponse',
  //         type: 'array',
  //         items: {
  //           type: 'object',
  //           properties: Util._objectWithProperties(ticketProperty, [
  //             'orgId',
  //             'subject',
  //             'description',
  //             'status',
  //             'priority',
  //             'severity',
  //             'type',
  //             'source',
  //             'tags',
  //             'attachments',
  //             'resolutionDate',
  //             'identityId',
  //             'requesterName',
  //             'ticketId',
  //             'isActive',
  //             'createdAt',
  //             'updatedAt',
  //             'freshworksTicketId',
  //           ]) as SchemaObject,
  //         },
  //       },
  //     },
  //   },
  // })
  // async searchTicket(@param.path.string('query') query: string): Promise<any> {
  //   try {
  //     const res = await this.ticketapi.searchTicket(query);
  //     if (res.error) {
  //       this.error(`searchTicket: Error in filter tickets: ${Util.stringifyError(res.error)}`);
  //       Util.throwFreshdeskError(res);
  //     } else {
  //       this.info(`searchTicket: Filtered ticket list: ${JSON.stringify(res.data)}`);
  //     }
  //     return res.data;
  //   } catch (e) {
  //     this.error(`searchTicket: Error: ${Util.stringifyError(e)}`);
  //     Util.throwInternalError(e);
  //   }
  // }

  @del('/ticket/{id}', {
    responses: {
      '204': {
        description: 'Ticket DELETE success',
      },
      '403': {
        description: 'Forbidden - No access to organization',
      },
      '404': {
        description: 'Ticket not found',
      },
      '500': {
        description: 'Internal Server Error - Freshdesk API failure',
      },
    },
    summary: "Soft delete ticket from local DB and Freshdesk",
    description: `Soft deletes a ticket by setting \`isActive = false\` in local DB and deleting from Freshdesk.

**Purpose:**
- Soft delete ticket from local database
- Delete ticket from Freshdesk
- Preserve ticket record with \`isActive = false\`

**Key Validations:**
- Ticket must exist in local DB with \`isActive = true\`
- User must have access to ticket's organization via \`verifyParent()\`
- Ticket must exist in Freshdesk

**Auto-populated Fields:**
- \`isActive\`: Set to \`false\` in local DB

**Required Fields:**
- Path parameter \`id\`: Local ticket ID

**Path Parameters:**
- \`id\` (number, minimum: 1): Local ticket ID (not Freshdesk ID)

**Response:**
Returns 204 No Content on successful deletion.

**Behavior:**
- Finds ticket by local \`ticketId\`
- Validates org access via \`orgutil.verifyParent()\`
- Deletes ticket from Freshdesk via \`ticketapi.deleteTicket()\`
- Updates local DB: sets \`isActive = false\` (soft delete)
- Ticket record remains in DB but excluded from queries

**Error Responses:**
- \`403\`: No access to ticket organization
- \`404\`: Ticket not found in local DB
- \`500\`: Freshdesk API errors, database update failures`,
  })
  @authenticate({
    strategy: 'auth0-jwt',
    options: {scopes: [PERMISSION.TICKET.MANAGE]},
  })
  @tags("APIs")
  async deleteById(@param(ticketIdPathProperty) id: number): Promise<void> {
    try {
      const res1 = await this.ticketRepository.findOne({
        where: {ticketId: id, isActive: true},
      });
      if (!res1) {
        this.error(`deleteTicket: Error: ${ErrorMessage.TICKET_NOT_FOUND}`);
        Util.throwCustomError(
          404,
          ErrorMessage.TICKET_NOT_FOUND,
          ErrorCode.TICKET_NOT_FOUND,
        );
      }
      this.info(
        `deleteTicket: Freshdesk ticket id: ${JSON.stringify(
          res1?.freshworksTicketId,
        )}`,
      );

      const validateOrg = await this.orgutil.verifyParent(
        res1?.orgId ? res1?.orgId : -1,
      );
      this.info(`deleteTicket: ValidateOrg result: ${validateOrg}`);
      if (!validateOrg) {
        this.error(`deleteTicket: Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION,
        );
      }

      const res = await this.ticketapi.deleteTicket(res1?.freshworksTicketId);
      if (res.error) {
        this.error(
          `deleteTicket: Error in delete ticket: ${Util.stringifyError(
            res.error,
          )}`,
        );
        Util.throwFreshdeskError(res);
      } else {
        this.info(`deleteTicket: Ticket deleted in Freshdesk`);
      }
      await this.ticketRepository.updateById(id, {isActive: false});
    } catch (e) {
      this.error(`deleteTicket: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get('/ticket/count', {
    responses: {
      '200': {
        description: 'get open & awaiting cutsomer tickets',
        content: {
          'application/json': {
            schema: {
              title: 'GetCountResponse',
              type: 'object',
            },
          },
        },
      },
      '403': {
        description: 'Forbidden - No access to organization',
      },
      '404': {
        description: 'Organization not found',
      },
      '500': {
        description: 'Internal Server Error',
      },
    },
    summary: "Get open and awaiting ticket counts for org",
    description: `Retrieves counts of open and awaiting customer tickets with top 3 recent tickets for organization and optionally children.

**Purpose:**
- Get count of open tickets (non-closed status)
- Get count of tickets awaiting customer response
- Retrieve top 3 most recent open tickets
- Support date range filtering
- Include or exclude child organizations

**Key Validations:**
- Organization must exist and be active
- User must have access via \`verifyParent()\`
- \`orgId\` and \`children\` are required parameters

**Auto-populated Fields:**
- Uses recursive CTE to include child organizations if \`children = true\`
- Excludes closed tickets (\`status != Closed\`)
- Top 3 tickets sorted by status priority DESC, then \`updated_at\` DESC

**Required Fields:**
- Query parameter \`orgId\`: Organization ID
- Query parameter \`children\`: Boolean to include child orgs

**Query/Path Parameters:**
- \`orgId\` (number, required, minimum: 1): Organization ID
- \`children\` (boolean, required): Include child organizations in count
- \`startDate\` (string, optional): Start date for filtering tickets
- \`endDate\` (string, optional): End date for filtering tickets

**Response:**
Returns object with \`openTickets\` (number), \`waitingTickets\` (number), and \`tickets\` array containing top 3 recent open tickets with \`freshworksTicketId\`, \`subject\`, \`status\`.

**Behavior:**
- Validates org exists and user has access
- If \`children = true\`: uses recursive CTE to include all child orgs
- If \`children = false\`: queries only specified org
- Date filtering applied if both \`startDate\` and \`endDate\` provided
- Resolves status IDs via \`StatusCache\` for Closed and Awaiting Customer
- Executes parallel queries for counts and ticket list
- Returns top 3 open tickets ordered by status priority and update time

**Error Responses:**
- \`403\`: No access to organization
- \`404\`: Organization not found
- \`500\`: Database errors, cache failures`,
  })
  @authenticate({
    strategy: 'auth0-jwt',
    options: {scopes: [PERMISSION.ORG_STATS.VIEW]},
  })
  @tags("APIs")
  async getCount(
    @param({
      name: 'orgId',
      in: 'query',
      description: 'orgId',
      required: true,
      schema: {type: 'number', minimum: 1},
    })
    orgId: number,
    @param({
      name: 'children',
      in: 'query',
      description: 'children',
      required: true,
      schema: {type: 'boolean'},
    })
    children: boolean,
    @param({
      name: 'startDate',
      in: 'query',
      description: 'startDate (YYYY-MM-DD)',
      required: false,
      schema: {type: 'string', pattern: '^\\d{4}-\\d{2}-\\d{2}$'},
    })
    startDate: string,
    @param({
      name: 'endDate',
      in: 'query',
      description: 'endDate (YYYY-MM-DD)',
      required: false,
      schema: {type: 'string', pattern: '^\\d{4}-\\d{2}-\\d{2}$'},
    })
    endDate: string,
  ): Promise<any> {
    try {
      const orgRes = await this.organizationRepository.findOne({
        where: {orgId: orgId, isActive: true},
      });
      if (!orgRes) {
        this.error(`getCount: Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`);
        Util.throwCustomError(
          404,
          ErrorMessage.ORGANIZATION_NOT_FOUND,
          ErrorCode.ORGANIZATION_NOT_FOUND,
        );
      }

      const validateOrg = await this.orgutil.verifyParent(orgId);
      this.info(`getCount: ValidateOrg result: ${validateOrg}`);
      if (!validateOrg) {
        this.error(`getCount: Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION,
        );
      }

      var count = {
        openTickets: 0,
        waitingTickets: 0,
        tickets: [],
      };
      let countQuery = '';
      let ticketQuery = '';
      let dateQuery = '';
      if (startDate && endDate) {
        dateQuery = ` and created_at >= '${startDate}'::date and created_at <= '${endDate}'::date `;
      }
      const dashClosedId = await this.statusCache.getIdByName('Closed');
      const dashAwaitingId = await this.statusCache.getIdByName('Awaiting Customer');
      if (children) {
        countQuery = `
				with recursive org_list as (
					select org_id, parent_org_id from "Organization" where org_id = ${orgId} and is_active = true
					union all
					select org_table.org_id, org_table.parent_org_id from "Organization" as org_table inner join org_list on (
						org_list.org_id = org_table.parent_org_id and is_active = true
						)
					)
				select  sum(case when status != ${dashClosedId} then 1 else 0 end)::integer as "openTickets",
					sum(case when status = ${dashAwaitingId} then 1 else 0 end)::integer as "waitingTickets"
					   from "Ticket" where org_id in (select org_id from org_list) and is_active = true ${dateQuery}
				`;
        ticketQuery = `
				with recursive org_list as (
          			select org_id, parent_org_id from "Organization" where org_id = ${orgId} and is_active = true
          			union all
          			select org_table.org_id, org_table.parent_org_id from "Organization" as org_table inner join org_list on (
              			org_list.org_id = org_table.parent_org_id and is_active = true
          				)
      				)
    			select ticket.freshworks_ticket_id as "freshworksTicketId",
            			ticket.subject,
            			ticket.status
            		from public."status" as status inner join
          				(select freshworks_ticket_id, subject, status,updated_at from public."Ticket" where is_active = true and org_id in (select org_id from org_list) and status != ${dashClosedId} ${dateQuery}) as ticket
          				on status.status_id = ticket.status order by status.status_id DESC, updated_at DESC LIMIT 3;`;
      } else {
        countQuery = `
				select  sum(case when status != ${dashClosedId} then 1 else 0 end)::integer as "openTickets",
					sum(case when status = ${dashAwaitingId} then 1 else 0 end)::integer as "waitingTickets"
					   from "Ticket" where org_id = ${orgId} and is_active = true ${dateQuery}
				`;
        ticketQuery = `
				select ticket.freshworks_ticket_id as "freshworksTicketId",
					ticket.subject,
					ticket.status
					from public."status" as status inner join
				  		(select freshworks_ticket_id, subject, status,updated_at from public."Ticket" where is_active = true and org_id = ${orgId} and status != ${dashClosedId} ${dateQuery}) as ticket
				  		on status.status_id = ticket.status order by status.status_id DESC, updated_at DESC LIMIT 3;`;
      }

      const res = await Promise.all([
        this.DataSource.execute(countQuery),
        this.DataSource.execute(ticketQuery),
      ]);
      count.openTickets = res[0][0]?.openTickets || 0;
      count.waitingTickets = res[0][0]?.waitingTickets || 0;
      count.tickets = res[1] || [];
      // 		const res = await this.DataSource.execute(`select count(*) from public."Ticket" where status != 5 and org_id in (${child.join()}) and is_active = true ${dateQuery};`);
      // 		count.openTickets = res[0]?.count;

      // 		const res1 = await this.DataSource.execute(`select count(*) from public."Ticket" where status = 6 and org_id in (${child.join()}) and is_active = true ${dateQuery};`);
      // 		count.waitingTickets = res1[0]?.count;

      // 		const ticketRes = await this.DataSource.execute(`select ticket.freshworks_ticket_id as "freshworksTicketId",ticket.subject,ticket.status from public."status" as status inner join
      //   (select * from public."Ticket" where is_active = true and org_id in (${child.join()}) and status != 5 ${dateQuery} ) as ticket
      //   on status.status_id = ticket.status order by status.status_id DESC, updated_at DESC LIMIT 3;`)
      // 		count.tickets = ticketRes;
      return count;
    } catch (e) {
      this.error(`getCount: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get('/ticket/{id}/conversations', {
    responses: {
      '200': {
        description: 'get conversations',
        content: {
          'application/json': {
            schema: {
              title: 'GetConversationsResponse',
              type: 'object',
            },
          },
        },
      },
      '404': {
        description: 'Ticket not found',
      },
      '500': {
        description: 'Internal Server Error - Freshdesk API failure',
      },
    },
    summary: "Get all public conversations for a ticket",
    description: `Fetches all public (non-private) conversations from Freshdesk with intelligent pagination based on comment count.

**Purpose:**
- Retrieve all public conversations for a ticket
- Filter out private conversations
- Use intelligent pagination based on \`commentCount\`
- Sort conversations by ID (newest first)
- Return empty array if no comments exist

**Key Validations:**
- Ticket must exist in local DB with \`isActive = true\`
- \`id\` must be a valid Freshdesk ticket ID

**Auto-populated Fields:**
- \`freshworks_user_id\`: Resolved from Identity table for ticket requester
- Pagination strategy: fetches additional pages only if \`commentCount > 30\`
- Conversations sorted by ID descending (newest first)

**Required Fields:**
- Path parameter \`id\`: Freshdesk ticket ID

**Path Parameters:**
- \`id\` (number, minimum: 1): Freshdesk ticket ID

**Response:**
Returns array of conversation objects with fields like \`id\`, \`body\`, \`user_id\`, \`created_at\`, \`attachments\`, etc. Returns empty array if no conversations or \`commentCount = 0\`.

**Behavior:**
- Finds ticket by \`freshworksTicketId\`
- Returns empty array immediately if \`commentCount = 0\`
- Resolves ticket requester's \`freshworksUserId\` from Identity table
- Uses intelligent pagination via \`fetchConversationsBasedOnCount()\`
- Fetches page 1 always; additional pages only if \`commentCount > 30\`
- Filters out private conversations (\`private !== true\`)
- Processes conversations with batch queries via \`ticketapi.getConversations()\`
- Sorts result by conversation ID descending (newest first)

**Error Responses:**
- \`404\`: Ticket not found in local DB
- \`500\`: Freshdesk API errors, database failures`,
  })
  @authenticate({
    strategy: 'auth0-jwt',
    options: {scopes: [PERMISSION.TICKET.VIEW]},
  })
  @tags("APIs")
  async getConversations(
    @param({
      name: 'id',
      in: 'path',
      required: true,
      description: 'Ticket id',
      schema: {type: 'number', minimum: 1},
    })
    id: number
  ): Promise<any> {
    try {
      const res1 = await this.ticketRepository.findOne({
        where: {freshworksTicketId: id, isActive: true},
      });
      if (!res1) {
        this.error(`getConversations: Error: ${ErrorMessage.TICKET_NOT_FOUND}`);
        Util.throwCustomError(
          404,
          ErrorMessage.TICKET_NOT_FOUND,
          ErrorCode.TICKET_NOT_FOUND,
        );
      }
      this.info(
        `getConversations: Freshdesk ticket id: ${JSON.stringify(
          res1?.freshworksTicketId,
        )}, commentCount: ${res1?.commentCount || 0}`,
      );

      const commentCount = res1?.commentCount || 0;

      if (commentCount === 0) {
        this.info(`getConversations: No comments found for ticket id ${id}, returning empty array`);
        return [];
      }

      const identityId1 = res1?.identityId;
      const identRes = await this.identityRepository.findOne({
        where: {identityId: identityId1, isActive: true},
      });
      const freshworks_user_id = identRes?.freshworksUserId;

      // Use commentCount to fetch conversations intelligently
      // Always fetch page 1, only fetch additional pages if commentCount > 30
      let freshdeskConversations: any;

      if (commentCount > 0) {
        freshdeskConversations = await this.ticketapi.fetchConversationsBasedOnCount(id, commentCount);
      } else {
        // Fallback to page 1 only if commentCount is not available
        this.info(`getConversations: commentCount not available, fetching page 1 only`);
        freshdeskConversations = await this.ticketapi.fetchConversationsBasedOnCount(id, 30); // Will fetch only page 1
      }

      // Filter out private conversations efficiently using array filter
      const publicConversations = freshdeskConversations?.data?.filter(
        (conv: any) => conv.private !== true
      ) || [];

      this.info(`getConversations: Filtered ${publicConversations.length} public conversations from ${freshdeskConversations?.data?.length || 0} total`);

      // Process conversations with optimized batch queries
      var conversations: any = await this.ticketapi.getConversations(
        publicConversations,
        freshworks_user_id,
      );

      // Sort conversations by ID (newest first)
      conversations = conversations?.sort((a: any, b: any) => b.id - a.id);
      this.info(`getConversations: Returning ${conversations?.length} conversations`);
      return conversations || [];
    } catch (e) {
      this.error(`getConversations: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get('/ticket/status', {
    responses: {
      '200': {
        description: "get list of status",
        content: {
          "application/json": {
            schema: {
              title: "GetStatusResponse",
              type: "object",
            },
          },
        },
      },
      '500': {
        description: 'Internal Server Error',
      },
    },
    summary: "Get list of ticket statuses by type",
    description: `Retrieves list of ticket statuses from cache, optionally filtered by ticket type.

**Purpose:**
- Get all available ticket statuses
- Filter statuses by ticket type (Bug or New Feature)
- Use cached status data for performance

**Key Validations:**
- None - endpoint accepts optional \`type\` parameter

**Auto-populated Fields:**
- Statuses retrieved from \`StatusCache\`

**Query/Path Parameters:**
- \`type\` (string, optional): Ticket type to filter statuses (e.g., 'Bug', 'New Feature')

**Response:**
Returns array of status objects from \`StatusCache\`. Each status includes \`statusId\`, \`name\`, and potentially \`type\`, \`userSettable\` flags.

**Behavior:**
- Calls \`statusCache.getStatusesByType(type)\` to retrieve cached statuses
- If \`type\` provided: returns only statuses applicable to that ticket type
- If \`type\` omitted: returns all statuses
- Uses in-memory cache for fast lookups

**Error Responses:**
- \`500\`: Cache retrieval errors, internal failures`,
  })
  @tags("APIs")
  @authenticate({strategy: 'auth0-jwt', options: {scopes: [PERMISSION.TICKET.VIEW]}})
  async getStatus(
    @param.query.string('type') type?: string,
  ): Promise<any> {
    try {
      const res = await this.statusCache.getStatusesByType(type);
      return res;
    } catch (e) {
      this.error(`getStatus: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get('/ticket/notification/count', {
    responses: {
      '200': {
        description: 'get count of unread tickets',
        content: {
          'application/json': {
            schema: {
              title: 'GetNotificationCountResponse',
              type: 'object',
            },
          },
        },
      },
      '500': {
        description: 'Internal Server Error',
      },
    },
    summary: "Get count of unread tickets for organization",
    description: `Returns the count of unread tickets for a specific organization.

**Purpose:**
- Get count of tickets marked as unread (\`read = false\`)
- Support notification badge/counter in UI
- Query single organization only

**Key Validations:**
- \`orgId\` must be provided and valid

**Required Fields:**
- Query parameter \`orgId\`: Organization ID

**Query/Path Parameters:**
- \`orgId\` (number, required, minimum: 1): Organization ID

**Response:**
Returns integer count of unread tickets for the organization.

**Behavior:**
- Executes SQL query: counts tickets where \`org_id = $1\`, \`is_active = true\`, and \`read = false\`
- Returns count as integer
- Does not include child organizations

**Error Responses:**
- \`500\`: Database query errors`,
  })
  @authenticate({
    strategy: 'auth0-jwt',
    options: {scopes: [PERMISSION.TICKET.VIEW]},
  })
  @tags("APIs")
  async getNotificationCount(
    @param({
      name: 'orgId',
      in: 'query',
      required: true,
      description: 'orgId',
      schema: {type: 'number', minimum: 1},
    })
    orgId: number,
  ): Promise<any> {
    try {
      const res = await this.DataSource.execute(
        `select count(*) from public."Ticket" where org_id = $1 and is_active = true and read = false`, [orgId],
      );
      return res[0]?.count;
    } catch (e) {
      this.error(`getNotificationCount: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @post('/ticket/asb/upload/{uuid}', {
    responses: {
      '200': {
        description: 'Upload a asb bundle file to S3',
        content: {
          'application/json': {
            schema: {
              type: 'object',
              properties: {
                name: {type: 'string'},
                bucket: {type: 'string'},
                key: {type: 'string'},
                size: {type: 'number'},
                mimeType: {type: 'string'},
                location: {type: 'string'}
              },
            },
          },
        },
      },
      '400': {
        description: 'Bad Request - Missing file data or filename',
      },
      '500': {
        description: 'Internal Server Error - S3 upload failure or timeout',
      },
    },
    summary: "Upload ASB file from device to S3 via multipart",
    description: `Handles ASB (Automated Support Bundle) file upload from CGW devices using multipart/form-data with in-memory buffering (500MB limit).

**Purpose:**
- Accept ASB tar bundle from older firmware devices
- Upload file to S3 via presigned PUT URL
- Update command history with completion status
- Support troubleshooting and diagnostics

**Key Validations:**
- File data must be present in multipart request
- Filename must be provided in form data
- File size limited to 500MB by multer
- Upload timeout: 5 minutes for multer processing
- \`macAddress\` must be provided for S3 key generation

**Auto-populated Fields:**
- S3 key: \`upload/{macAddress}-{timestamp}.tar\`
- \`location\`: Fastly-rewritten S3 URL
- \`identId\`: Resolved from ticket if \`ticketId\` provided
- \`infraItemId\`: Uses \`infraId\` or defaults to 0
- Command history updated with \`COMPLETED\` status and result body

**Required Fields:**
- Path parameter \`uuid\`: Command UUID for tracking
- Query parameter \`macAddress\`: Device MAC address for S3 key
- Multipart form field \`name\`: Filename
- Multipart form field \`data\`: Binary file data

**Query/Path Parameters:**
- \`uuid\` (string, path): Command UUID for command history tracking
- \`ticketId\` (number, query, optional): Freshdesk ticket ID to link upload
- \`macAddress\` (string, query): Device MAC address
- \`infraId\` (number, query, optional): Infrastructure item ID

**Response:**
Returns object with \`name\` (S3 key), \`bucket\`, \`key\`, \`size\`, \`mimeType\`, \`location\` (Fastly URL).

**Behavior:**
- Uses multer in-memory storage with 500MB limit
- Processes multipart upload with 5-minute timeout
- Generates presigned PUT URL for S3 upload
- Uploads file buffer to S3 via HTTPS PUT request
- Replaces S3 URL with Fastly CDN URL via \`replaceWithFastly()\`
- If \`ticketId\` provided: resolves \`identId\` and \`infraItemId\` from ticket
- Updates command history: sets status to \`COMPLETED\` with result body
- Handles \`LIMIT_FILE_SIZE\` error separately

**Error Responses:**
- \`400\`: Missing file data, missing filename, file size exceeds 500MB limit
- \`500\`: Multer timeout (5 min), S3 upload errors, HTTP PUT failures, command history update errors`,
  })
  async uploadASB(
    @param.path.string('uuid') uuid: string,
    @param.query.number('ticketId') ticketId: number,
    @param.query.string('macAddress') macAddress: string,
    @param.query.number('infraId') infraId: number,
    @requestBody({
      description: 'Multipart form with fields: name (text), data (file)',
      required: true,
      content: {
        'multipart/form-data': {
          'x-parser': 'stream',
          schema: {
            type: 'object',
            properties: {
              name: {type: 'string'},
              data: {type: 'string', format: 'binary'},
            },
          },
        },
      },
    })
    formData: any,
  ): Promise<any> {
    try {
      this.info(`uploadASB: uuid: ${uuid}, ticketId: ${ticketId} Starting upload process`);
      await new Promise<void>((resolve, reject) => {
        const multerTimeout = setTimeout(() => {
          reject(new Error('File upload timed out after 5 minutes'));
        }, 5 * 60 * 1000);

        uploadMemory.single('data')(this.req as any, this.response as any, err => {
          clearTimeout(multerTimeout);
          if (err) return reject(err);
          resolve();
        });
      });

      const file = (this.req as any).file;
      const fileName = (this.req as any).body?.name;

      if (!file) {
        this.error(`uploadASB: Error: ${ErrorMessage.NO_FILE_DATA}`);
        Util.throwCustomError(
          400,
          ErrorMessage.NO_FILE_DATA,
          ErrorCode.NO_FILE_DATA,
        );
      }
      if (!fileName) {
        this.error(`uploadASB: Error: ${ErrorMessage.NO_FILE_NAME}`);
        Util.throwCustomError(
          400,
          ErrorMessage.NO_FILE_NAME,
          ErrorCode.NO_FILE_NAME,
        );
      }

      const bucket: any = process.env.UPLOAD_BUCKET;

      const timestamp = Date.now();
      const key = `upload/${macAddress}-${timestamp}.tar`;

      const putUrl = await this.s3ClientHandler.getPresignedUrl(bucket,
        key,
        'putObject',
        {ContentType: file.mimetype},
      );

      await new Promise<void>((resolve, reject) => {
        try {
          const https = require('https');
          const u = new URL(putUrl);
          const options = {
            method: 'PUT',
            hostname: u.hostname,
            path: u.pathname + u.search,
            headers: {
              'Content-Type': file.mimetype,
              'Content-Length': file.buffer.length,
            },
          };
          const reqPut = https.request(options, (res: any) => {
            if (res.statusCode && res.statusCode >= 200 && res.statusCode < 300) {
              resolve();
            } else {
              const chunks: any[] = [];
              res.on('data', (c: any) => chunks.push(c));
              res.on('end', () => {
                const body = Buffer.concat(chunks).toString();
                reject(new Error(`S3 PUT failed (${res.statusCode}) ${body}`));
              });
            }
          });
          reqPut.on('error', (e: any) => reject(e));
          reqPut.write(file.buffer);
          reqPut.end();
        } catch (e) {
          reject(e);
        }
      });

      let location = `https://${bucket}.s3.${process.env.REGION}.amazonaws.com/${key}`;
      location = this.ticketapi.replaceWithFastly(location);

      this.info(`uploadASB: Uploaded key=${key}`);
      let identId = 'unknown';
      let infraItemId = infraId ?? 0;

      if (ticketId) {
        let ticketRes = await this.ticketRepository.findOne({where: {freshworksTicketId: ticketId, isActive: true}});
        if (ticketRes) {
          identId = ticketRes.identityId;
          infraItemId = ticketRes.infraId;
          const res: any = await this.ticketapi.addNoteFromS3ByLocal(ticketId, bucket, key, 'ASB Logs', macAddress);
          if (res.error) {
            this.error(`uploadASB: ticketId ${ticketId}: Adding ASB note failed`);
          }
        }
      }

      let resultBody = this.ticketapi.createResultBody({serial: macAddress, status: {error: 0, result: 'done'}}, key);

      await this.ticketapi.updateCmdHistory({macAddress: macAddress, identId: identId, result: resultBody, infraItemId: infraItemId, status: "COMPLETED", uuid: uuid});

      return {
        name: key,
        bucket,
        key,
        size: file.size,
        mimeType: file.mimetype,
        location
      };
    } catch (e: any) {
      this.error(`uploadASB: Error: ${e?.message}`);
      if (e?.code === 'LIMIT_FILE_SIZE') {
        this.error(`uploadASB: Error: ${ErrorMessage.FILE_TOO_LARGE}`);
        Util.throwCustomError(
          400,
          ErrorMessage.FILE_TOO_LARGE,
          ErrorCode.FILE_TOO_LARGE,
        );
      }
      Util.throwInternalError(e);
    }
  }

  @authenticate({
    strategy: 'auth0-jwt',
    options: {scopes: [PERMISSION.TICKET.VIEW, PERMISSION.TROUBLESHOOT.VIEW]},
  })
  @tags("APIs")
  @get('asb/url', {
    responses: {
      '200': {
        description: 'Get presigned url for asb file',
        content: {
          'application/json': {
            schema: {
              type: 'string'
            },
          },
        },
      },
      '500': {
        description: 'Internal Server Error - S3 presigned URL generation failure',
      },
    },
    summary: "Get presigned URL for ASB file download",
    description: `Generates a Fastly-rewritten presigned GET URL for downloading an ASB file from S3.

**Purpose:**
- Generate secure presigned URL for ASB file download
- Support troubleshooting workflows by providing file access
- Use Fastly CDN for better download performance

**Key Validations:**
- \`fileName\` must be provided

**Auto-populated Fields:**
- S3 bucket: Uses \`UPLOAD_BUCKET\` env variable
- S3 key: Constructs as \`upload/{fileName}\`
- URL rewritten with Fastly CDN via \`customUrl: true\`

**Required Fields:**
- Query parameter \`fileName\`: Name of ASB file to download

**Query/Path Parameters:**
- \`fileName\` (string, required): ASB file name (e.g., 'macAddress-timestamp.tar')

**Response:**
Returns presigned GET URL string for downloading the ASB file from S3 via Fastly CDN.

**Behavior:**
- Constructs S3 key: \`upload/{fileName}\`
- Calls \`s3ClientHandler.getPresignedUrl()\` with \`getObject\` action
- Uses \`customUrl: true\` to enable Fastly CDN rewrite
- Returns Fastly-rewritten presigned URL for secure download
- No file existence validation before URL generation

**Error Responses:**
- \`500\`: S3 presigned URL generation errors, S3 client failures`,
  })
  async getPresignedURL(
    @param({
      name: 'fileName',
      required: true,
      in: 'query',
      description: 'fileName',
      schema: {type: 'string'},
    })
    fileName: string
  ): Promise<any> {
    try {

      this.info(`getURL: fileName in params: ${fileName}`);

      // if (!this.currentUser?.isShasta) {
      //   this.error(`getURL: Error: ${ErrorMessage.NOT_AUTHORIZED}`);
      //   Util.throwCustomError(
      //     403,
      //     ErrorMessage.NOT_AUTHORIZED,
      //     ErrorCode.NOT_AUTHORIZED);
      // }

      const bucket: any = process.env.UPLOAD_BUCKET;
      const key = `upload/${fileName}`;

      const getUrl = await this.s3ClientHandler.getPresignedUrl(bucket,
        key,
        'getObject',
        {customUrl: true}
      );

      return getUrl;
    } catch (e: any) {
      this.error(`getURL: Error: ${e?.message}`);
      Util.throwInternalError(e);
    }
  }

}
