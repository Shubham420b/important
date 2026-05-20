/***
 *
 * Export controllers
 * @file discrepancies.controller.ts
 * @description To access discrepancies api.
 * @author Ajay Kumawat
 * @since 06 Feb 2023
 */

import {authenticate, AuthenticationBindings} from '@loopback/authentication';
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {post, Request, requestBody, response, Response, RestBindings, SchemaObject} from "@loopback/rest";
import PromisePool from "@supercharge/promise-pool/dist";
import {BaseLogger} from '../logging';
import {identityIdProperty, organizationProperty, orgIdProperty, userProperty, venueIdProperty, venueProperty} from '../models';
import {IdentityRepository, OrganizationRepository, VenueRepository} from "../repositories";
import {HierarchySession, OrgUtility, TicketApiService} from '../services';
import {APIClientBindings, APIClient, APIHeaders} from '../components/api-client';

export class DiscrepanciesController extends BaseLogger {
  constructor(
    @repository(OrganizationRepository)
    private organizationRepository: OrganizationRepository,
    @repository(IdentityRepository)
    public identityRepository: IdentityRepository,
    @repository(VenueRepository)
    public venueRepository: VenueRepository,
    @inject(RestBindings.Http.RESPONSE)
    protected response: Response,
    @inject(RestBindings.Http.REQUEST)
    protected req: Request,
    @inject('services.org-service')
    private orgutil: OrgUtility,
    @inject('services.hierarchy')
    private hierarchySession: HierarchySession,
    @inject('services.ticketapi')
    private ticketapi: TicketApiService,
    @inject(APIClientBindings.CLIENT)
    public apiClient: APIClient,
    @inject(APIClientBindings.HEADERS, {optional: true}) public headers: APIHeaders,
    @inject(AuthenticationBindings.CURRENT_USER, {optional: true}) private currentUser: IdentityContext,
  ) {
    currentUser = currentUser || {}
    super({method: currentUser.method, identifier: currentUser?.identityId || 'DigitalDiscrepancies', url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
  }

  async createContact(data: any, identityId: string = 'unknown') {
    try {
      this.info(`createContact: [${identityId}] [${data?.identityId}] data: ${JSON.stringify(data)}`)
      var requiredData = Util._objectWithProperties(data, ['identityId', 'name', 'phone', 'email', 'orgId']);
      if (requiredData.phone && !Util.isValidPhone(requiredData.phone)) {
        this.error(`Invalid phone number sent phone: ${requiredData.phone}`);
        requiredData.phone = undefined
      }
      const response = await this.identityRepository.create(requiredData);
      await this.identityRepository.execute(`Insert into "IdentityRolewithOrg" (org_id, identity_id) values($1, $2)`, [requiredData.orgId, requiredData.identityId]);

      this.info(`createContact: [${identityId}] [${data?.identityId}] response: ${JSON.stringify(response)}`)
    } catch (e) {
      this.error(`createContact: [${identityId}] [${data?.identityId}] error: ${Util.stringifyError(e)}`)
    }
  }
  async updateContact(data: any, identityId: string = 'unknown') {
    try {
      this.info(`updateContact: [${identityId}] [${data?.identityId}] data: ${JSON.stringify(data)}`)
      var requiredData = Util._objectWithProperties(data, ['identityId', 'name', 'phone', 'email', 'orgId']);
      if (requiredData.phone && !Util.isValidPhone(requiredData.phone)) {
        this.error(`Invalid phone number sent phone: ${requiredData.phone}`);
        requiredData.phone = undefined
      }
      requiredData.isActive = true
      const id = Util._objectWithProperties(data, ['identityId'])

      requiredData = Util._objectWithoutUndefined(requiredData, ['identityId', 'orgId', 'name', 'phone', 'email', 'isActive'])

      const response = await this.identityRepository.updateById(id.identityId, requiredData);
      this.info(`updateContact: [${identityId}] [${data?.identityId}] response: ${JSON.stringify(response)}`)
    } catch (e) {
      this.error(`updateContact: [${identityId}] [${data?.identityId}] error: ${Util.stringifyError(e)}`)
    }
  }
  async deleteContact(data: any, identityId: string = 'unknown') {
    try {
      this.info(`deleteContact: [${identityId}] [${data?.identityId}] data: ${JSON.stringify(data)}`);
      const requiredData = Util._objectWithProperties(data, ['identityId']);
      const response = await this.identityRepository.updateById(requiredData.identityId, {isActive: false});
      await this.identityRepository.execute(`Delete from "IdentityRolewithOrg" where identity_id = $1`, [requiredData.identityId]);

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
              this.error(`deleteContact: [${identityId}] ${identityRes?.freshworksUserId} Error updating contact: ${JSON.stringify(updateContactRes?.error)}`);
            }
          }
        } else if (contactRes?.data?.tags?.length == 0) {
          await this.ticketapi.deleteContact(identityRes?.freshworksUserId);
        } else {
          this.error(`deleteContact: [${identityId}] ${identityRes?.freshworksUserId} Contact not found in freshdesk: ${JSON.stringify(contactRes?.error)}`)
        }
      }

      this.info(`deleteContact: [${identityId}] [${data?.identityId}] response: ${JSON.stringify(response)}`)
    } catch (e) {
      this.error(`deleteContact: [${identityId}] [${data?.identityId}] error: ${Util.stringifyError(e)}`)
    }
  }
  async removeContactRelation(data: any, identityId: string = 'unknown') {
    try {
      this.info(`removeContactRelation: [${identityId}] [${data?.identityId}] data: ${JSON.stringify(data)}`);
      const requiredData = Util._objectWithProperties(data, ['identityId', 'orgId']);
      if (!requiredData.identityId || !requiredData?.orgId) {
        return
      }
      await this.identityRepository.execute(
        `Delete from "IdentityRolewithOrg" where identity_id = $1 and org_id = $2`, [requiredData.identityId, requiredData.orgId]
      );


    } catch (e) {
      this.error(`removeContactRelation: [${identityId}] [${data?.identityId}] error: ${Util.stringifyError(e)}`)
    }
  }
  async addContactRelation(data: any, identityId: string = 'unknown') {
    try {
      this.info(`addContactRelation: [${identityId}] [${data?.identityId}] data: ${JSON.stringify(data)}`);
      const requiredData = Util._objectWithProperties(data, ['identityId', 'orgId']);
      if (!requiredData.identityId || !requiredData?.orgId) {
        return
      }
      await this.identityRepository.execute(`Insert into "IdentityRolewithOrg" (org_id, identity_id) values($1, $2)`, [requiredData.orgId, requiredData.identityId]);

    } catch (e) {
      this.error(`addContactRelation: [${identityId}] [${data?.identityId}] error: ${Util.stringifyError(e)}`)
    }
  }
  async createOrg(data: any, identityId: string = 'unknown') {
    try {
      this.info(`createOrg: [${identityId}] [${data?.orgId}] data: ${JSON.stringify(data)}`)
      let requiredData = Util._objectWithProperties(data, ['orgId', 'orgDisplayName', 'parentOrgId', 'orgTypeId', 'topMspId'])
      requiredData.orgDisplayName = requiredData?.orgDisplayName || data["displayName"] || ''
      requiredData.parentOrgId = requiredData.parentOrgId || null
      requiredData.topMspId = requiredData?.topMspId || null
      const response = await this.organizationRepository.create(requiredData)
      this.info(`createOrg: [${identityId}] [${data?.orgId}] response: ${JSON.stringify(response)}`)

      const parentPathUpdateQuery = `with recursive parent_info AS
      (select org_id, parent_org_id, 1 as depth
      from "Organization" where org_id = $1 and is_active = true
      union all
      select
      org.org_id, org.parent_org_id, depth + 1 as depth
      from parent_info
      inner join "Organization" org on
      (parent_info.parent_org_id = org.org_id and org.is_active = true)
      ),
      sort_org as (
      select * from parent_info where parent_org_id is not null order by depth desc
      )
      select coalesce(array_agg(parent_org_id),'{}') as parent_path from sort_org`

      let parentPathRes = await this.organizationRepository.execute(parentPathUpdateQuery, [requiredData.orgId])
      let parentPath: any[] = parentPathRes[0].parent_path || [];

      if (parentPath && parentPath?.length > 0 && requiredData.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID) {
        const placeholders = parentPath.map((_: any, i: number) => `$${i + 2}`).join(',');
        await this.organizationRepository.execute(`UPDATE "Organization" SET children = array_append(children, $1) where org_id in (${placeholders})`, [requiredData.orgId, ...parentPath])
        this.debug(`createOrg: [${identityId}] [${data?.orgId}] updated parent org children`)
      }

    } catch (e) {
      this.error(`createOrg: [${identityId}] [${data?.orgId}] Error: ${e}`)
    }
  }
  async updateOrg(data: any, identityId: string = 'unknown') {
    try {
      this.info(`updateOrg: [${identityId}] [${data?.orgId}] data: ${JSON.stringify(data)}`)
      let requiredData = Util._objectWithProperties(data, ['orgId', 'orgDisplayName'])
      requiredData.orgDisplayName = requiredData?.orgDisplayName || data["displayName"] || undefined
      requiredData.isActive = true
      const id = Util._objectWithProperties(data, ['orgId'])
      requiredData = Util._objectWithoutUndefined(requiredData, ['orgId', 'orgDisplayName', 'isActive'])

      const response = await this.organizationRepository.updateById(id.orgId, requiredData)
      this.info(`updateOrg: [${identityId}] [${data?.orgId}] response: ${JSON.stringify(response)}`)
    } catch (e) {
      this.error(`updateOrg: [${identityId}] [${data?.orgId}] Error: ${e}`)
    }
  }
  async deleteOrg(data: any, identityId: string = 'unknown') {
    try {
      this.info(`deleteOrg: [${identityId}] [${data?.orgId}] data: ${JSON.stringify(data)}`);

      let requiredData = {} as any
      requiredData.isActive = false
      const id = Util._objectWithProperties(data, ['orgId'])

      const orgData = await this.organizationRepository.findOne({where: {orgId: id.orgId, isActive: true}});

      const res2 = await this.identityRepository.updateAll({isActive: false}, {orgId: id.orgId});
      const response = await this.organizationRepository.updateById(id.orgId, requiredData);
      const venueDel = await this.venueRepository.updateAll({isActive: false}, {orgId: id.orgId});

      const parentPathUpdateQuery = `with recursive parent_info AS
      (select org_id, parent_org_id, 1 as depth
      from "Organization" where org_id = $1 and is_active = true
      union all
      select
      org.org_id, org.parent_org_id, depth + 1 as depth
      from parent_info
      inner join "Organization" org on
      (parent_info.parent_org_id = org.org_id and org.is_active = true)
      ),
      sort_org as (
      select * from parent_info where parent_org_id is not null order by depth desc
      )
      select coalesce(array_agg(parent_org_id),'{}') as parent_path from sort_org`

      let parentPathRes2 = await this.organizationRepository.execute(parentPathUpdateQuery, [id.orgId])
      let parentPath: any[] = parentPathRes2[0].parent_path || [];

      if (orgData?.parentOrgId && orgData?.orgTypeId != CONSTANT.LEVEL_TYPE.VIRTUAL_WAREHOUSE.ID && parentPath?.length > 0) {
        const placeholders = parentPath.map((_: any, i: number) => `$${i + 2}`).join(',');
        await this.organizationRepository.execute(`update "Organization" set children = array_remove(children, $1) where org_id in (${placeholders})`, [id.orgId, ...parentPath])
      }

      this.hierarchySession.del(id.orgId);
      this.info(`deleteOrg: [${identityId}] [${data?.orgId}] response: ${JSON.stringify(response)}`)
    } catch (e) {
      this.error(`deleteOrg: [${identityId}] [${data?.orgId}] Error : ${Util.stringifyError(e)}`);
    }
  }
  async createVenue(data: any, identityId: string = 'unknown') {
    try {
      this.info(`createVenue: [${identityId}] [${data?.venueId}] : ${JSON.stringify(data)}`);
      let requiredData = Util._objectWithProperties(data, [
        "orgId",
        "venueName",
        "venueId",
        // "venueAddress",
        "parentVenueId",
        "venueType"
      ]);
      requiredData.venueName = requiredData?.venueName || data['name'] || ''
      //requiredData.venueAddress = requiredData.venueAddress || requiredData["address"] || {}

      // if (requiredData.venueAddress) {
      //   let addr = requiredData.venueAddress
      //   if (addr && typeof addr == 'string') {
      //     requiredData.venueAddress = JSON.parse(addr) || {}
      //   }
      // }

      const response = await this.venueRepository.create(requiredData);

      var childrenArray = [] as any;
      if (requiredData?.parentVenueId != null) {
        var parentId = requiredData?.parentVenueId
        while (parentId != null) {
          const parentvenueRes = await this.venueRepository.findOne({where: {venueId: parentId, isActive: true}});
          childrenArray = parentvenueRes?.children;
          childrenArray?.push(requiredData?.venueId)
          this.info(`Adding ${requiredData?.venueId} to children array of parent venue ${parentvenueRes?.venueId}`);
          await this.venueRepository.execute(`update public."Venue" set children = $1 where venue_id = $2 and is_active = true`, [`{${childrenArray.join()}}`, parentvenueRes?.venueId]);
          parentId = parentvenueRes?.parentVenueId;
        }
      }
      this.info(`createVenue: [${identityId}] [${data?.venueId}] response: ${JSON.stringify(response)}`);
    } catch (e) {
      this.error(`createVenue: [${identityId}] [${data?.venueId}] error: ${Util.stringifyError(e)}`);
    }
  }
  async deleteVenue(data: any, identityId: string = 'unknown') {
    try {
      this.info(`deleteVenue: [${identityId}] [${data?.venueId}] Data: ${JSON.stringify(data)}`);
      let requiredData = {} as any
      requiredData.isActive = false

      this.info(`deleteVenue: [${identityId}] [${data?.venueId}] Required Data: ${JSON.stringify(requiredData)}`);
      const id = Util._objectWithProperties(data, ['venueId'])
      const venueRes = await this.venueRepository.findById(id.venueId)

      if (venueRes?.parentVenueId != null) {
        var parentId = venueRes?.parentVenueId;
        let childrenArray = [];

        while (parentId != null) {
          const parentvenueRes: any = await this.venueRepository.findOne({where: {venueId: parentId, isActive: true}});
          childrenArray = parentvenueRes?.children;
          var children = false;
          if (childrenArray?.length > 0 && childrenArray?.includes(id.venueId)) {
            this.info(`Removing ${id.venueId} from parent venue ${parentvenueRes?.venueId}`);
            for (let i = 0; i < childrenArray?.length; i++) {
              if (childrenArray[i] == id.venueId) {
                childrenArray?.splice(i, 1);
                children = true
              }
            }
          }

          if (children == true) {
            if (childrenArray?.length > 0) {
              await this.venueRepository.execute(`update public."Venue" set children = $1 where venue_id = $2 and is_active = true`, [`{${childrenArray?.join()}}`, parentvenueRes?.venueId]);
            } else if (childrenArray?.length == 0) {
              await this.venueRepository.execute(`update public."Venue" set children = '{}' where venue_id = $1 and is_active = true`, [parentvenueRes?.venueId]);
            }
          }
          parentId = parentvenueRes?.parentVenueId;

        }
      }
      const response = await this.venueRepository.updateById(id.venueId, requiredData);
      this.debug(`deleteVenue: [${identityId}] [${data?.venueId}] Response: ${JSON.stringify(response)}`);
    } catch (e) {
      this.error(`deleteVenue: [${identityId}] [${data?.venueId}] Error: ${Util.stringifyError(e)}`);
    }
  }
  async updateVenue(data: any, identityId: string = 'unknown') {
    try {
      this.info(`updateVenue: [${identityId}] [${data?.venueId}] : ${JSON.stringify(data)}`);

      let requiredData = Util._objectWithProperties(data, [
        "orgId",
        "venueName",
        "venueId",
        // "venueAddress",
      ]);

      requiredData.venueName = requiredData?.venueName || data['name'] || undefined
      // requiredData.venueAddress = requiredData.venueAddress || requiredData["address"] || undefined

      // if (requiredData.venueAddress) {
      //   let addr = requiredData.venueAddress
      //   if (addr && typeof addr == 'string') {
      //     requiredData.venueAddress = JSON.parse(addr) || undefined
      //   }
      // }
      requiredData.isActive = true;
      requiredData = Util._objectWithoutUndefined(requiredData, ['orgId', 'venueName', 'venueId', 'isActive'])

      const id = Util._objectWithProperties(data, ["venueId"]);

      const response = await this.venueRepository.updateById(
        id.venueId,
        requiredData
      );

      this.info(`updateVenue: [${identityId}] [${data?.venueId}] response: ${JSON.stringify(response)}`);

    } catch (e) {
      this.error(`updateVenue: [${identityId}] [${data?.venueId}] error: ${Util.stringifyError(e)}`);
    }
  }
  @authenticate({
    strategy: "custom-auth",
    options: {scopes: ["discrepancies"]},
  })
  @post("/digitalDiscrepancies", {
    responses: {
      '201': {
        description: "Digital Discrepancies Response",
        content: {
          "application/json": {
            schema: {
              title: "DigitalDiscrepanciesResponse",
              description: "Digital Discrepancies Response",
              type: "object",
              additionalProperties: false,
              properties: {
                org: {
                  type: "object",
                  properties: {
                    added: {
                      type: "array",
                      items: {
                        type: "object",
                        properties: Util._objectWithProperties(organizationProperty, [
                          'orgId', 'orgDisplayName', 'orgTypeId'
                        ]) as SchemaObject
                      },
                    },
                    removed: {
                      type: "array",
                      items: orgIdProperty as SchemaObject
                    }
                  }
                },
                venue: {
                  type: "object",
                  additionalProperties: false,
                  properties: {
                    added: {
                      type: "array",
                      items: {
                        type: "object",
                        properties: Util._objectWithProperties(venueProperty, [
                          'orgId', 'venueName', 'venueId'
                        ]) as SchemaObject
                      },
                    },
                    removed: {
                      type: "array",
                      items: venueIdProperty as SchemaObject
                    }
                  }
                },
                identity: {
                  type: "object",
                  additionalProperties: false,
                  properties: {
                    added: {
                      type: "array",
                      items: {
                        type: "object",
                        properties: Util._objectWithProperties(userProperty, [
                          'identityId', 'name', 'phone', 'email', 'orgId'
                        ]) as SchemaObject
                      },
                    },
                    removed: {
                      type: "array",
                      items: identityIdProperty as SchemaObject
                    }
                  }
                },
              }
            },
          },
        },
      },
      '400': {
        description: "Bad Request - Body not sent or invalid format",
      },
      '500': {
        description: "Internal Server Error",
      },
    },
    summary: "Synchronize organizations, venues, and identities",
    description: `Processes bulk additions, modifications, and removals of organizations, venues, and identities between systems with cross-service validation.

**Purpose:**
- Synchronize organization, venue, and identity data across microservices
- Process batch operations for additions, changes, and removals
- Validate entities against org service before persisting
- Manage parent-child relationships and hierarchy updates

**Key Validations:**
- Request body must not be empty
- Deduplicates entries by ID using Map data structure
- Validates all operations against org service discrepancy endpoints
- Filters operations based on org service validation responses
- Phone numbers validated with \`Util.isValidPhone()\`

**Required Fields:**
- \`org.added[]\`: \`orgId\` (required)
- \`org.changed[]\`: \`orgId\` (required)
- \`venue.added[]\`: \`orgId\`, \`venueId\` (required)
- \`venue.changed[]\`: \`venueId\` (required)
- \`identity.added[]\`: \`identityId\`, \`orgId\`, \`name\`, \`email\` (required)
- \`identity.changed[]\`: \`identityId\` (required)
- \`identity.addRelation[]\`: \`identityId\`, \`orgId\` (required)
- \`identity.removeRelation[]\`: \`identityId\`, \`orgId\` (required)

**Response:**
Returns confirmed additions, removals, and changes for organizations, venues, and identities after validation and processing.

**Behavior:**
- Processes operations concurrently using PromisePool (max 40 concurrent operations)
- Calls org service endpoints: \`/orgDiscrepancies\`, \`/venueDiscrepancies\`, \`/identityDiscrepancies\`
- Updates parent-child \`children\` array for organizations and venues
- Calculates and updates \`parent_path\` for organization hierarchy
- Manages Freshdesk contact lifecycle (create, update, delete with tags)
- Updates \`IdentityRolewithOrg\` junction table for identity relations
- Clears \`HierarchySession\` cache after organization deletions
- Sets \`isActive\` flag to false for soft deletes

**Error Responses:**
- \`400\`: Request body is empty or missing
- \`500\`: Internal errors from org service validation, database operations, or Freshdesk API failures`,
  })
  async create(
    @requestBody({
      content: {
        "application/json": {
          schema: {
            title: "DigitalDiscrepanciesRequest",
            type: "object",
            additionalProperties: true,
            properties: {
              org: {
                type: "object",
                additionalProperties: true,
                properties: {
                  added: {
                    type: "array",
                    items: {
                      type: "object",
                      additionalProperties: true,
                      required: ['orgId'],
                      properties: Util._objectWithProperties(organizationProperty, [
                        'orgId', 'orgDisplayName', 'orgTypeId'
                      ]) as SchemaObject
                    },
                  },
                  changed: {
                    type: "array",
                    items: {
                      type: "object",
                      additionalProperties: true,
                      required: ["orgId"],
                      properties: Util._objectWithProperties(organizationProperty, [
                        'orgId', 'isActive'
                      ]) as SchemaObject
                    },
                  },
                  removed: {
                    type: "array",
                    items: orgIdProperty as SchemaObject
                  }
                }
              },
              venue: {
                type: "object",
                additionalProperties: false,
                properties: {
                  added: {
                    type: "array",
                    items: {
                      type: "object",
                      additionalProperties: true,
                      required: ['orgId', 'venueId'],
                      properties: Util._objectWithProperties(venueProperty, [
                        'orgId', 'venueName', 'venueId', 'parentVenueId', 'venueType'
                      ]) as SchemaObject
                    },
                  },
                  removed: {
                    type: "array",
                    items: venueIdProperty as SchemaObject
                  },
                  changed: {
                    type: "array",
                    items: {
                      type: "object",
                      additionalProperties: true,
                      required: ["venueId"],
                      properties: Util._objectWithProperties(venueProperty, [
                        'venueId', 'isActive'
                      ]) as SchemaObject
                    },
                  },
                }
              },
              identity: {
                type: "object",
                additionalProperties: true,
                properties: {
                  added: {
                    type: "array",
                    items: {
                      type: "object",
                      additionalProperties: true,
                      required: ['identityId', 'orgId', 'name', 'email'],
                      properties: Util._objectWithProperties(userProperty, [
                        'identityId', 'name', 'phone', 'email', 'orgId'
                      ]) as SchemaObject
                    },
                  },
                  changed: {
                    type: "array",
                    items: {
                      type: "object",
                      additionalProperties: true,
                      required: ["identityId"],
                      properties: Util._objectWithProperties(userProperty, [
                        'identityId', 'isActive', 'orgId'
                      ]) as SchemaObject
                    },
                  },
                  removed: {
                    type: "array",
                    items: identityIdProperty as SchemaObject
                  },
                  addRelation: {
                    type: "array",
                    items: {
                      type: "object",
                      additionalProperties: true,
                      required: ["identityId", "orgId"],
                      properties: {
                        identityId: {type: "string", },
                        orgId: {type: "number", minimum: 1}
                      }
                    }
                  },
                  removeRelation: {
                    type: "array",
                    items: {
                      type: "object",
                      additionalProperties: true,
                      required: ["identityId", "orgId"],
                      properties: {
                        identityId: {type: "string", },
                        orgId: {type: "number", minimum: 1}
                      }
                    }
                  }
                }
              },

            }
          },

        },
      },
    })
    data: any
  ): Promise<any | undefined> {
    try {
      this.info(`recevied data: ${JSON.stringify(data)}`)
      if (!data || !Object.keys(data).length) {
        this.error(`Error: No body sent`);
        Util.throwCustomError(400, ErrorMessage.BODY_NOT_SENT, ErrorCode.BODY_NOT_SENT)
      }
      var addOrgData: any[] = []
      var removeOrgData: any[] = []
      var changeOrgData: any[] = []
      if (!data?.org?.added || !Array.isArray(data?.org?.added) || (Array.isArray(data?.org?.added) && !data?.org?.added.length)) {
        this.error(`Error: No data for add operation`);
      } else {
        addOrgData = data?.org?.added
        var nMap = new Map()
        addOrgData.map((item: any) => {
          nMap.set(item.orgId, item)
        })
        addOrgData = [...nMap.values()]
      }
      if (!data?.org?.changed || !Array.isArray(data?.org?.changed) || (Array.isArray(data?.org?.changed) && !data?.org?.changed.length)) {
        this.error(`Error: No data for change operation`);
      } else {
        changeOrgData = data?.org?.changed
        var nMap = new Map()
        changeOrgData.map((item: any) => {
          nMap.set(item.orgId, item)
        })
        changeOrgData = [...nMap.values()]
      }
      if (!data?.org?.removed || !Array.isArray(data?.org?.removed) || (Array.isArray(data?.org?.removed) && !data?.org?.removed.length)) {
        this.error(`Error: No data for remove operation`);
      } else {
        removeOrgData = Array.from(new Set(data?.org?.removed))
      }

      var addVenueData: any[] = []
      var removeVenueData: any[] = []
      var changeVenueData: any[] = []

      if (!data?.venue?.added || !Array.isArray(data?.venue?.added) || (Array.isArray(data?.venue?.added) && !data?.venue?.added.length)) {
        this.error(`Error: No data for add operation`);
      } else {
        addVenueData = data?.venue?.added
        var nMap = new Map()
        addVenueData.map((item: any) => {
          nMap.set(item.venueId, item)
        })
        addVenueData = [...nMap.values()]
      }
      if (!data?.venue?.removed || !Array.isArray(data?.venue?.removed) || (Array.isArray(data?.venue?.removed) && !data?.venue?.removed.length)) {
        this.error(`Error: No data for remove operation`);
      } else {
        removeVenueData = Array.from(new Set(data?.venue?.removed))
      }
      if (!data?.venue?.changed || !Array.isArray(data?.venue?.changed) || (Array.isArray(data?.venue?.changed) && !data?.venue?.changed.length)) {
        this.error(`Error: No data for change operation`);
      } else {
        changeVenueData = data?.venue?.changed
        var nMap = new Map()
        changeVenueData.map((item: any) => {
          nMap.set(item.venueId, item)
        })
        changeVenueData = [...nMap.values()]
      }

      var addIdentityData: any[] = []
      var removeIdentityData: any[] = []
      var changeIdentityData: any[] = []
      var addRelationData: any[] = []
      var removeRelationData: any[] = []

      if (!data?.identity?.added || !Array.isArray(data?.identity?.added) || (Array.isArray(data?.identity?.added) && !data?.identity?.added.length)) {
        this.error(`Error: No data for add operation`);
      } else {
        addIdentityData = data?.identity?.added
        var nMap = new Map()
        addIdentityData.map((item: any) => {
          nMap.set(item.identityId, item)
        })
        addIdentityData = [...nMap.values()]
      }
      if (!data?.identity?.changed || !Array.isArray(data?.identity?.changed) || (Array.isArray(data?.identity?.changed) && !data?.identity?.changed.length)) {
        this.error(`Error: No data for change operation`);
      } else {
        changeIdentityData = data?.identity?.changed
        var nMap = new Map()
        changeIdentityData.map((item: any) => {
          nMap.set(item.identityId, item)
        })
        changeIdentityData = [...nMap.values()]
      }
      if (!data?.identity?.removed || !Array.isArray(data?.identity?.removed) || (Array.isArray(data?.identity?.removed) && !data?.identity?.removed.length)) {
        this.error(`Error: No data for remove operation`);
      } else {
        removeIdentityData = Array.from(new Set(data?.identity?.removed))
      }
      if (!data?.identity?.addRelation || !Array.isArray(data?.identity?.addRelation) ||
        (Array.isArray(data?.identity?.addRelation) && !data?.identity?.addRelation.length)) {
        this.error(`Error: No data for add relation operation`);
      } else {
        addRelationData = data?.identity?.addRelation
      }
      if (!data?.identity?.removeRelation || !Array.isArray(data?.identity?.removeRelation) ||
        (Array.isArray(data?.identity?.removeRelation) && !data?.identity?.removeRelation.length)) {
        this.error(`Error: No data for remove relation operation`);
      } else {
        removeRelationData = data?.identity?.removeRelation
      }
      const addOrgIds = Array.from(new Set([...addOrgData.map((item: any) => item?.orgId), ...changeOrgData.map((item: any) => item?.orgId)]))
      const addVenueIds = Array.from(new Set([...addVenueData.map((item: any) => item?.venueId), ...changeVenueData.map((item: any) => item?.venueId)]))
      const addIdentityIds = Array.from(new Set([...addIdentityData.map((item: any) => item?.identityId), ...changeIdentityData.map((item: any) => item?.identityId), ...addRelationData.map((item: any) => item?.identityId)]))

      const parallelTask = await Promise.all([
        this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.ORG_URL}/orgDiscrepancies?add=${addOrgIds.join()}&remove=${removeOrgData.join()}`, data: null}),
        this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.ORG_URL}/venueDiscrepancies?add=${addVenueIds.join()}&remove=${removeVenueData.join()}`, data: null}),
        this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.ORG_URL}/identityDiscrepancies?add=${addIdentityIds.join()}&remove=${removeIdentityData.join()}`, data: null})
      ])
      const res = parallelTask[0]
      const resVenue = parallelTask[1]
      const resIdentity = parallelTask[2]//await this.extapi.callAPI('', 'GET', `${process.env.ORG_URL}/orgDiscrepancies?add=${addOrgData.map((item: any) => item?.orgId).join()}&remove=${removeOrgData.join()}`, null)
      if (res.error) {
        this.error(`digitalDiscrepancies: Org Error: ${Util.stringifyError(res.error)}`)
      } else {
        this.info(`digitalDiscrepancies: for Org response: ${JSON.stringify(res.data)}`)
        removeOrgData = res.data?.remove || []
        addOrgData = addOrgData.filter((item: any) => res.data?.add.includes(item?.orgId))
        if (Array.isArray(addOrgData) && addOrgData.length) {
          PromisePool.withConcurrency(Math.min(40, addOrgData.length))
            .for(addOrgData)
            .process(async (orgData: any) => {
              try {
                await this.createOrg(orgData)
              } catch (e) {
                this.error(`Error: ${e}`)
              }
            })
        }
        changeOrgData = changeOrgData.filter((item: any) => res.data?.add.includes(item?.orgId))
        if (Array.isArray(changeOrgData) && changeOrgData.length) {
          PromisePool.withConcurrency(Math.min(40, changeOrgData.length))
            .for(changeOrgData)
            .process(async (orgData: any) => {
              try {
                await this.updateOrg(orgData)
              } catch (e) {
                this.error(`Error: ${e}`)
              }
            })
        }
        if (Array.isArray(removeOrgData) && removeOrgData.length) {
          PromisePool.withConcurrency(Math.min(40, removeOrgData.length))
            .for(removeOrgData)
            .process(async (orgData: any) => {
              try {
                await this.deleteOrg({"orgId": orgData})
              } catch (e) {
                this.error(`Error: ${e}`)
              }
            })
        }
      }
      if (resVenue.error) {
        this.error(`digitalDiscrepancies: Venue Error: ${Util.stringifyError(resVenue.error)}`)
      } else {
        this.info(`digitalDiscrepancies: for Venue response: ${JSON.stringify(resVenue.data)}`)
        removeVenueData = resVenue.data?.remove || []
        addVenueData = addVenueData.filter((item: any) => resVenue.data?.add.includes(item?.venueId))
        if (Array.isArray(addVenueData) && addVenueData.length) {
          PromisePool.withConcurrency(Math.min(40, addVenueData.length))
            .for(addVenueData)
            .process(async (venueData: any) => {
              try {
                await this.createVenue(venueData)
              } catch (e) {
                this.error(`Error: ${e}`)
              }
            })
        }
        if (Array.isArray(removeVenueData) && removeVenueData.length) {
          PromisePool.withConcurrency(Math.min(40, removeVenueData.length))
            .for(removeVenueData)
            .process(async (venueData: any) => {
              try {
                await this.deleteVenue({"venueId": venueData})
              } catch (e) {
                this.error(`Error: ${e}`)
              }
            })
        }
        changeVenueData = changeVenueData.filter((item: any) => resVenue.data?.add.includes(item?.venueId))
        if (Array.isArray(changeVenueData) && changeVenueData.length) {
          PromisePool.withConcurrency(Math.min(40, changeVenueData.length))
            .for(changeVenueData)
            .process(async (venueData: any) => {
              try {
                await this.updateVenue(venueData)
              } catch (e) {
                this.error(`Error: ${e}`)
              }
            })
        }
      }
      if (resIdentity.error) {
        this.error(`digitalDiscrepancies: Identity Error: ${Util.stringifyError(resIdentity.error)}`)
      } else {
        this.info(`digitalDiscrepancies: for Identity response: ${JSON.stringify(resIdentity.data)}`)
        removeIdentityData = resIdentity.data?.remove || []
        addIdentityData = addIdentityData.filter((item: any) => resIdentity.data?.add.includes(item?.identityId))
        addRelationData = addRelationData.filter((item: any) => resIdentity.data?.add.includes(item?.identityId))

        if (Array.isArray(addIdentityData) && addIdentityData.length) {
          PromisePool.withConcurrency(Math.min(40, addIdentityData.length))
            .for(addIdentityData)
            .process(async (identityData: any) => {
              try {
                await this.createContact(identityData)
              } catch (e) {
                this.error(`Error: ${e}`)
              }
            })
        }
        if (Array.isArray(addRelationData) && addRelationData.length) {
          PromisePool.withConcurrency(Math.min(40, addRelationData.length))
            .for(addRelationData)
            .process(async (identityData: any) => {
              try {
                await this.addContactRelation(identityData)
              } catch (e) {
                this.error(`Error: ${e}`)
              }
            })
        }
        if (Array.isArray(removeRelationData) && removeRelationData.length) {
          PromisePool.withConcurrency(Math.min(40, removeRelationData.length))
            .for(removeRelationData)
            .process(async (identityData: any) => {
              try {
                await this.removeContactRelation(identityData)
              } catch (e) {
                this.error(`Error: ${e}`)
              }
            })
        }
        changeIdentityData = changeIdentityData.filter((item: any) => resIdentity.data?.add.includes(item?.identityId))
        if (Array.isArray(changeIdentityData) && changeIdentityData.length) {
          PromisePool.withConcurrency(Math.min(40, changeIdentityData.length))
            .for(changeIdentityData)
            .process(async (identityData: any) => {
              try {
                await this.updateContact(identityData)
              } catch (e) {
                this.error(`Error: ${e}`)
              }
            })
        }
        if (Array.isArray(removeIdentityData) && removeIdentityData.length) {
          PromisePool.withConcurrency(Math.min(40, removeIdentityData.length))
            .for(removeIdentityData)
            .process(async (identityData: any) => {
              try {
                await this.deleteContact({"identityId": identityData})
              } catch (e) {
                this.error(`Error: ${e}`)
              }
            })
        }
      }
      if (res.error || resVenue.error || resIdentity.error) {
        if (res.error) {
          throw Util.getOrgError(res.error)
        }
        if (resVenue.error) {
          throw Util.getVenueError(resVenue.error)
        }
        if (resIdentity.error) {
          throw Util.getOrgError(resIdentity.error)
        }
      }
      return {org: {added: addOrgData, removed: removeOrgData, changed: changeOrgData}, venue: {added: addVenueData, removed: removeVenueData, changed: changeVenueData}, identity: {added: addIdentityData, removed: removeIdentityData, changed: changeIdentityData}}
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`)
      Util.throwInternalError(e)
    }
  }

}
