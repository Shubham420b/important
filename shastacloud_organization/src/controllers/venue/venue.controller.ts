/***
 *
 * Controller class for venue
 * @file venue.controller.ts
 * @description create, update, fetch and delete venue.
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */

import { inject } from "@loopback/core";
import { CountSchema, Options, repository } from "@loopback/repository";
import {
    post,
    param,
    get,
    put,
    patch,
    del,
    requestBody,
    response,
    SchemaObject,
    Response,
    RestBindings,
    tags,
} from "@loopback/rest";
import {
    getVenueGroupName,
    getVenueTypeName,
    limitProperty,
    offsetProperty,
    orderByProperty,
    orderProperty,
    orgIdQueryProperty,
    searchProperty,
    Venue,
    venueIdPathProperty,
    venueReponseProperty,
    venueRequestProperty,
} from "../../models";
import { ReaderVenueRepository, VenueRepository } from "../../repositories";
import {
    OrgUtility,
} from "../../services";

import { AuthenticationBindings, authenticate } from "@loopback/authentication";
import { BaseLogger } from "../../logging";
import { VenueBindings, VenueHandler, OrgCache, CacheBindings, KafkaBindings, KafkaProducerHandler } from "../../components";
import { duplicationOptionsProperty, job, jobRequestProperty, jobResponseProperty } from "../../models/job.model";
import { jobRepository } from "../../repositories/job.repository";
import { VenueOptions } from "../../components/venue/types";
import { GoogleAPIHandler,UtilBindings } from "../../components";


@tags("APIs")
export class VenueController extends BaseLogger {
    constructor(
        @repository(VenueRepository)
        public venueRepository: VenueRepository,
        @repository(ReaderVenueRepository)
        public readerVenueRepository: ReaderVenueRepository,
        @repository(jobRepository)
        public jobRepository: jobRepository,
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject(UtilBindings.GOOGLE_API_HANDLER) private googleAPI: GoogleAPIHandler,
        @inject("services.org-utility") private orgutil: OrgUtility,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
    ) {
        super({ method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
    }
    verifyEntity = async (orgId?: number, venueId?: number, checkResource: boolean=false) => {
        await this.orgutil.verifyParent(orgId!, checkResource);
        this.orgutil.verifyVenueLevel({ venueId: venueId, sessionId: orgId })
        return true;
    }

      
    checkVenueNameExists = async (orgId?: number, venueName?: string, parentVenueId?: number) => {
        const query = `
        SELECT EXISTS (
          SELECT 1 FROM "Venue"
          WHERE is_active = true
            AND org_id = $1
            AND name = $2
            AND ${parentVenueId ? `parent_venue_id = ${parentVenueId}` : 'parent_venue_id IS NULL'}
          LIMIT 1
        ) AS exists;
      `;
    
      const result = await this.readerVenueRepository.execute(query, [orgId, venueName]);
      return result[0].exists;
    }

    // API to make duplicate venue
    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.VENUE.MANAGE], checkForVenue: true },
    })
    @post("/venues/{id}/duplicate", {
        responses: {
            '202': {
                description: 'Duplicate venue progress tracking',
                content: {
                    "application/json": {
                        schema: {
                            title: "job-response",
                            description: "job response",
                            type: "object",
                            additionalProperties: false,
                            properties: Util._objectWithoutProperties(jobResponseProperty, [
                                "jobId",
                                "status",
                                "message",
                            ]),
                        },
                    },
                }
            }
        },
        summary: "Duplicate Venue",
        description: "Duplicate venue allows users to replicate an existing venue along with its associated hierarchy, configurations, and infrastructure setup",
    })
    async createDuplicate(
        @param(venueIdPathProperty) id: number,
        @requestBody({
            content: {
               "application/json": {
                    schema: {
                        title: "VenueRequest",
                        type: "object",
                        additionalProperties: false,
                        required: ["venueName"],
                        properties: {...Util._objectWithProperties(venueRequestProperty, [
                            "venueName",
                            "venueAddress",
                            "state",
                            "reason",
                            "venueNotes",
                            "vstack",
                            "passpoint"
                        ]),
                        "duplicateOptions": duplicationOptionsProperty,
                    }as SchemaObject,
                },
            }}
        })
        venue: any,
        @inject(VenueBindings.VENUE_HANDLER) venueHandler: VenueHandler,
        @inject(CacheBindings.ORG_CACHE) orgCache: OrgCache,
    ): Promise<job | any> {
        try {
            const sourceVenue = await this.readerVenueRepository.findOne({
                where: {venueId: id, isActive: true}
            }); 
            if (!sourceVenue) {
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND
                )
            }

            if (sourceVenue?.venueType != 1) {
                this.error(`duplicateVenue: Error: ${ErrorMessage.CANNOT_DUPLICATE_SUB_VENUE}`);
                Util.throwCustomError(
                    400,
                    ErrorMessage.CANNOT_DUPLICATE_SUB_VENUE,
                    ErrorCode.CANNOT_DUPLICATE_SUB_VENUE
                )
            }

            if(sourceVenue.vstack && venue?.vstack != undefined && venue?.vstack == false){
                Util.throwCustomError(400, ErrorMessage.DUPLICATE_VSTACK_VENUE, ErrorCode.DUPLICATE_VSTACK_VENUE)
            }
            if(!venue.venueAddress){
                venue.venueAddress = sourceVenue.venueAddress;
            }
            if(venue.venueName){  
            const venueExists = await this.checkVenueNameExists(
                sourceVenue.orgId,
                venue.venueName,
                sourceVenue.parentVenueId,
            );
            if (venueExists) {
                this.debug(`duplicateVenue: Error: Venue name already exists:`, venue.venueName);
                Util.throwCustomError(
                   400,
                   ErrorMessage.VENUE_NAME_ALREADY_EXISTS,
                   ErrorCode.VENUE_NAME_ALREADY_EXISTS,
                );
              }  

            }

            if (venue?.state) {
                if ((venue?.state == CONSTANT.STATE.VENUE.DISABLED)) {
                    if (!venue?.reason) {
                        this.debug(`duplicateVenue: Error: Reason not sent`);
                        Util.throwCustomError(
                            400,
                            ErrorMessage.REASON_NOT_SENT,
                            ErrorCode.REASON_NOT_SENT,
                         );
                    }
                } else {
                    delete venue.reason
                }
            }
            if(venue.duplicateOptions){
                venue.duplicateOptions = {
                    ...venue.duplicateOptions,
                    sourceSiteId: id,
                    sourceVenueId: sourceVenue.venueId,
                }
            }
            const newJob = await this.jobRepository.create({
                action: 'venue_duplication',
                status: 'in_progress',
                initiatedBy: {identityId: this.currentUser?.identityId, email: this.currentUser.email},
                initiatedAt: new Date(),
                updatedAt: new Date(),
                completedAt: new Date(),
                payload: venue,
              });

              setImmediate(async () => {
                try {
                  await venueHandler.processVenueDuplication(newJob, id, sourceVenue.orgId, venue, orgCache);
                } catch (err) {
                  this.error(`duplicateVenue: Background duplication failed for job ${newJob.jobId}`, err);
                }
              });
          
              return {
                jobId: newJob.jobId,
                status: newJob.status,
                message: 'Venue duplication process has been initiated successfully.',
              };
        } catch (e) {
            this.error(`duplicateVenue: Error: `, e);
            Util.throwInternalError(e)
        }
    }


    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.VENUE.MANAGE], checkForVenue: true },
    })
    @post("/venues", {
        responses: {
            '201': {
                description: 'Venue model instance',
                content: {
                    "application/json": {
                        schema: {
                            title: "VenueResponse",
                            description: "Venue response",
                            type: "object",
                            additionalProperties: false,
                            properties: Util._objectWithoutProperties(venueReponseProperty, [
                                "tipVenueId",
                                "isActive",
                            ]),
                        },
                    },
                }
            }
        },
        summary: "Create Venue",
        description: "Create a new venue. The user must have access to the organization under which the venue is being created.",
    })
    async create(
        @requestBody({
            content: {
                "application/json": {
                    schema: {
                        title: "VenueRequest",
                        type: "object",
                        additionalProperties: false,
                        required: ["orgId", "venueName", "venueAddress"],
                        properties: {...Util._objectWithProperties(venueRequestProperty, [
                            "orgId",
                            "parentVenueId",
                            "venueName",
                            "venueAddress",
                            "shippingAddress",
                            "radiusLocation",
                            "venueType",
                            "state",
                            "reason",
                            "venueNotes",
                            "vstack",
                            "passpoint"
                        ]),
                        "firmwareVersion": {
                            type: "string",
                            description: "Firmware version",
                            example: "1.0.0",
                            pattern : '^[0-9]+(\.[0-9]+)+(-[A-Za-z]+)?$', 
                            maxLength: 10
                        },
                    }as SchemaObject,
                },
            }}
        })
        venue: any,
        @inject(VenueBindings.VENUE_HANDLER) venueHandler: VenueHandler,
        @inject(RestBindings.Http.RESPONSE) response: Response,
        @inject(CacheBindings.ORG_CACHE) orgCache: OrgCache,

    ): Promise<Venue | undefined> {
        try {
            const org = await orgCache.get(venue?.orgId);
            venue.vstack = venue.vstack !== undefined ? venue.vstack : false;
            const data = await venueHandler.createVenue(venue, { org, verifyEntity: this.verifyEntity, schedulePermission: this.currentUser.systemPermission?.includes(PERMISSION.SCHEDULE.MANAGE) });
            response.status(201);
            return data;
        } catch (e) {
            this.error(`createVenue: Error: `, e);
            Util.throwInternalError(e)
        }
    }  

    @authenticate({ strategy: "auth0-jwt", options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true } })
    @get("/venues/{id}")
    @response(200, {
        description: "Venue model instance",
        content: {
            "application/json": {
                schema: {
                    //  title:'VenueResponse',
                    description: "Venue response",
                    type: "object",
                    properties: Util._objectWithoutProperties(venueReponseProperty, [
                        "tipVenueId",
                        "isActive",
                    ]),
                },
            },
        },
    })
    async findById(
        @param(venueIdPathProperty) id: number
    ): Promise<Venue | undefined | null> {
        try {
            const venueDetails = await this.readerVenueRepository.findOne({
                where: { venueId: id, isActive: true },
                fields: { isActive: false, tipVenueId: false },
            });
            if (!venueDetails) {
                this.debug(`No venue Found with venue id: ${id}`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND
                )
            }
            await this.verifyEntity(venueDetails.orgId, id);
            // Convert passpoint for response
            if (venueDetails && venueDetails.passpoint) {
                (venueDetails.passpoint as any) = {
                    venue_group: getVenueGroupName(venueDetails.passpoint.venue_group!),
                    venue_type: getVenueTypeName(venueDetails.passpoint.venue_type!)
                };
            }
            return venueDetails;
        } catch (e) {
            this.error(`Error: `, e);
            Util.throwInternalError(e)
        }
    }
    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.VENUE.UPDATE], checkForVenue: true },
    })
    @put("/venues/{id}", {
        responses: {
            '200': {
                description: 'Venue model instance',
                content: {
                    "application/json": {
                        schema: {
                            title: "VenueResponse",
                            description: "Venue response",
                            type: "object",
                            additionalProperties: false,
                            properties: Util._objectWithoutProperties(venueReponseProperty, [
                                "tipVenueId",
                                "isActive",
                            ]),
                        },
                    },
                }
            }
        },
        summary: "Update Venue",
        // make detailed description
        description: "Update venue details. The user must have access to the venue being updated.",
    })
    async updateById(
        @param(venueIdPathProperty) id: number,
        @requestBody({
            description: "Update venue details",
            content: {
                "application/json": {
                    schema: {
                        title: "VenueUpdate",
                        description: "Update venue details",
                        type: "object",
                        additionalProperties: false,
                        properties: Util._objectWithProperties(venueRequestProperty, [
                            "venueName",
                            "venueAddress",
                            "state",
                            "shippingAddress",
                            "radiusLocation",
                            "reason",
                            "recipients",
                            "alarmNotifications",
                            "excludeBilling",
                            "venueNotes",
                            "passpoint"
                        ]),
                    },
                },
            },
        })
        venue: any,
        @inject(VenueBindings.VENUE_HANDLER) venueHandler: VenueHandler,

    ): Promise<Venue | undefined | null> {
        return venueHandler.updateVenue(id, venue, { verifyEntity: this.verifyEntity })
    }
    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.VENUE.UPDATE], checkForVenue: true },
    })
    @patch("/venues/{id}", {
        responses: {
            '200': {
                description: 'Venue model instance',
                content: {
                    "application/json": {
                        schema: {
                            title: "VenueResponse",
                            description: "Venue response",
                            type: "object",
                            additionalProperties: false,
                            properties: Util._objectWithoutProperties(venueReponseProperty, [
                                "tipVenueId",
                                "isActive",
                            ]),
                        },
                    },
                }
            }
        },
        summary: "Patch Venue",
        description: "Partially update venue details. The user must have access to the venue being updated.",
    })
    async patchById(
        @param(venueIdPathProperty) id: number,
        @requestBody({
            description: "Partial update venue details",
            content: {
                "application/json": {
                    schema: {
                        title: "VenuePatch",
                        description: "Partial update venue details",
                        type: "object",
                        additionalProperties: false,
                        properties: Util._objectWithProperties(venueRequestProperty, [
                            "venueName",
                            "venueAddress",
                            "state",
                            "shippingAddress",
                            "radiusLocation",
                            "reason",
                            "recipients",
                            "alarmNotifications",
                            "excludeBilling",
                            "venueNotes",
                            "passpoint"
                        ]),
                    },
                },
            },
        })
        partialVenue: any,
        @inject(VenueBindings.VENUE_HANDLER) venueHandler: VenueHandler,

    ): Promise<Venue | undefined | null> {
        return this.updateById(id, partialVenue, venueHandler)
    }

    @authenticate({
        strategy: "auth0-jwt",
        options: { scopes: [PERMISSION.VENUE.DELETE], checkForVenue: true },
    })
    @del("/venues/{id}")
    @response(204, {
        description: "Venue DELETE success",
    })
    async deleteById(
        @param(venueIdPathProperty) id: number,
        @inject(VenueBindings.VENUE_HANDLER) venueHandler: VenueHandler,
    ): Promise<void> {
        return venueHandler.deleteVenue(id, { verifyEntity: this.verifyEntity })
    }
    @authenticate({ strategy: "auth0-jwt", options: { scopes: [PERMISSION.VENUE.VIEW] } })
    @get("/venues")
    @response(200, {
        description: "Array of Venue model instances",
        content: {
            "application/json": {
                schema: {
                    type: "array",
                    items: {
                        type: "object",
                        properties: Util._objectWithoutProperties(venueReponseProperty, [
                            "tipVenueId",
                            "isActive",
                        ]),
                    },
                },
            },
        },
    })
    async find(
        @param(orgIdQueryProperty) orgId: number,
        @param(offsetProperty) offset: number,
        @param(limitProperty) limit: number,
        @param(searchProperty) search: string,
        @param(orderProperty) order: string,
        @param(orderByProperty) orderBy: string
    ): Promise<Venue[] | undefined> {

        try {

            // Do hierarchy checks
            search = search ? search.trim().toLowerCase() : search

            await this.orgutil.verifyParent(orgId);


            offset = offset ? offset : offsetProperty.schema.default;
            limit = limit ? limit : limitProperty.schema.default;
            order = orderProperty.schema.enum.includes(order) ? order : orderProperty.schema.default

            const orderKey = orderByProperty.schema.enum.includes(orderBy) ? orderBy : orderByProperty.schema.default

            let vlist: any = {}
            if (!this.currentUser.allVenues && this.currentUser.permissionId != orgId) {
                let venue = this.currentUser.venues?.map(it => it.venueId) || []
                if (!venue?.length) {
                    return []
                }
                vlist = { venueId: { inq: venue } }
            }
            var _where: any = { orgId, isActive: true, ...vlist };
            if (search) {
                _where = {
                    and: [
                        {
                            or: [
                                { venueName: { ilike: "%" + search + "%" } }],
                        },
                        _where,
                    ],
                };
                //_where = { ..._where, venueName: { ilike: "%" + search + "%" } };
            } else {
                if (this.currentUser.allVenues) {
                    _where = { ..._where, parentVenueId: { eq: null as any } };
                }
            }
            const excludeFields = { tipVenueId: false, isActive: false };
            let res = await this.readerVenueRepository.find({
                order: [`${orderKey} ${order}`],
                offset,
                limit,
                where: _where,
                fields: excludeFields,
            });
            // Convert passpoint for response
            res = res.map(venue => {
                if (venue && venue.passpoint) {
                    (venue.passpoint as any) = {
                        venue_group: getVenueGroupName(venue.passpoint.venue_group!),
                        venue_type: getVenueTypeName(venue.passpoint.venue_type!)
                    };
                }
                return venue;
            });
            if (this.currentUser.allVenues) {
                return res;
            }
            return res.map(it => {
                it.leafNode = true
                return it
            })

        } catch (e) {
            this.error(`Error: `,e);
            Util.throwInternalError(e);
        }
    }
    @authenticate({ strategy: "auth0-jwt", options: { scopes: [PERMISSION.VENUE.VIEW] } })
    @get("/venuesCount")
    @response(200, {
        description: "Count of Venue model instances",
        content: {
            "application/json": {
                schema: CountSchema
            },
        },
    })
    async countVenue(
        @param(orgIdQueryProperty) orgId: number,
        @param(searchProperty) search: string,
    ): Promise<any | undefined> {
        try {
            // Do hierarchy checks
            await this.orgutil.verifyParent(orgId);

            let queryString: string = `select Count(*)::integer from public."Venue"
            where org_id = ${orgId} and is_active = true`
            if (search) {
                queryString = queryString + ` and (name ilike '%${search}%' or 
            venue_address->>'addressLine' ilike '%${search}%')`
            }
            const res = await this.readerVenueRepository.execute(queryString)
            return res[0];

        } catch (e) {
            this.error(`Error: `,e);
            Util.throwInternalError(e);
        }
    }
}
