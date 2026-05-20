/***
 *
 * Controller class for venue
 * @file childvenue.controller.ts
 * @description get its children venue.
 * @author Ajay Kumawat
 * @since 04 March 2023
 */

import { inject } from "@loopback/core";
import { CountSchema, repository } from "@loopback/repository";
import {
    param,
     get,
    response,
    
} from "@loopback/rest";
import {
    orderByProperty,
    orderProperty,
    orgIdPathProperty,
    orgIdQueryProperty,
    searchProperty,
    Venue,
    venueIdPathProperty,
    VenueRelations,
    venueReponseProperty,
} from "../../models";
import { ReaderVenueRepository } from "../../repositories";
import {
    OrgUtility,
} from "../../services";

import { AuthenticationBindings, authenticate } from "@loopback/authentication";
import { BaseLogger } from "../../logging";
import { AWSBindings,S3ClientHandler } from "../../components";


export class ChildVenueController extends BaseLogger {
    constructor(
        @repository(ReaderVenueRepository)
        public readerVenueRepository: ReaderVenueRepository,
        @inject(AWSBindings.S3_HANDLER)
        protected floor: S3ClientHandler,
        @inject("services.org-utility") private orgutil: OrgUtility,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,

    ) {
        super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
    }
    @authenticate({ strategy: "auth0-jwt", options: { scopes: [PERMISSION.VENUE.VIEW] } })
    @get("/venues/{id}/childCount")
    @response(200, {
        description: "Count of Child Venues",
        content: {
            "application/json": {
                schema: CountSchema
            },
        },
    })
    async childCount(
        @param(venueIdPathProperty) id: number,
        @param(orgIdQueryProperty) orgId: number,
        @param(searchProperty) search: string
    ): Promise<any | undefined | null> {

        try {
            await this.orgutil.verifyParent(orgId);
            
            const venue = await this.readerVenueRepository.findOne({
                where: { venueId: id, orgId, isActive: true },
            });
           
            if (!venue) {
                this.error(`Venue with venue id: ${id} not found`);
                Util.throwCustomError(
                    404,
                    ErrorMessage.VENUE_NOT_FOUND,
                    ErrorCode.VENUE_NOT_FOUND
                )
            }
            const excludeFields = { tipVenueId: false, isActive: false };
            
            let _where: any = { parentVenueId: id, orgId, isActive: true }
            let queryString: string = `select Count(*)::integer from public."Venue"
            where parent_venue_id = ${id} and org_id = ${orgId} and is_active = true`
            if (search) {
                queryString = queryString + ` and (name ilike '%${search}%')`
            }
        
            const res = await this.readerVenueRepository.execute(queryString)
            
            return res[0];
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

    @authenticate({ strategy: "auth0-jwt", options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true } })
    @get("/venues/organization/{id}")
    @response(200, {
        description: "list of All Venues",
        content: {
            "application/json": {
                schema: {
                    title: "ALl Venues of Organization",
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
    async listAllVenues(
        @param(orgIdPathProperty) id: number
    ): Promise<(Venue & VenueRelations)[] | undefined | null> {
        try {
            //Do hierarchy check
            await this.orgutil.verifyParent(id);
            this.orgutil.verifyVenueLevel({});
            if(this.currentUser.allVenues){
                return await this.readerVenueRepository.find({
                    where: { orgId: id, isActive: true },
                    order: ["venueId ASC"]
                });
            }else{
                let venueIds = this.orgutil.allowedVenues(id)
                if(!venueIds.length){
                    return [];
                }
                return await this.readerVenueRepository.find({
                    where: { orgId: id, isActive: true, venueId:{inq: venueIds}},
                    order: ["venueId ASC"]
                });
            }
            
        } catch (e) {
            this.error(`Error: ${Util.stringifyError(e)}`);
            Util.throwInternalError(e);
        }
    }

}
